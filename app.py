from __future__ import annotations

import json
import time
from collections import deque
from datetime import datetime, timedelta
from pathlib import Path
from threading import Lock, Thread
from time import perf_counter
from time import sleep

import pandas as pd
import polars as pl
from flask import Flask, jsonify, render_template, request
from polars_ta.wq.time_series import ts_mean
from FyresIntegration import automated_login
from main import write_symbols_csv

BASE_DIR = Path(__file__).resolve().parent
CREDENTIALS_CSV = BASE_DIR / "fyerscredentials2.csv"
LOGIN_DETAILS_JSON = BASE_DIR / "fyers_login_details.json"
UNIVERSE_CSV = BASE_DIR / "NSE_EQ_symbols.csv"
COMBINED_SYMBOL_CSV = BASE_DIR / "combinedsymbol.csv"
RUNTIME_STATE_JSON = BASE_DIR / "scanner_runtime_state.json"
MAX_SCANNER_HIT_ROWS = 1000
MAX_LIVE_CHECK_RING = 200
MAX_APP_LOG_LINES = 1200
MAX_CALLS_PER_SEC_PER_API = 9
MIN_INTERVAL_PER_API_SEC = 1.0 / MAX_CALLS_PER_SEC_PER_API
RATE_LIMIT_RETRIES = 4
RATE_LIMIT_BACKOFF_BASE_SEC = 0.35

app = Flask(__name__)


class AppState:
    def __init__(self) -> None:
        self.lock = Lock()
        self.is_running = False
        self.universe: list[str] = []
        self.fyers_objects: dict[str, object] = {}
        self.logs: list[str] = []
        self.settings: dict[str, float] = {
            "min_value_cr": 4.0,
            "volume_multiplier": 30.0,
            "sma_period": 1125.0,
        }
        self.scanner_thread: Thread | None = None
        self.scanner_active = False
        self.scan_generation: int = 0
        self.scanner_hit_seq: int = 0
        self.scanner_hit_history: deque[dict[str, object]] = deque(maxlen=MAX_SCANNER_HIT_ROWS)
        self.live_check_seq: int = 0
        self.live_checks_recent: deque[dict[str, object]] = deque(maxlen=MAX_LIVE_CHECK_RING)
        self.scheduler_thread: Thread | None = None

    def append_log(self, message: str) -> None:
        timestamp = datetime.now().strftime("%H:%M:%S")
        line = f"[{timestamp}] {message}"
        print(line, flush=True)
        self.logs.append(line)
        if len(self.logs) > MAX_APP_LOG_LINES:
            del self.logs[: len(self.logs) - MAX_APP_LOG_LINES]


state = AppState()
F1 = None
F2 = None
F3 = None
F4 = None


def _persist_runtime_state() -> None:
    with state.lock:
        payload = {
            "scan_generation": state.scan_generation,
            "scanner_hit_seq": state.scanner_hit_seq,
            "live_check_seq": state.live_check_seq,
            "scanner_hit_history": list(state.scanner_hit_history),
            "settings": dict(state.settings),
            "logs": state.logs[-MAX_APP_LOG_LINES:],
            "saved_at": datetime.now().isoformat(timespec="seconds"),
        }
    try:
        RUNTIME_STATE_JSON.write_text(json.dumps(payload, ensure_ascii=True, indent=2), encoding="utf-8")
    except Exception as exc:
        state.append_log(f"WARN: failed to persist runtime state ({exc})")


def _restore_runtime_state() -> None:
    if not RUNTIME_STATE_JSON.exists():
        return
    try:
        payload = json.loads(RUNTIME_STATE_JSON.read_text(encoding="utf-8"))
        hit_history = payload.get("scanner_hit_history", [])
        restored_hits = deque(
            [row for row in hit_history if isinstance(row, dict)],
            maxlen=MAX_SCANNER_HIT_ROWS,
        )
        with state.lock:
            state.scan_generation = int(payload.get("scan_generation", 0) or 0)
            state.scanner_hit_seq = int(payload.get("scanner_hit_seq", 0) or 0)
            state.live_check_seq = int(payload.get("live_check_seq", 0) or 0)
            state.scanner_hit_history = restored_hits
            settings_payload = payload.get("settings", {})
            if isinstance(settings_payload, dict):
                for k in ("min_value_cr", "volume_multiplier", "sma_period"):
                    if k in settings_payload:
                        state.settings[k] = float(settings_payload[k])
            logs_payload = payload.get("logs", [])
            if isinstance(logs_payload, list):
                state.logs = [str(x) for x in logs_payload][-MAX_APP_LOG_LINES:]
        state.append_log(f"Restored runtime state with {len(restored_hits)} historical hit rows")
    except Exception as exc:
        state.append_log(f"WARN: unable to restore runtime state ({exc})")


def _field_value(row, *names: str) -> str:
    for name in names:
        value = getattr(row, name, None)
        if value is not None and str(value).strip() and str(value).strip().lower() != "nan":
            return str(value).strip()
    return ""


def _build_universe() -> list[str]:
    symbols = write_symbols_csv()
    if not symbols and UNIVERSE_CSV.exists():
        df = pd.read_csv(UNIVERSE_CSV)
        symbols = df["symbol_name"].dropna().astype(str).tolist()
    return symbols


def _login_all_fyers() -> list[dict[str, str]]:
    global F1, F2, F3, F4

    if not CREDENTIALS_CSV.exists():
        raise FileNotFoundError(f"Missing credentials file: {CREDENTIALS_CSV}")

    df = pd.read_csv(CREDENTIALS_CSV)
    if "enabled" not in df.columns:
        raise ValueError("fyerscredentials2.csv must include an 'enabled' column")

    enabled_rows = df[df["enabled"].astype(str).str.upper() == "TRUE"].head(4)
    if len(enabled_rows) < 4:
        raise ValueError("Need at least 4 enabled API credentials in fyerscredentials2.csv")

    saved_details: list[dict[str, str]] = []
    created_objects: list[object] = []

    for idx, row in enumerate(enabled_rows.itertuples(index=False), start=1):
        f_name = f"F{idx}"
        client_id = str(row.app_id).strip()
        secret_key = str(row.secret_key).strip()
        redirect_uri = str(row.redirect_uri).strip()
        credential_name = str(row.credential_name).strip()
        fy_id = _field_value(row, "fy_id", "FY_ID", "fyers_id")
        if not fy_id:
            # User convention: use app_id as FY_ID/FID when dedicated column is absent.
            fy_id = client_id
        totp_key = _field_value(row, "totp_key", "TOTP_KEY")
        pin = _field_value(row, "pin", "PIN")

        state.append_log(f"{f_name}: starting login for credential '{credential_name}'")
        if not (fy_id and totp_key and pin):
            raise ValueError(
                f"{f_name}: missing fy_id/totp_key/pin in fyerscredentials2.csv for automated login"
            )

        state.append_log(f"{f_name}: attempting automated_login(...) with PyOTP TOTP generation")
        login_result = automated_login(
            client_id=client_id,
            secret_key=secret_key,
            FY_ID=fy_id,
            TOTP_KEY=totp_key,
            PIN=pin,
            redirect_uri=redirect_uri,
        )

        fyers_object = login_result["fyers"]
        created_objects.append(fyers_object)
        state.fyers_objects[f_name] = fyers_object
        auth_info = "automated_login_success"
        state.append_log(f"{f_name}: login success and Fyers object stored")
        saved_details.append(
            {
                "object_name": f_name,
                "credential_name": credential_name,
                "app_id": client_id,
                "redirect_uri": redirect_uri,
                "fy_id": fy_id,
                "auth_info": str(auth_info),
                "saved_at": datetime.now().isoformat(timespec="seconds"),
            }
        )

    F1, F2, F3, F4 = created_objects
    state.append_log("Stored objects as F1, F2, F3, F4")

    LOGIN_DETAILS_JSON.write_text(json.dumps(saved_details, indent=2), encoding="utf-8")
    state.append_log(f"Saved login details in {LOGIN_DETAILS_JSON.name}")
    return saved_details


def _is_rate_limit_response(response: dict) -> bool:
    if not isinstance(response, dict):
        return False
    code = str(response.get("code", ""))
    message = str(response.get("message", "")).lower()
    return code in {"429", "10016", "-50"} or "rate" in message or "limit" in message


def _fetch_symbol_candles(
    fyers_obj,
    symbol: str,
    api_label: str,
    api_last_call_at: dict[str, float],
) -> list[list]:
    to_date = datetime.now().date()
    # Keep enough range to include prior sessions even at month start.
    from_date = to_date - timedelta(days=14)

    payload = {
        "symbol": symbol,
        "resolution": "1",
        "date_format": "1",
        "range_from": str(from_date),
        "range_to": str(to_date),
        "cont_flag": "1",
    }
    for attempt in range(RATE_LIMIT_RETRIES + 1):
        elapsed_from_last = perf_counter() - api_last_call_at.get(api_label, 0.0)
        if elapsed_from_last < MIN_INTERVAL_PER_API_SEC:
            sleep(MIN_INTERVAL_PER_API_SEC - elapsed_from_last)

        api_last_call_at[api_label] = perf_counter()
        response = fyers_obj.history(data=payload)

        if _is_rate_limit_response(response):
            backoff = RATE_LIMIT_BACKOFF_BASE_SEC * (2**attempt)
            state.append_log(
                f"{api_label}: rate limit detected for {symbol}, retry {attempt + 1}/{RATE_LIMIT_RETRIES} after {backoff:.2f}s"
            )
            sleep(backoff)
            continue

        return response.get("candles", [])

    raise RuntimeError(f"{api_label}: rate limit retries exhausted for {symbol}")


def _build_combinedsymbol(universe: list[str], sma_period: int) -> tuple[int, int]:
    fyers_cycle = [F1, F2, F3, F4]
    if any(obj is None for obj in fyers_cycle):
        raise ValueError("F1-F4 objects are not ready. Login must complete first.")

    records: list[dict[str, object]] = []
    skipped = 0
    fyers_index = 0
    calls_in_current_block = 0
    api_last_call_at: dict[str, float] = {}
    scan_started_at = perf_counter()

    error_samples: list[str] = []

    for idx, symbol in enumerate(universe, start=1):
        symbol_started_at = perf_counter()
        fyers_obj = fyers_cycle[fyers_index]
        fyers_label = f"F{fyers_index + 1}"
        calls_in_current_block += 1

        try:
            candles = _fetch_symbol_candles(
                fyers_obj=fyers_obj,
                symbol=symbol,
                api_label=fyers_label,
                api_last_call_at=api_last_call_at,
            )
            if not candles:
                skipped += 1
                elapsed_ms = (perf_counter() - symbol_started_at) * 1000
                state.append_log(
                    f"[{idx}/{len(universe)}] {symbol} via {fyers_label} -> skipped(no_candles) in {elapsed_ms:.1f} ms"
                )
                continue

            df = pl.DataFrame(
                candles,
                schema=["epoch", "open", "high", "low", "close", "volume"],
                orient="row",
            ).with_columns(
                pl.from_epoch(pl.col("epoch"), time_unit="s")
                .dt.replace_time_zone("UTC")
                .dt.convert_time_zone("Asia/Kolkata")
                .alias("timestamp")
            )

            df = df.with_columns(
                pl.col("timestamp").dt.date().alias("trade_date"),
                ts_mean(pl.col("volume"), sma_period).alias("sma_value"),
            )

            # Previous trading day = latest date strictly before today for this symbol.
            today_date = datetime.now().date()
            prev_trade_day_df = (
                df.filter(pl.col("trade_date") < pl.lit(today_date)).select(pl.max("trade_date").alias("d"))
            )
            prev_trade_day = prev_trade_day_df.item(0, "d")
            if prev_trade_day is None:
                skipped += 1
                elapsed_ms = (perf_counter() - symbol_started_at) * 1000
                state.append_log(
                    f"[{idx}/{len(universe)}] {symbol} via {fyers_label} -> skipped(no_prev_day) in {elapsed_ms:.1f} ms"
                )
                continue

            last_prev_candle = (
                df.filter(pl.col("trade_date") == pl.lit(prev_trade_day))
                .sort("timestamp")
                .tail(1)
            )
            if last_prev_candle.height == 0:
                skipped += 1
                elapsed_ms = (perf_counter() - symbol_started_at) * 1000
                state.append_log(
                    f"[{idx}/{len(universe)}] {symbol} via {fyers_label} -> skipped(no_last_candle) in {elapsed_ms:.1f} ms"
                )
                continue

            row = last_prev_candle.to_dicts()[0]
            records.append(
                {
                    "timestamp": row["timestamp"],
                    "previous_day": str(prev_trade_day),
                    "last_candle_timeframe": "1m",
                    "symbol_name": symbol,
                    "sma_value": row["sma_value"],
                    "open": row["open"],
                    "high": row["high"],
                    "low": row["low"],
                    "close": row["close"],
                    "volume": row["volume"],
                }
            )
            elapsed_ms = (perf_counter() - symbol_started_at) * 1000
            state.append_log(
                f"[{idx}/{len(universe)}] {symbol} via {fyers_label} -> processed in {elapsed_ms:.1f} ms"
            )
        except Exception as exc:
            skipped += 1
            elapsed_ms = (perf_counter() - symbol_started_at) * 1000
            state.append_log(
                f"[{idx}/{len(universe)}] {symbol} via {fyers_label} -> failed in {elapsed_ms:.1f} ms ({exc})"
            )
            if len(error_samples) < 25:
                error_samples.append(f"{symbol}: {exc}")

        if idx % 50 == 0:
            state.append_log(f"Historical progress: {idx}/{len(universe)} symbols processed")

        # 9 calls per credential, then switch to next credential object.
        if calls_in_current_block >= 9:
            calls_in_current_block = 0
            fyers_index = (fyers_index + 1) % 4
        

        

    out_df = pl.DataFrame(records) if records else pl.DataFrame(
        schema={
            "timestamp": pl.Datetime(time_zone="Asia/Kolkata"),
            "previous_day": pl.String,
            "last_candle_timeframe": pl.String,
            "symbol_name": pl.String,
            "sma_value": pl.Float64,
            "open": pl.Float64,
            "high": pl.Float64,
            "low": pl.Float64,
            "close": pl.Float64,
            "volume": pl.Float64,
        }
    )
    out_df.write_csv(COMBINED_SYMBOL_CSV)
    total_elapsed_sec = perf_counter() - scan_started_at
    elapsed_minutes = int(total_elapsed_sec // 60)
    elapsed_seconds = total_elapsed_sec - (elapsed_minutes * 60)
    if error_samples:
        state.append_log(
            f"Historical errors sample ({len(error_samples)} shown): " + " | ".join(error_samples[:5])
        )
    state.append_log(
        f"Traversal complete from first symbol to last symbol in {elapsed_minutes} minute(s) {elapsed_seconds:.1f} second(s)"
    )
    state.append_log(f"Saved combined scanner output to {COMBINED_SYMBOL_CSV.name}")
    return len(records), skipped


def _load_combinedsymbol_map() -> dict[str, float]:
    if not COMBINED_SYMBOL_CSV.exists():
        return {}
    df = pd.read_csv(COMBINED_SYMBOL_CSV)
    if "symbol_name" not in df.columns or "sma_value" not in df.columns:
        return {}
    df = df.dropna(subset=["symbol_name", "sma_value"])
    return {str(row["symbol_name"]).strip(): float(row["sma_value"]) for _, row in df.iterrows()}


def _scan_latest_market_data_loop() -> None:
    fyers_cycle = [F1, F2, F3, F4]
    if any(obj is None for obj in fyers_cycle):
        state.append_log("Live scanner not started: F1-F4 objects not available")
        with state.lock:
            state.scanner_active = False
        return

    ref_map = _load_combinedsymbol_map()
    if not ref_map:
        state.append_log("Live scanner not started: combinedsymbol.csv missing/empty")
        with state.lock:
            state.scanner_active = False
        return

    with state.lock:
        universe = list(state.universe)
    if not universe:
        state.append_log("Live scanner not started: universe is empty")
        with state.lock:
            state.scanner_active = False
        return

    state.append_log("Live scanner started: continuous latest-candle checks enabled")
    api_last_call_at: dict[str, float] = {}
    fyers_index = 0
    calls_in_current_block = 0
    cycle_no = 0

    while True:
        with state.lock:
            if not state.scanner_active or not state.is_running:
                break
            current_settings = dict(state.settings)
        cycle_no += 1
        cycle_started_at = perf_counter()
        hits_in_cycle = 0

        for symbol in universe:
            symbol_started_at = perf_counter()
            with state.lock:
                if not state.scanner_active or not state.is_running:
                    break

            ref_sma = ref_map.get(symbol)
            if ref_sma is None:
                continue

            fyers_obj = fyers_cycle[fyers_index]
            fyers_label = f"F{fyers_index + 1}"
            calls_in_current_block += 1

            try:
                candles = _fetch_symbol_candles(
                    fyers_obj=fyers_obj,
                    symbol=symbol,
                    api_label=fyers_label,
                    api_last_call_at=api_last_call_at,
                )
                if not candles:
                    continue

                latest = candles[-1]
                prev = candles[-2] if len(candles) > 1 else None
                latest_epoch = int(latest[0])
                close_price = float(latest[4])
                volume = float(latest[5])
                traded_value = close_price * volume
                min_value_abs = float(current_settings["min_value_cr"]) * 10_000_000.0
                volume_gate = ref_sma * float(current_settings["volume_multiplier"])
                relative_volume_x = (volume / ref_sma) if ref_sma else 0.0
                relative_volume_pct = relative_volume_x * 100.0
                prev_close = float(prev[4]) if prev else 0.0
                ltp_change_pct = ((close_price - prev_close) / prev_close * 100.0) if prev_close else 0.0
                timestep = datetime.fromtimestamp(latest_epoch).strftime("%Y-%m-%d %H:%M:%S")
                matched = traded_value > min_value_abs and volume > volume_gate
                cond_value = traded_value > min_value_abs
                cond_volume = volume > volume_gate
                symbol_latency_ms = (perf_counter() - symbol_started_at) * 1000.0
                value_cr = traded_value / 10_000_000.0

                with state.lock:
                    state.live_check_seq += 1
                    lc_seq = state.live_check_seq
                    state.live_checks_recent.append(
                        {
                            "seq": lc_seq,
                            "symbol": symbol,
                            "value_cr": round(value_cr, 4),
                            "volume": round(volume, 2),
                            "cond_value": bool(cond_value),
                            "cond_volume": bool(cond_volume),
                            "matched": bool(matched),
                            "api": fyers_label,
                            "latency_ms": round(symbol_latency_ms, 1),
                        }
                    )

                if matched:
                    hits_in_cycle += 1
                    recorded_at_ms = int(time.time() * 1000)
                    with state.lock:
                        state.scanner_hit_seq += 1
                        hit_id = state.scanner_hit_seq
                        state.scanner_hit_history.append(
                            {
                                "hit_id": hit_id,
                                "symbol": symbol,
                                "volume": volume,
                                "close": close_price,
                                "ltp": close_price,
                                "ltp_change_pct": ltp_change_pct,
                                "time_step": timestep,
                                "value": traded_value,
                                "value_cr": value_cr,
                                "sma_value": ref_sma,
                                "relative_volume_x": relative_volume_x,
                                "relative_volume_pct": relative_volume_pct,
                                "threshold_volume": volume_gate,
                                "api": fyers_label,
                                "timestamp": datetime.now().isoformat(timespec="seconds"),
                                "recorded_at_ms": recorded_at_ms,
                                "cond_value": bool(cond_value),
                                "cond_volume": bool(cond_volume),
                                "updated_epoch": perf_counter(),
                            }
                        )
                    _persist_runtime_state()
                    state.append_log(
                        f"[LIVE HIT] hit_id={hit_id} {symbol} via {fyers_label} | "
                        f"cond1(value>={current_settings['min_value_cr']:.2f}Cr)={cond_value} | "
                        f"cond2(volume>{current_settings['volume_multiplier']:.2f}xSMA)={cond_volume} | "
                        f"value={value_cr:.2f}Cr volume={volume:.2f} vol_gate={volume_gate:.2f} | "
                        f"LTP={close_price:.2f} RVOL={relative_volume_x:.2f}x ({relative_volume_pct:.1f}%)"
                    )
                state.append_log(
                    f"[LIVE CHECK] seq={lc_seq} {symbol} via {fyers_label} | "
                    f"cond1(value>={current_settings['min_value_cr']:.2f}Cr)={cond_value} | "
                    f"cond2(volume>{current_settings['volume_multiplier']:.2f}xSMA)={cond_volume} | "
                    f"value={value_cr:.2f}Cr | volume={volume:.2f} | vol_gate={volume_gate:.2f} | "
                    f"latency={symbol_latency_ms:.1f}ms"
                )
            except Exception as exc:
                symbol_latency_ms = (perf_counter() - symbol_started_at) * 1000.0
                state.append_log(
                    f"[LIVE CHECK] {symbol} via {fyers_label} failed in {symbol_latency_ms:.1f}ms ({exc})"
                )

            if calls_in_current_block >= 9:
                calls_in_current_block = 0
                fyers_index = (fyers_index + 1) % 4

        cycle_elapsed = perf_counter() - cycle_started_at
        state.append_log(
            f"[LIVE CYCLE] cycle={cycle_no} all_symbols_checked={len(universe)} total_latency={cycle_elapsed:.1f}s "
            f"matches_this_cycle={hits_in_cycle} total_hit_rows={len(state.scanner_hit_history)}"
        )

    state.append_log("Live scanner stopped")
    with state.lock:
        state.scanner_active = False


def _start_live_scanner() -> None:
    with state.lock:
        if state.scanner_active:
            state.append_log("Live scanner is already running")
            return
        state.scanner_active = True
    thread = Thread(target=_scan_latest_market_data_loop, daemon=True)
    with state.lock:
        state.scanner_thread = thread
    thread.start()


def _run_start_pipeline(auto_mode: bool = False) -> tuple[int, int, int]:
    with state.lock:
        state.scanner_active = False
        state.fyers_objects = {}
        state.universe = []
        state.scan_generation += 1
        state.scanner_hit_seq = 0
        state.scanner_hit_history.clear()
        state.live_check_seq = 0
        state.live_checks_recent.clear()
        state.is_running = True
    _persist_runtime_state()
    # Let any previous live scanner loop exit cleanly before rebuilding references.
    sleep(0.2)

    if not auto_mode:
        with state.lock:
            state.logs = []
        state.append_log("Start clicked: building universe from NSE symbols")
    else:
        state.append_log("Auto 8:00 AM run: building universe from NSE symbols")

    universe = _build_universe()
    with state.lock:
        state.universe = universe
        sma_period = int(state.settings["sma_period"])
    state.append_log(f"Universe created with {len(universe)} symbols")

    _login_all_fyers()
    state.append_log(f"All 4 Fyers logins processed. Objects: {list(state.fyers_objects.keys())}")
    state.append_log("Fetching 1-minute historical candles with 9-call round-robin across F1/F2/F3/F4")
    state.append_log(f"Using SMA period={sma_period} for combinedsymbol.csv")
    written, skipped = _build_combinedsymbol(universe, sma_period=sma_period)
    state.append_log(f"combinedsymbol.csv ready. written={written}, skipped={skipped}")
    _start_live_scanner()
    return len(universe), written, skipped


def _seconds_until_next_8am() -> float:
    now = datetime.now()
    next_run = now.replace(hour=8, minute=0, second=0, microsecond=0)
    if now >= next_run:
        next_run = next_run + timedelta(days=1)
    return (next_run - now).total_seconds()


def _daily_scheduler_loop() -> None:
    state.append_log("Daily scheduler active: next auto run at 08:00")
    while True:
        sleep_for = max(1.0, _seconds_until_next_8am())
        sleep(sleep_for)
        try:
            _run_start_pipeline(auto_mode=True)
            state.append_log("Auto 8:00 AM run finished and live scanner started")
        except Exception as exc:
            state.append_log(f"Auto 8:00 AM run failed: {exc}")


def _ensure_scheduler_started() -> None:
    with state.lock:
        if state.scheduler_thread and state.scheduler_thread.is_alive():
            return
        state.scheduler_thread = Thread(target=_daily_scheduler_loop, daemon=True)
        state.scheduler_thread.start()


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/start", methods=["POST"])
def start():
    try:
        universe_count, written, skipped = _run_start_pipeline(auto_mode=False)

        return jsonify(
            {
                "ok": True,
                "message": "Universe created, 4 Fyers logins complete, combinedsymbol.csv generated",
                "universe_count": universe_count,
                "universe_preview": state.universe[:25],
                "fyers_objects": list(state.fyers_objects.keys()),
                "saved_login_entries": len(state.fyers_objects),
                "combined_rows_written": written,
                "combined_rows_skipped": skipped,
                "logs": state.logs[-20:],
            }
        )
    except Exception as exc:
        state.append_log(f"ERROR: {exc}")
        return jsonify({"ok": False, "message": str(exc), "logs": state.logs[-20:]}), 500


@app.route("/api/enter", methods=["POST"])
def enter():
    _start_live_scanner()
    return jsonify(
        {
            "ok": True,
            "message": "Enter clicked: live scanner started",
            "scanner_active": state.scanner_active,
            "logs": state.logs[-20:],
        }
    )


@app.route("/api/stop", methods=["POST"])
def stop():
    with state.lock:
        state.is_running = False
        state.scanner_active = False
    state.append_log("Stop clicked: app state marked as stopped")
    return jsonify(
        {
            "ok": True,
            "message": "Stopped",
            "scanner_active": state.scanner_active,
            "logs": state.logs[-20:],
        }
    )


@app.route("/api/settings", methods=["GET", "POST"])
def settings():
    if request.method == "GET":
        return jsonify({"ok": True, "settings": state.settings})

    payload = request.get_json(silent=True) or {}
    try:
        min_value_cr = float(payload.get("min_value_cr", state.settings["min_value_cr"]))
        volume_multiplier = float(payload.get("volume_multiplier", state.settings["volume_multiplier"]))
        sma_period = float(payload.get("sma_period", state.settings["sma_period"]))
        if min_value_cr <= 0 or volume_multiplier <= 0 or sma_period <= 0:
            raise ValueError("Settings values must be > 0")
    except Exception as exc:
        return jsonify({"ok": False, "message": str(exc), "settings": state.settings}), 400

    with state.lock:
        state.settings["min_value_cr"] = min_value_cr
        state.settings["volume_multiplier"] = volume_multiplier
        state.settings["sma_period"] = sma_period
    _persist_runtime_state()
    state.append_log(
        f"Settings updated: min_value_cr={min_value_cr:.2f}, volume_multiplier={volume_multiplier:.2f}, sma_period={sma_period:.0f}"
    )
    return jsonify({"ok": True, "settings": state.settings, "logs": state.logs[-20:]})


@app.route("/api/status", methods=["GET"])
def status():
    with state.lock:
        hits = list(state.scanner_hit_history)
        hits.reverse()
        live_ring = list(state.live_checks_recent)
        return jsonify(
            {
                "ok": True,
                "scanner_active": state.scanner_active,
                "settings": state.settings,
                "matches": hits[:200],
                "live_checks": live_ring,
                "scan_generation": state.scan_generation,
                "live_check_seq_max": state.live_check_seq,
                "logs": state.logs[-30:],
            }
        )


if __name__ == "__main__":
    _restore_runtime_state()
    _ensure_scheduler_started()
    app.run(debug=True, use_reloader=False, host="0.0.0.0", port=5001)
