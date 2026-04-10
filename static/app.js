const startBtn = document.getElementById("startBtn");
const enterBtn = document.getElementById("enterBtn");
const stopBtn = document.getElementById("stopBtn");
const settingsBtn = document.getElementById("settingsBtn");

const universeBody = document.getElementById("universeBody");
const liveScannerBody = document.getElementById("liveScannerBody");
const universeCountEl = document.getElementById("universeCount");
const objectsCountEl = document.getElementById("objectsCount");
const lastActionEl = document.getElementById("lastAction");
const connectionStatusEl = document.getElementById("connectionStatus");
const logConsole = document.getElementById("logConsole");
const settingsModal = document.getElementById("settingsModal");
const minValueCrInput = document.getElementById("minValueCrInput");
const volumeMultiplierInput = document.getElementById("volumeMultiplierInput");
const smaPeriodInput = document.getElementById("smaPeriodInput");
const settingsCloseBtn = document.getElementById("settingsCloseBtn");
const settingsSaveBtn = document.getElementById("settingsSaveBtn");
const accessUrlLine = document.getElementById("accessUrlLine");

let statusPoller = null;
/** @type {number|null} */
let clientScanGeneration = null;
let lastLiveCheckSeq = 0;
let lastLoggedHitId = 0;
const LIVE_HIT_HIGHLIGHT_MS = 14000;

if (accessUrlLine && typeof window.location?.href === "string") {
    let msg = `Open: ${window.location.origin}${window.location.pathname} (same Wi‑Fi or VPN as this server).`;
    if (window.location.hostname === "localhost" || window.location.hostname === "127.0.0.1") {
        msg +=
            " On your phone, replace localhost with this PC's LAN IP (ipconfig → IPv4) and ensure the firewall allows the port.";
    }
    accessUrlLine.textContent = msg;
}

function setLogs(logs) {
    if (!Array.isArray(logs) || logs.length === 0) {
        logConsole.textContent = "No logs yet.";
        return;
    }
    logConsole.textContent = logs.join("\n");
}

function renderUniverse(symbols) {
    universeBody.innerHTML = "";
    if (!symbols || symbols.length === 0) {
        universeBody.innerHTML = "<tr><td colspan='2'>No universe loaded yet.</td></tr>";
        return;
    }

    symbols.forEach((symbol, i) => {
        const tr = document.createElement("tr");
        tr.innerHTML = `<td>${i + 1}</td><td>${symbol}</td>`;
        universeBody.appendChild(tr);
    });
}

function rowIsNewHit(row) {
    const ms = row.recorded_at_ms;
    if (ms == null || Number.isNaN(Number(ms))) return false;
    const age = Date.now() - Number(ms);
    return age >= 0 && age < LIVE_HIT_HIGHLIGHT_MS;
}

function renderScannerMatches(matches) {
    liveScannerBody.innerHTML = "";
    if (!Array.isArray(matches) || matches.length === 0) {
        liveScannerBody.innerHTML = "<tr><td colspan='7'>No scanner matches yet.</td></tr>";
        return;
    }
    const symbolCounts = new Map();
    for (const row of matches) {
        const symbol = String(row.symbol || "").trim();
        if (!symbol) continue;
        symbolCounts.set(symbol, (symbolCounts.get(symbol) || 0) + 1);
    }
    matches.forEach((row) => {
        const ltpChange = Number(row.ltp_change_pct || 0);
        const ltpChangeText = `${ltpChange >= 0 ? "+" : ""}${ltpChange.toFixed(2)}%`;
        const rvolX = Number(row.relative_volume_x || 0);
        const rvolPct = Number(row.relative_volume_pct || 0);
        const symbol = String(row.symbol || "").trim();
        const isRepeatedSymbol = symbol && (symbolCounts.get(symbol) || 0) > 1;
        const tr = document.createElement("tr");
        if (isRepeatedSymbol) {
            tr.classList.add("scanner-row-repeat");
        }
        if (rowIsNewHit(row)) {
            tr.classList.add("scanner-row-new");
        }
        tr.innerHTML = `
            <td>${row.hit_id != null ? row.hit_id : "-"}</td>
            <td>${row.symbol}</td>
            <td>${Number(row.ltp || 0).toFixed(2)}</td>
            <td>${row.time_step || "-"}</td>
            <td>${rvolX.toFixed(2)}x (${rvolPct.toFixed(1)}%)</td>
            <td>${ltpChangeText}</td>
            <td>${Number(row.value_cr || 0).toFixed(2)}</td>
        `;
        liveScannerBody.appendChild(tr);
    });
}

function syncScanGeneration(data) {
    const gen = data.scan_generation;
    if (gen == null) return;
    if (clientScanGeneration !== gen) {
        clientScanGeneration = gen;
        const checks = data.live_checks || [];
        lastLiveCheckSeq = checks.reduce((m, r) => Math.max(m, Number(r.seq) || 0), 0);
        const matches = data.matches || [];
        lastLoggedHitId = matches.reduce((m, r) => Math.max(m, Number(r.hit_id) || 0), 0);
    }
}

function processLiveChecksForConsole(checks) {
    if (!Array.isArray(checks)) return;
    let maxSeen = lastLiveCheckSeq;
    for (const row of checks) {
        const seq = Number(row.seq);
        if (!seq || seq <= lastLiveCheckSeq) continue;
        console.log(
            "[LIVE CHECK]",
            row.symbol,
            "| value_cr=",
            row.value_cr,
            "| volume=",
            row.volume,
            "| cond1(value>min Cr)=",
            row.cond_value,
            "| cond2(vol>SMA×mult)=",
            row.cond_volume,
            "| both_ok=",
            row.matched,
            "| api=",
            row.api,
            "| ms=",
            row.latency_ms
        );
        if (seq > maxSeen) maxSeen = seq;
    }
    if (maxSeen > lastLiveCheckSeq) {
        lastLiveCheckSeq = maxSeen;
    }
}

function logNewHitsToConsole(matches) {
    if (!Array.isArray(matches)) return;
    const newOnes = matches
        .filter((r) => Number(r.hit_id) > lastLoggedHitId)
        .sort((a, b) => Number(a.hit_id) - Number(b.hit_id));
    for (const row of newOnes) {
        console.log(
            "[LIVE HIT]",
            row.symbol,
            "| hit_id=",
            row.hit_id,
            "| value_cr=",
            row.value_cr,
            "| volume=",
            row.volume,
            "| cond1=",
            row.cond_value,
            "| cond2=",
            row.cond_volume
        );
    }
    const maxId = matches.reduce((m, r) => Math.max(m, Number(r.hit_id) || 0), 0);
    if (maxId > lastLoggedHitId) {
        lastLoggedHitId = maxId;
    }
}

async function loadSettings() {
    try {
        const res = await fetch("/api/settings");
        const data = await res.json();
        if (data.ok && data.settings) {
            minValueCrInput.value = data.settings.min_value_cr ?? 4;
            volumeMultiplierInput.value = data.settings.volume_multiplier ?? 30;
            smaPeriodInput.value = data.settings.sma_period ?? 1125;
        }
    } catch (error) {
        setLogs([`Settings load failed: ${error}`]);
    }
}

function startStatusPolling() {
    const pollStatus = async () => {
        try {
            const res = await fetch("/api/status");
            const data = await res.json();
            if (!data.ok) return;
            syncScanGeneration(data);
            processLiveChecksForConsole(data.live_checks || []);
            logNewHitsToConsole(data.matches || []);
            renderScannerMatches(data.matches || []);
            if (Array.isArray(data.logs) && data.logs.length > 0) {
                setLogs(data.logs);
            }
            connectionStatusEl.textContent = data.scanner_active ? "Live" : "Connected";
            if (data.scanner_active) {
                connectionStatusEl.classList.add("live");
            } else {
                connectionStatusEl.classList.remove("live");
            }
        } catch (error) {
            // Keep UI stable silently during polling.
        }
    };

    if (statusPoller) {
        clearInterval(statusPoller);
    }
    pollStatus();
    statusPoller = setInterval(pollStatus, 2000);
}

async function hitApi(endpoint) {
    const res = await fetch(endpoint, { method: "POST" });
    return res.json();
}

startBtn.addEventListener("click", async () => {
    lastActionEl.textContent = "Starting...";
    connectionStatusEl.textContent = "Starting";
    connectionStatusEl.classList.remove("live");

    try {
        const data = await hitApi("/api/start");
        if (!data.ok) {
            lastActionEl.textContent = "Start failed";
            setLogs(data.logs || [data.message || "Unknown error"]);
            return;
        }

        universeCountEl.textContent = data.universe_count ?? 0;
        objectsCountEl.textContent = (data.fyers_objects || []).length;
        lastActionEl.textContent = "Start completed";
        connectionStatusEl.textContent = "Connected";
        connectionStatusEl.classList.add("live");
        renderUniverse(data.universe_preview || []);
        setLogs(data.logs || []);
        startStatusPolling();
    } catch (error) {
        lastActionEl.textContent = "Start failed";
        setLogs([`Request failed: ${error}`]);
    }
});

enterBtn.addEventListener("click", async () => {
    lastActionEl.textContent = "Live scanner starting...";
    try {
        const data = await hitApi("/api/enter");
        setLogs(data.logs || [data.message || "Enter clicked"]);
        startStatusPolling();
    } catch (error) {
        setLogs([`Enter failed: ${error}`]);
    }
});

stopBtn.addEventListener("click", async () => {
    lastActionEl.textContent = "Stop clicked";
    connectionStatusEl.textContent = "Disconnected";
    connectionStatusEl.classList.remove("live");
    try {
        const data = await hitApi("/api/stop");
        setLogs(data.logs || [data.message || "Stopped"]);
        if (statusPoller) {
            clearInterval(statusPoller);
            statusPoller = null;
        }
    } catch (error) {
        setLogs([`Stop failed: ${error}`]);
    }
});

settingsBtn.addEventListener("click", async () => {
    await loadSettings();
    settingsModal.classList.remove("hidden");
});

settingsCloseBtn.addEventListener("click", () => {
    settingsModal.classList.add("hidden");
});

settingsSaveBtn.addEventListener("click", async () => {
    const payload = {
        min_value_cr: Number(minValueCrInput.value),
        volume_multiplier: Number(volumeMultiplierInput.value),
        sma_period: Number(smaPeriodInput.value),
    };
    try {
        const res = await fetch("/api/settings", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(payload),
        });
        const data = await res.json();
        if (!data.ok) {
            setLogs(data.logs || [data.message || "Settings update failed"]);
            return;
        }
        settingsModal.classList.add("hidden");
        setLogs(data.logs || ["Settings saved"]);
    } catch (error) {
        setLogs([`Settings save failed: ${error}`]);
    }
});

// Restore existing state on refresh/reopen without clicking Start/Enter.
startStatusPolling();
