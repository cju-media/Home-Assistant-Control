// ha-client.js — Node for Max client with auto-launching bridge + runtime IP/URL control
const maxApi = require('max-api');
const axios = require('axios');
const { EventSource } = require('eventsource');
const path = require('path');
const fs = require('fs');
const { spawn } = require('child_process');

let BASE = 'http://127.0.0.1:3003';
let es = null;

// ---- Bridge path (portable) ----
const bridgePath = path.join(__dirname, 'ha-bridge-server.js');
maxApi.outlet('bridge-path', bridgePath);

// Optional: persist client BASE between runs
const cfgPath = path.join(__dirname, 'ha-client.config.json');
(function loadSavedBase() {
    try {
        const cfg = JSON.parse(fs.readFileSync(cfgPath, 'utf8'));
        if (cfg?.base && typeof cfg.base === 'string') {
            BASE = cfg.base;
            maxApi.outlet('base', BASE);
        }
    } catch { }
})();

// Track spawned bridge process
let bridgeProc = null;
let isLaunching = false;

// ---- HTTP helpers ----
async function get(pathname) {
    const { data } = await axios.get(`${BASE}${pathname}`, { timeout: 5000 });
    return data;
}
async function post(pathname, body) {
    const { data } = await axios.post(`${BASE}${pathname}`, body, { timeout: 30000 });
    return data;
}
async function health() {
    try { return await get('/health'); } catch { return null; }
}

// ---- Bridge health probe ----
async function bridgeHealthy() {
    try {
        const d = await get('/health');
        return !!d?.ok;
    } catch {
        return false;
    }
}

// ---- Launch / Kill bridge ----
async function launchBridge({ env = {} } = {}) {
    if (bridgeProc || isLaunching) return;

    isLaunching = true;
    try {
        // Already running? (server_up is true even if HA not yet connected)
        const h0 = await health();
        if (h0 && h0.server_up) {
            maxApi.outlet('bridge_status', 'already_running');
            // Also start background watcher to announce healthy when HA connects
            (async () => {
                for (; ;) {
                    const hx = await health();
                    if (hx && (hx.ok === true || hx.ha_connected === true)) {
                        maxApi.outlet('bridge_status', 'healthy');
                        break;
                    }
                    await new Promise((r) => setTimeout(r, 1000));
                }
            })().catch(() => { });
            isLaunching = false;
            return;
        }

        // Use same Node as node.script
        const nodeBin = process.execPath;

        // Spawn the bridge in this folder
        bridgeProc = spawn(nodeBin, [bridgePath], {
            cwd: __dirname,
            env: { ...process.env, ...env }, // can override HA_URL/HA_TOKEN/PORT
            stdio: ['ignore', 'pipe', 'pipe'],
            windowsHide: true,
        });

        bridgeProc.stdout.on('data', (buf) => {
            const line = String(buf).trim();
            maxApi.outlet('bridge_stdout', line);
            if (line.startsWith('BRIDGE_READY ')) {
                const url = line.slice('BRIDGE_READY '.length);
                maxApi.outlet('bridge_ready', url);
            }
        });
        bridgeProc.stderr.on('data', (buf) => {
            maxApi.outlet('bridge_stderr', String(buf).trim());
        });
        bridgeProc.on('exit', (code, sig) => {
            maxApi.outlet('bridge_exit', code ?? '', sig ?? '');
            bridgeProc = null;
        });

        // Phase 1: wait for server to be up (Express listening)
        let serverUp = false;
        for (let i = 0; i < 40; i++) { // ~12s at 300ms
            const h = await health();
            if (h && h.server_up) { serverUp = true; break; }
            if (!bridgeProc) return; // killed or crashed (reported via bridge_exit)
            await new Promise((r) => setTimeout(r, 300));
        }
        if (!serverUp) {
            maxApi.outlet('bridge_status', 'timeout_waiting_for_health'); // server failed to start
            isLaunching = false;
            return;
        }
        maxApi.outlet('bridge_status', 'server_up');

        // Phase 2: watch for HA to become healthy (auth_ok)
        (async () => {
            for (; ;) {
                const h = await health();
                if (h && (h.ok === true || h.ha_connected === true)) {
                    maxApi.outlet('bridge_status', 'healthy');
                    break;
                }
                await new Promise((r) => setTimeout(r, 1000));
            }
        })().catch(() => { });

        isLaunching = false;
        return;
    } catch (e) {
        maxApi.outlet('error', 'launch_bridge', e.message);
    } finally {
        isLaunching = false;
    }
}

async function killBridge() {
    if (!bridgeProc) return;
    const proc = bridgeProc;
    try {
        // Wait for the exit, otherwise a relaunch sees the dying bridge as "already_running"
        const exited = new Promise((r) => proc.once('exit', r));
        proc.kill();
        await exited;
        maxApi.outlet('bridge_status', 'killed');
    } catch (e) {
        maxApi.outlet('error', 'kill_bridge', e.message);
    } finally {
        bridgeProc = null;
    }
}

// Relaunch the bridge with new settings. Requests are queued, and any launch still
// in progress is stopped first, so a set_* message sent right after load isn't lost.
let restartQueue = Promise.resolve();
function restartBridge(env) {
    const run = async () => {
        await killBridge();
        while (isLaunching) await new Promise((r) => setTimeout(r, 50));
        await killBridge();
        await launchBridge({ env });

        // A bridge we didn't start (e.g. from the patch's [shell]) may own the port:
        // pass the settings to it instead.
        const info = await get('/info').catch(() => null);
        const updates = {};
        if (env.HA_URL && info && info.ha_url !== env.HA_URL) updates.ha_url = env.HA_URL;
        if (env.HA_TOKEN && info && !bridgeProc) updates.ha_token = env.HA_TOKEN;
        if (Object.keys(updates).length) await post('/admin/reconnect', updates);
    };
    restartQueue = restartQueue.then(run).catch((e) => maxApi.outlet('error', 'restart_bridge', e.message));
    return restartQueue;
}

// ---- Auto-launch on load if not healthy ----
(async () => {
    const h = await health();
    if (!h || !h.server_up) {
        await launchBridge();
    } else {
        // Server is up; announce and watch for HA to become healthy
        maxApi.outlet('bridge_status', 'server_up');
        (async () => {
            for (; ;) {
                const hx = await health();
                if (hx && (hx.ok === true || hx.ha_connected === true)) {
                    maxApi.outlet('bridge_status', 'healthy');
                    break;
                }
                await new Promise((r) => setTimeout(r, 1000));
            }
        })().catch(() => { });
    }
})().catch((e) => maxApi.outlet('error', 'autostart', e.message));

// ---- Public handlers ----

// Base URL (bridge address) controls
maxApi.addHandler('base', (url) => {
    // Accept "host:port" as well as a full URL
    const u = String(url).trim().replace(/\/$/, '');
    BASE = /^https?:\/\//.test(u) ? u : `http://${u}`;
    maxApi.outlet('base', BASE);
});

maxApi.addHandler('get_base', () => maxApi.outlet('base', BASE));

maxApi.addHandler('set_base', (url) => {
    if (typeof url === 'string' && /^https?:\/\//.test(url)) {
        BASE = url.replace(/\/$/, '');
        maxApi.outlet('base', BASE);
    } else {
        maxApi.outlet('error', 'set_base', 'Provide full URL like http://192.168.1.50:3001');
    }
});

maxApi.addHandler('set_base_hostport', (host, port = '3001') => {
    if (!host) return maxApi.outlet('error', 'set_base_hostport', 'host required');
    BASE = `http://${host}:${port}`;
    maxApi.outlet('base', BASE);
});

maxApi.addHandler('save_base', () => {
    try {
        fs.writeFileSync(cfgPath, JSON.stringify({ base: BASE }, null, 2));
        maxApi.outlet('saved_base', BASE);
    } catch (e) {
        maxApi.outlet('error', 'save_base', e.message);
    }
});

// Bridge lifecycle
maxApi.addHandler('health', async () => {
    maxApi.outlet('health', (await bridgeHealthy()) ? 1 : 0);
});

maxApi.addHandler('launch_bridge', async (...envPairs) => {
    // launch_bridge [KEY value] ...
    const extraEnv = {};
    for (let i = 0; i + 1 < envPairs.length; i += 2) {
        extraEnv[String(envPairs[i]).toUpperCase()] = String(envPairs[i + 1]);
    }
    await launchBridge({ env: extraEnv });
});

maxApi.addHandler('kill_bridge', async () => {
    await killBridge();
});

// Change Home Assistant connection (relaunch bridge with overrides)
maxApi.addHandler('set_ha_url', async (wsUrl) => {
    if (!wsUrl || !/^wss?:\/\//.test(wsUrl)) {
        return maxApi.outlet('error', 'set_ha_url', 'Use ws:// or wss:// URL');
    }
    await restartBridge({ HA_URL: wsUrl });
    maxApi.outlet('ha_url', wsUrl);
});

maxApi.addHandler('set_ha_ip', async (ip) => {
    if (typeof ip !== 'string' || ip.trim() === '') {
        return maxApi.outlet('error', 'set_ha_ip', 'IP required');
    }
    let wsUrl = ip.trim();
    if (!wsUrl.startsWith('ws://') && !wsUrl.startsWith('wss://')) {
        // If port/path is missing, add default port and path
        if (!wsUrl.includes(':')) {
            wsUrl = `ws://${wsUrl}:8123/api/websocket`;
        } else {
            // If port is present but path missing, ensure path is appended
            if (!wsUrl.includes('/')) {
                wsUrl = `ws://${wsUrl}/api/websocket`;
            } else {
                wsUrl = `ws://${wsUrl}`;
            }
        }
    }
    await restartBridge({ HA_URL: wsUrl });
    maxApi.outlet('ha_url', wsUrl);
});

maxApi.addHandler('set_ha_token', async (token) => {
    if (!token) return maxApi.outlet('error', 'set_ha_token', 'token required');
    await restartBridge({ HA_TOKEN: token });
    maxApi.outlet('ha_token_set', 1);
});

maxApi.addHandler('set_bridge_port', async (port = '3001') => {
    const p = String(port);
    await restartBridge({ PORT: p });
    // Update BASE to use the new port on current host
    try {
        const u = new URL(BASE);
        u.port = p;
        BASE = u.toString().replace(/\/$/, '');
    } catch {
        BASE = `http://127.0.0.1:${p}`;
    }
    maxApi.outlet('base', BASE);
});

// HA operations
maxApi.addHandler('call', async (...args) => {
    try {
        const [domain, service, ...rest] = args;
        const data = kvToObj(rest);
        const out = await post('/call_service', { domain, service, data });
        maxApi.outlet('call_ok', domain, service);
        if (out?.result) maxApi.outlet('call_result', JSON.stringify(out.result));
    } catch (e) {
        maxApi.outlet('error', 'call', e.response?.data?.error || e.message);
    }
});

maxApi.addHandler('states', async () => {
    try {
        const states = await get('/states');
        maxApi.outlet('states_json', JSON.stringify(states));
    } catch (e) {
        maxApi.outlet('error', 'states', e.message);
    }
});

maxApi.addHandler('config', async () => {
    try {
        const cfg = await get('/config');
        maxApi.outlet('config_json', JSON.stringify(cfg));
    } catch (e) {
        maxApi.outlet('error', 'config', e.message);
    }
});

maxApi.addHandler('template', async (template, varsJSON = '{}') => {
    try {
        const variables = JSON.parse(varsJSON);
        const out = await post('/render_template', { template, variables });
        maxApi.outlet('template_result', String(out.result));
    } catch (e) {
        maxApi.outlet('error', 'template', e.message);
    }
});

// Event subscription
maxApi.addHandler('subscribe', (eventType = '') => {
    try {
        if (es) { es.close(); es = null; }
        const url = `${BASE}/events${eventType ? `?type=${encodeURIComponent(eventType)}` : ''}`;
        es = new EventSource(url);
        es.onopen = () => maxApi.outlet('sub_open', eventType || 'all');
        es.onerror = (err) => maxApi.outlet('sub_error', String(err));
        es.addEventListener('event', (msg) => {
            try {
                const payload = JSON.parse(msg.data);
                const evt = payload.event || {};
                if (evt.event_type === 'state_changed') {
                    const d = evt.data || {};
                    maxApi.outlet(
                        'state_changed',
                        d.entity_id || '',
                        d.old_state?.state || '',
                        d.new_state?.state || '',
                        JSON.stringify(d.new_state || {})
                    );
                } else {
                    maxApi.outlet('event', evt.event_type || '', JSON.stringify(evt));
                }
            } catch (e) {
                maxApi.outlet('error', 'event_parse', e.message);
            }
        });
    } catch (e) {
        maxApi.outlet('error', 'subscribe', e.message);
    }
});

maxApi.addHandler('unsubscribe', () => {
    try { es?.close(); es = null; maxApi.outlet('sub_closed'); } catch { }
});

// ---- utils ----
function kvToObj(args) {
    if (args.length === 0) return {};
    const maybeJSON = args[args.length - 1];
    if (typeof maybeJSON === 'string' && (maybeJSON.trim().startsWith('{') || maybeJSON.trim().startsWith('['))) {
        try { return JSON.parse(maybeJSON); } catch { }
    }
    const out = {};
    for (let i = 0; i < args.length; i += 2) {
        const k = String(args[i]);
        const v = args[i + 1];
        if (typeof v === 'undefined') break;
        if (v === 'true') out[k] = true;
        else if (v === 'false') out[k] = false;
        else if (!isNaN(Number(v))) out[k] = Number(v);
        else out[k] = v;
    }
    return out;
}

// Ensure bridge is killed when this node.script is unloaded
process.on('exit', () => {
    try { bridgeProc?.kill(); } catch { }
});