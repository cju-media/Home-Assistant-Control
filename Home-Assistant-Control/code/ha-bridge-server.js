// ha-bridge-server.js
require('dotenv').config({ path: require('path').join(__dirname, '.env') });
const WebSocket = require('ws');
const express = require('express');
const cors = require('cors');
const os = require('os');

const HA_URL = process.env.HA_URL || 'ws://homeassistant.local:8123/api/websocket';
const HA_TOKEN = process.env.HA_TOKEN;
const PORT = Number(process.env.PORT || 3003);
let listenPort = PORT;

const localBase = () => `http://127.0.0.1:${listenPort}`;

if (!HA_TOKEN) {
    console.error('Missing HA_TOKEN in .env');
    process.exit(1);
}

// ----- "Ready" latch for Max [shell] / node.script consumers -----
let serverListening = false;
let haReady = false;
let readyEmitted = false;
function emitReady() {
    if (!readyEmitted && serverListening && haReady) {
        // Single, machine-parseable line:
        // Max can [route BRIDGE_READY] to detect this event.
        console.log(`BRIDGE_READY ${localBase()}`);
        readyEmitted = true;
    }
}

class HAWS {
    constructor({ url, token, pingMs = 25000, reconnectMs = 2000, callTimeoutMs = 20000, holdMs = 10 * 60 * 1000 }) {
        this.url = url;
        this.token = token;
        this.pingMs = pingMs;
        this.reconnectMs = reconnectMs;
        this.callTimeoutMs = callTimeoutMs;
        this.holdMs = holdMs;             // how long a failed command stays worth re-sending
        this.authFailed = false;
        this.entityStates = new Map();    // entity_id -> state
        this.levels = new Map();          // entity_id -> brightness
        this.stateSubId = null;
        this.slots = new Map();           // entity_id -> { next, held, running, timer }

        this.ws = null;
        this.msgId = 1;
        this.pending = new Map();
        this.authOk = false;
        this.pinger = null;

        // subscription id -> { type, clients:Set(res) }
        this.eventSubs = new Map();
        this.sseClients = new Set(); // listeners for "all events"
    }

    async disconnect() {
        try { this.#stopPing(); } catch { }
        if (this.ws) {
            try { this.ws.terminate(); } catch { }
        }
        this.ws = null;
        this.authOk = false;
        this.#failPending('WebSocket closed'); // the old socket's close event is ignored
    }

    async reconfigure({ url, token } = {}) {
        if (url) this.url = url;
        if (typeof token === 'string') this.token = token;
        haReady = false;
        readyEmitted = false; // allow BRIDGE_READY to emit again on next successful start
        await this.disconnect();
        await this.connect();
    }

    async connect() {
        if (this.ws && (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING)) {
            return;
        }

        await new Promise((resolve) => {
            const ws = this.ws = new WebSocket(this.url, { handshakeTimeout: 10000 });

            this.ws.on('open', () => { });

            this.ws.on('error', (e) => {
                console.error('WS error:', e.message);
            });

            this.ws.on('close', () => { if (ws === this.ws) this.#onClose(); });

            this.ws.on('message', (raw) => { if (ws === this.ws) this.#onMessage(raw, resolve); });
        });

        this.#startPing();
    }

    #onMessage(raw, initialResolve) {
        let msg;
        try {
            msg = JSON.parse(raw);
        } catch {
            return;
        }

        if (msg.type === 'auth_required') {
            this.ws.send(JSON.stringify({ type: 'auth', access_token: this.token }));
            return;
        }

        if (msg.type === 'auth_ok') {
            this.authOk = true;
            this.authFailed = false;
            console.log('[HA] connected');
            haReady = true;            // mark HA ready for the top-level latch
            emitReady();               // if server is listening too, emit BRIDGE_READY
            initialResolve?.();        // resolve connect() awaiter
            this.#trackStates().catch((e) => console.error('[HA] state tracking failed:', e.message));
            return;
        }

        if (msg.type === 'auth_invalid') {
            console.error('HA auth failed:', msg.message || '');
            this.authFailed = true;
            // Reject all in-flight
            this.pending.forEach(({ reject }) => reject(new Error('Auth failed')));
            this.pending.clear();
            return;
        }

        if (msg.type === 'result' && typeof msg.id === 'number') {
            const cb = this.pending.get(msg.id);
            if (!cb) return;
            this.pending.delete(msg.id);
            if (msg.success) cb.resolve(msg.result);
            else cb.reject(new Error(msg.error?.message || 'HA error'));
            return;
        }

        if (msg.type === 'event' && msg.id === this.stateSubId) {
            const d = msg.event?.data;
            if (d?.entity_id) this.#noteState(d.entity_id, d.new_state?.state, d.new_state?.attributes?.brightness);
            return;
        }

        if (msg.type === 'event' && typeof msg.id === 'number') {
            const sub = this.eventSubs.get(msg.id);
            if (sub) {
                // targeted subscribers (SSE tied to this sub)
                sub.clients.forEach((res) => {
                    res.write(`event: event\ndata:${JSON.stringify({ subscription: msg.id, event: msg.event })}\n\n`);
                });
            }
            // broadcast to “all events” listeners
            this.sseClients.forEach((res) => {
                res.write(`event: event\ndata:${JSON.stringify({ subscription: msg.id, event: msg.event })}\n\n`);
            });
            return;
        }

        if (msg.type === 'pong') {
            const cb = this.pending.get(msg.id);
            this.pending.delete(msg.id);
            cb?.resolve();
            return;
        }
    }

    #onClose() {
        this.authOk = false;
        haReady = false;  // lost HA, no longer ready
        readyEmitted = false;
        this.#stopPing();

        // Fail in-flight requests
        this.#failPending('WebSocket closed');

        // Attempt reconnect after a pause, so a down/refusing HA isn't hammered
        setTimeout(() => this.connect().catch(() => { }), this.authFailed ? 30000 : this.reconnectMs);
    }

    #failPending(message) {
        const calls = [...this.pending.values()];
        this.pending.clear();
        calls.forEach(({ reject }) => reject(new Error(message)));
    }

    #startPing() {
        this.#stopPing();
        this.pinger = setInterval(() => {
            // No pong means the connection is dead even if the socket looks open: reconnect
            const ws = this.ws;
            if (!this.authOk) return;
            this.#send({ type: 'ping' }, { timeoutMs: Math.min(10000, this.pingMs) }).catch(() => {
                if (ws === this.ws && ws?.readyState === WebSocket.OPEN) {
                    console.error('[HA] no reply to ping, reconnecting');
                    ws.terminate();
                }
            });
        }, this.pingMs);
    }

    #stopPing() {
        if (this.pinger) clearInterval(this.pinger);
        this.pinger = null;
    }

    #send(payload, { timeoutMs = this.callTimeoutMs, onId } = {}) {
        if (!this.ws || this.ws.readyState !== WebSocket.OPEN || !this.authOk) {
            return Promise.reject(new Error('Not connected to Home Assistant'));
        }
        const id = this.msgId++;
        onId?.(id);
        return new Promise((resolve, reject) => {
            const timer = setTimeout(() => {
                this.pending.delete(id);
                reject(new Error('Home Assistant did not reply in time'));
            }, timeoutMs);
            this.pending.set(id, {
                resolve: (v) => { clearTimeout(timer); resolve(v); },
                reject: (e) => { clearTimeout(timer); reject(e); },
            });
            try {
                this.ws.send(JSON.stringify({ id, ...payload }));
            } catch (e) {
                clearTimeout(timer);
                this.pending.delete(id);
                reject(e);
            }
        });
    }

    // ----- Entity availability -----
    async #trackStates() {
        this.stateSubId = null;
        this.entityStates.clear();
        await this.#send({ type: 'subscribe_events', event_type: 'state_changed' }, { onId: (id) => { this.stateSubId = id; } });
        const states = await this.getStates();
        states.forEach((st) => this.#noteState(st.entity_id, st.state, st.attributes?.brightness));
    }

    #noteState(entityId, state, brightness) {
        this.levels.set(entityId, brightness);
        const before = this.entityStates.get(entityId);
        if (state === undefined) this.entityStates.delete(entityId);
        else this.entityStates.set(entityId, state);
        if (this.slots.has(entityId) && before !== state && (before === 'unavailable' || state === 'unavailable')) {
            console.log(`[HA] ${entityId} is ${state === 'unavailable' ? 'unavailable' : 'available again'}`);
        }
        if (state !== undefined && state !== 'unavailable' && (before === undefined || before === 'unavailable')) this.#resendHeld(entityId);
    }

    // ----- Light/switch commands: one at a time per entity, newest value wins -----
    // The final value must land, so a command that fails is retried, and is sent
    // again when Home Assistant or the device comes back (within holdMs).
    setEntity(domain, service, data) {
        const entityId = data.entity_id;
        let slot = this.slots.get(entityId);
        if (!slot) this.slots.set(entityId, slot = { next: null, held: null, running: false, timer: null });
        clearTimeout(slot.timer);
        slot.held = null;
        slot.next?.resolve({ superseded: true });
        return new Promise((resolve, reject) => {
            slot.next = { domain, service, data, at: Date.now(), tries: 0, resolve, reject };
            this.#runSlot(entityId, slot);
        });
    }

    async #runSlot(entityId, slot) {
        if (slot.running) return;
        slot.running = true;
        while (slot.next) {
            const cmd = slot.next;
            slot.next = null;
            try {
                if (this.entityStates.get(entityId) === 'unavailable') throw new Error('unavailable in Home Assistant');
                cmd.tries++;
                const levelBefore = this.levels.get(entityId);
                cmd.resolve(await this.callService(cmd.domain, cmd.service, cmd.data));
                // Some integrations (decora_wifi) hide failed calls, so check the resulting state
                if (!slot.next && cmd.tries < 3 && !this.#looksApplied(entityId, cmd, levelBefore)) {
                    console.error(`[HA] ${entityId} did not change, retrying`);
                    slot.held = cmd;
                    slot.timer = setTimeout(() => this.#resendHeld(entityId), 1000 * cmd.tries);
                }
            } catch (e) {
                console.error(`[HA] ${entityId} ${cmd.service} not applied: ${e.message}`);
                cmd.reject(new Error(`${entityId}: ${e.message}`));
                if (!slot.next) {
                    slot.held = cmd;
                    // Retry only while connected and available; otherwise wait for it to come back
                    if (this.authOk && this.entityStates.get(entityId) !== 'unavailable' && cmd.tries < 4) {
                        slot.timer = setTimeout(() => this.#resendHeld(entityId), 1000 * 2 ** (cmd.tries - 1));
                    }
                }
            }
        }
        slot.running = false;
    }

    #looksApplied(entityId, { service, data }, levelBefore) {
        const state = this.entityStates.get(entityId);
        if (state !== 'on' && state !== 'off') return true; // unknown: nothing to compare
        const want = data.brightness;
        const wantOn = service === 'turn_on' && want !== 0;
        if ((state === 'on') !== wantOn) return false;
        const level = this.levels.get(entityId);
        if (!wantOn || typeof want !== 'number' || typeof level !== 'number') return true;
        return Math.abs(level - want) <= 8 || level !== levelBefore; // dimmers may clamp to a minimum
    }

    #resendHeld(entityId) {
        const slot = this.slots.get(entityId);
        const cmd = slot?.held;
        if (!cmd || slot.running) return;
        clearTimeout(slot.timer);
        slot.held = null;
        if (Date.now() - cmd.at > this.holdMs) return;
        console.log(`[HA] ${entityId} re-sending last ${cmd.service}`);
        slot.next = cmd;
        this.#runSlot(entityId, slot);
    }

    callService(domain, service, data = {}) {
        return this.#send({ type: 'call_service', domain, service, service_data: data });
    }
    getStates() { return this.#send({ type: 'get_states' }); }
    getConfig() { return this.#send({ type: 'get_config' }); }
    renderTemplate(template, variables = {}) {
        return this.#send({ type: 'render_template', template, variables });
    }

    async subscribe(eventType) {
        let id;
        await this.#send({ type: 'subscribe_events', ...(eventType ? { event_type: eventType } : {}) }, { onId: (i) => { id = i; } });
        this.eventSubs.set(id, { type: eventType || null, clients: new Set() });
        return id;
    }

    async unsubscribe(id) {
        await this.#send({ type: 'unsubscribe_events', subscription: id });
        this.eventSubs.delete(id);
    }
}

(async () => {
    const ha = new HAWS({ url: HA_URL, token: HA_TOKEN, pingMs: Number(process.env.PING_MS || 25000) });

    const app = express();
    app.use(cors());
    app.use(express.json());

    app.get('/info', (_req, res) => {
        res.json({
            ok: true,
            port: listenPort,
            base: localBase(),
            ha_url: ha.url,
            ha_connected: ha.authOk === true
        });
    });

    app.post('/admin/reconnect', async (req, res) => {
        try {
            const { ha_url, ha_token } = req.body || {};
            const updates = {};
            if (typeof ha_url === 'string' && ha_url.trim()) {
                updates.url = ha_url.trim();
                console.log(`[HA Bridge] Received new Home Assistant URL: ${updates.url}`);
            }
            if (typeof ha_token === 'string') updates.token = ha_token; // optional; may be empty to keep current
            if (!updates.url && typeof updates.token === 'undefined') {
                return res.status(400).json({ ok: false, error: 'Provide ha_url and/or ha_token' });
            }
            await ha.reconfigure(updates);
            return res.json({ ok: true, ha_url: ha.url, ha_connected: ha.authOk });
        } catch (e) {
            return res.status(500).json({ ok: false, error: e.message });
        }
    });

    // Health
    app.get('/health', (_req, res) => {
        const ha_connected = ha.authOk === true;
        res.json({ ok: ha_connected, ha_connected, server_up: true });
    });

    // Core APIs
    app.post('/call_service', async (req, res) => {
        try {
            const { domain, service, data } = req.body || {};
            const coalesce = (domain === 'light' || domain === 'switch')
                && (service === 'turn_on' || service === 'turn_off')
                && typeof data?.entity_id === 'string' && !data.entity_id.includes(',');
            const result = coalesce
                ? await ha.setEntity(domain, service, data)
                : await ha.callService(domain, service, data || {});
            res.json({ ok: true, result });
        } catch (e) {
            res.status(500).json({ ok: false, error: e.message });
        }
    });

    app.get('/states', async (_req, res) => {
        try {
            res.json(await ha.getStates());
        } catch (e) {
            res.status(500).json({ error: e.message });
        }
    });

    app.get('/config', async (_req, res) => {
        try {
            res.json(await ha.getConfig());
        } catch (e) {
            res.status(500).json({ error: e.message });
        }
    });

    app.post('/render_template', async (req, res) => {
        try {
            const { template, variables } = req.body || {};
            const out = await ha.renderTemplate(template, variables || {});
            res.json({ ok: true, result: out });
        } catch (e) {
            res.status(500).json({ ok: false, error: e.message });
        }
    });

    // SSE event stream
    // GET /events?type=state_changed (omit type for ALL)
    app.get('/events', async (req, res) => {
        const type = req.query.type || null;

        res.set({
            'Content-Type': 'text/event-stream',
            'Cache-Control': 'no-cache',
            Connection: 'keep-alive',
            'Access-Control-Allow-Origin': '*',
        });
        res.flushHeaders();
        res.write(`event: hello\ndata: ${JSON.stringify({ listening: type || 'all' })}\n\n`);

        // Use / reuse a HA subscription per eventType
        let subId = null;
        try {
            for (const [id, s] of ha.eventSubs.entries()) {
                if ((s.type || null) === (type || null)) { subId = id; break; }
            }
            if (!subId) subId = await ha.subscribe(type);
            ha.eventSubs.get(subId).clients.add(res);
        } catch (e) {
            res.write(`event: error\ndata:${JSON.stringify({ error: e.message })}\n\n`);
        }

        req.on('close', () => {
            try { ha.eventSubs.get(subId)?.clients.delete(res); } catch { }
            res.end();
        });
    });

    async function tryListen(maxHops = 10) {
        return new Promise((resolve, reject) => {
            const server = app.listen(listenPort, () => {
                console.log(`[HA Bridge] listening on ${listenPort}`);
                serverListening = true;
                emitReady();
                resolve(server);
            });
            server.on('error', (err) => {
                if (err && err.code === 'EADDRINUSE' && maxHops > 0) {
                    console.error(`[HA Bridge] Port ${listenPort} in use, trying ${listenPort + 1}`);
                    listenPort += 1;
                    // Try again on the next port
                    tryListen(maxHops - 1).then(resolve).catch(reject);
                } else {
                    console.error('[HA Bridge] Server error:', err?.message || err);
                    reject(err);
                }
            });
        });
    }

    const server = await tryListen(10);

    // Start HA connection in the background; keep server up even if it fails
    ha.connect().catch((e) => {
        console.error('[HA] initial connect error:', e?.message || e);
    });

    // Graceful shutdown (optional)
    function shutdown() {
        try { ha.disconnect(); } catch { }
        try { server.close(() => { }); } catch { }
        process.exit(0);
    }
    process.on('SIGINT', shutdown);
    process.on('SIGTERM', shutdown);
})().catch((e) => {
    console.error('Fatal error starting HA Bridge:', e);
    process.exit(1);
});