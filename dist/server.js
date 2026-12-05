/**
 * pi-bridge server side (runs INSIDE the pi instance as an extension).
 *
 * Unified single-mode design (post-v2): one registry-based Unix socket, any
 * number of simultaneous clients. pi-bridge is infrastructure: it knows
 * nothing about parents, subagents, or message social semantics — upper-layer
 * plugins (pi-subagents, pi-send, scripts) are just protocol clients.
 *
 * Stability design:
 * - Socket server starts ONLY on session_start, never in the extension factory
 *   (factories may run in invocations that never open a session).
 * - session_shutdown handler is idempotent (safe to call multiple times).
 * - Stale socket handling: if the socket file exists but nothing answers,
 *   it is a crash remnant -> unlink and rebind. If something answers, skip.
 * - Control commands are processed SERIALLY (one mutex queue): pi host APIs
 *   are not concurrency-safe. The service unit is a single request: every
 *   request gets its own response; a client never blocks another client's
 *   long-lived event subscription.
 * - Event frames are journaled with a monotonic `seq` and fanned out to every
 *   subscribed connection. A subscriber replays missed frames by `since` seq.
 * - Every command handler and event callback is wrapped in try/catch; errors
 *   become {success:false} responses or log lines. Nothing ever throws into
 *   the pi host.
 * - All diagnostics go to a log file, never stdout (would pollute the TUI).
 */
import { connect, createServer } from "node:net";
import { mkdirSync, readFileSync, renameSync, unlinkSync, writeFileSync, existsSync } from "node:fs";
import { join } from "node:path";
import { homedir } from "node:os";
import { PROTOCOL_VERSION, MAX_FRAME_BYTES, JsonlDecoder, encodeRecord } from "./protocol.js";
const BRIDGE_DIR = join(homedir(), ".cache", "pi-bridge");
const REGISTRY_PATH = join(BRIDGE_DIR, "registry.json");
/** Replay journal caps (frames / bytes), borrowed from the retired v2 mode. */
const JOURNAL_MAX_FRAMES = 512;
const JOURNAL_MAX_BYTES = 8 * 1024 * 1024;
/** Total buffered inject text; further injects fail instead of growing unboundedly. */
const INJECT_MAX_BYTES = 256 * 1024;
/** Inbound byte budget per connection (anti-flood); borrowed from v2. */
const CONN_BYTE_BUDGET = MAX_FRAME_BYTES * 32;
/** Atomic rewrite of the whole registry (single-file, no append-only drift). */
function updateRegistry(fn) {
    mkdirSync(BRIDGE_DIR, { recursive: true });
    let entries = [];
    try {
        entries = JSON.parse(readFileSync(REGISTRY_PATH, "utf-8"));
    }
    catch {
        /* missing or corrupt -> start fresh */
    }
    entries = fn(entries);
    const tmp = REGISTRY_PATH + ".tmp." + process.pid;
    writeFileSync(tmp, JSON.stringify(entries, null, 2));
    renameSync(tmp, REGISTRY_PATH); // atomic replace
}
function writeLog(pid, msg) {
    try {
        const logDir = join(BRIDGE_DIR, "logs");
        mkdirSync(logDir, { recursive: true });
        writeFileSync(join(logDir, `${pid}.log`), `[${new Date().toISOString()}] ${msg}\n`, { flag: "a" });
    }
    catch {
        /* logging must never break the host */
    }
}
export class BridgeServer {
    pi;
    server = null;
    socketPath = null;
    busy = false;
    pending = [];
    conns = new Map();
    sessionId = null;
    ctx;
    /** Monotonic seq for server-initiated journaled frames (event/settled). */
    seq = 0;
    journal = [];
    journalBytes = 0;
    /** Buffered inject blocks, merged into the next prompt under a neutral header. */
    pendingInjects = [];
    pendingInjectBytes = 0;
    /** Request id of the most recent prompt; stamped onto forwarded events. */
    activeRequestId;
    finalAssistant;
    constructor(pi) {
        this.pi = pi;
    }
    /** Idempotent start. Safe to call from every session_start. */
    async start(ctx) {
        this.ctx = ctx;
        this.sessionId = safe(() => ctx.sessionManager.getSessionId()) ?? null;
        if (this.server) {
            this.registerInstance(ctx);
            return;
        }
        const socketPath = join(BRIDGE_DIR, `${process.pid}.sock`);
        mkdirSync(BRIDGE_DIR, { recursive: true });
        if (existsSync(socketPath)) {
            const alive = await this.probe(socketPath);
            if (alive) {
                writeLog(process.pid, "socket already served; assuming another bridge in this process; skipping");
                return;
            }
            try {
                unlinkSync(socketPath); // crash remnant
            }
            catch {
                /* ignore */
            }
        }
        await new Promise((resolve, reject) => {
            const server = createServer((conn) => this.handleConnection(conn, () => ctx));
            server.once("error", reject);
            server.listen(socketPath, () => {
                this.server = server;
                this.socketPath = socketPath;
                resolve();
            });
        }).catch((e) => {
            writeLog(process.pid, `failed to bind socket: ${e}`);
            return;
        });
        if (!this.server)
            return;
        this.registerInstance(ctx);
        writeLog(process.pid, `bridge listening on ${socketPath}`);
    }
    /** Idempotent shutdown, called from session_shutdown. */
    stop() {
        if (this.server) {
            try {
                this.server.close();
            }
            catch {
                /* ignore */
            }
            this.server = null;
        }
        if (this.socketPath) {
            try {
                unlinkSync(this.socketPath);
            }
            catch {
                /* already gone */
            }
            this.socketPath = null;
        }
        for (const conn of this.conns.keys()) {
            try {
                conn.destroy();
            }
            catch {
                /* ignore */
            }
        }
        this.conns.clear();
        const pid = process.pid;
        updateRegistry((entries) => entries.filter((e) => e.pid !== pid));
        writeLog(pid, "bridge stopped");
    }
    registerInstance(ctx) {
        const entry = {
            pid: process.pid,
            socketPath: join(BRIDGE_DIR, `${process.pid}.sock`),
            protocol: PROTOCOL_VERSION,
            capabilities: ["events", "replay", "inject"],
            sessionId: safe(() => ctx.sessionManager.getSessionId()) ?? null,
            sessionFile: safe(() => ctx.sessionManager.getSessionFile()) ?? null,
            cwd: safe(() => ctx.cwd) ?? process.cwd(),
            startedAt: new Date().toISOString(),
        };
        updateRegistry((entries) => [...entries.filter((e) => e.pid !== entry.pid), entry]);
    }
    /** Try connecting to an existing socket; true if something answers. */
    probe(socketPath, timeoutMs = 500) {
        return new Promise((resolve) => {
            const conn = connect(socketPath);
            const done = (v) => {
                conn.destroy();
                resolve(v);
            };
            conn.once("connect", () => done(true));
            conn.once("error", () => done(false));
            setTimeout(() => done(false), timeoutMs);
        });
    }
    handleConnection(conn, getCtx) {
        const state = { bytesIn: 0, subSince: null };
        this.conns.set(conn, state);
        const decoder = new JsonlDecoder();
        // Greeting frame: lets a client learn pid/session/journal head without a
        // request round-trip. Request-based clients simply ignore it.
        this.write(conn, this.hello(getCtx()));
        conn.on("data", (chunk) => {
            state.bytesIn += chunk.byteLength;
            if (state.bytesIn > CONN_BYTE_BUDGET) {
                writeLog(process.pid, `connection byte budget exceeded; dropping client`);
                conn.destroy(new Error("pi-bridge byte budget exceeded."));
                return;
            }
            for (const record of decoder.push(chunk)) {
                this.dispatch(record, conn, state, getCtx);
            }
        });
        conn.on("error", () => {
            /* client vanished; nothing to do */
        });
        conn.on("close", () => {
            this.conns.delete(conn);
        });
    }
    /** Serial execution: commands run one at a time in arrival order. */
    enqueue(job) {
        const run = () => {
            job().finally(() => {
                const next = this.pending.shift();
                if (next)
                    next();
                else
                    this.busy = false;
            });
        };
        if (this.busy)
            this.pending.push(run);
        else {
            this.busy = true;
            run();
        }
    }
    dispatch(record, conn, state, getCtx) {
        const respond = (res) => {
            this.write(conn, res);
        };
        const req = record;
        if (!req || typeof req !== "object" || typeof req.id !== "string") {
            writeLog(process.pid, `dropping malformed record: ${JSON.stringify(record).slice(0, 200)}`);
            return;
        }
        if (req.v !== PROTOCOL_VERSION) {
            respond({ v: PROTOCOL_VERSION, id: req.id, type: "response", success: false, error: `protocol version mismatch (server: ${PROTOCOL_VERSION})` });
            return;
        }
        this.enqueue(async () => {
            try {
                const data = await this.execute(req, conn, state, getCtx());
                respond({ v: PROTOCOL_VERSION, id: req.id, type: "response", success: true, data });
            }
            catch (e) {
                respond({ v: PROTOCOL_VERSION, id: req.id, type: "response", success: false, error: String(e) });
            }
        });
    }
    /** Command set: control + subscription + catch-up. */
    async execute(req, conn, state, ctx) {
        switch (req.type) {
            case "ping":
                return { pid: process.pid, pong: true, time: new Date().toISOString(), head: this.seq };
            case "get_state":
                return {
                    pid: process.pid,
                    sessionId: safe(() => ctx.sessionManager.getSessionId()) ?? null,
                    sessionFile: safe(() => ctx.sessionManager.getSessionFile()) ?? null,
                    cwd: safe(() => ctx.cwd) ?? null,
                    isIdle: safe(() => ctx.isIdle()) ?? null,
                    model: safe(() => ctx.model?.id) ?? null,
                    activeRequestId: this.activeRequestId ?? null,
                    pendingInjects: this.pendingInjects.length,
                    journalHead: this.seq,
                    subscribers: [...this.conns.values()].filter((s) => s.subSince !== null).length,
                };
            case "prompt": {
                const message = typeof req.message === "string" ? req.message : null;
                if (message === null)
                    throw new Error("'message' (string) is required");
                const merged = this.mergeInjects(message);
                // sendUserMessage returns without waiting for the run to finish
                this.activeRequestId = req.id;
                this.finalAssistant = undefined;
                this.pi.sendUserMessage(merged, { expandPromptTemplates: true });
                return {
                    disposition: safe(() => (ctx.isIdle() ? "started" : "queued")) ?? "submitted",
                    requestId: req.id,
                };
            }
            case "abort": {
                safe(() => ctx.abort());
                return { aborted: true };
            }
            case "inject": {
                // Transport-neutral message blocks; buffered and merged into the next prompt.
                const messages = Array.isArray(req.messages) ? req.messages : [];
                let buffered = 0;
                for (const message of messages) {
                    if (message && typeof message === "object" && typeof message.text === "string") {
                        const text = message.text;
                        if (this.pendingInjectBytes + Buffer.byteLength(text) > INJECT_MAX_BYTES) {
                            throw new Error(`inject buffer overflow (cap ${INJECT_MAX_BYTES} bytes, buffered ${this.pendingInjectBytes}); inject rejected`);
                        }
                        this.pendingInjects.push({ role: message.role === "assistant" ? "assistant" : "user", text });
                        this.pendingInjectBytes += Buffer.byteLength(text);
                        buffered++;
                    }
                }
                return { buffered, pending: this.pendingInjects.length };
            }
            case "subscribe": {
                // Start live event delivery; `since` replays journaled frames first.
                const since = typeof req.since === "number" ? req.since : this.seq;
                let replayed = 0;
                for (const { frame } of this.journal) {
                    if ((frame.seq ?? 0) > since && !conn.destroyed) {
                        this.write(conn, frame);
                        replayed++;
                    }
                }
                state.subSince = this.seq;
                return { subscribed: true, head: this.seq, replayed };
            }
            case "unsubscribe": {
                state.subSince = null;
                return { subscribed: false };
            }
            case "replay": {
                // One-shot catch-up without a live subscription.
                const since = typeof req.since === "number" ? req.since : 0;
                let replayed = 0;
                for (const { frame } of this.journal) {
                    if ((frame.seq ?? 0) > since && !conn.destroyed) {
                        this.write(conn, frame);
                        replayed++;
                    }
                }
                return { head: this.seq, replayed };
            }
            default:
                throw new Error(`unknown command: ${req.type}`);
        }
    }
    /** Merge buffered injects into the outgoing text under a neutral header; clears the buffer. */
    mergeInjects(text) {
        if (!this.pendingInjects.length)
            return text;
        const blocks = this.pendingInjects.map((message) => `[injected ${message.role === "assistant" ? "message" : "context"}]\n${message.text}`);
        this.pendingInjects = [];
        this.pendingInjectBytes = 0;
        return `${blocks.join("\n\n")}${text ? `\n\n${text}` : ""}`;
    }
    /**
     * Journalize a server frame and fan it out to every live subscriber.
     * Never throws: event forwarding must not propagate into the pi host.
     */
    emit(frame) {
        try {
            const record = { v: PROTOCOL_VERSION, sessionId: this.sessionId ?? undefined, seq: ++this.seq, ...frame };
            // Cache the frame size next to it: eviction stays O(1) instead of
            // re-stringifying, and nothing leaks onto the wire.
            const size = Buffer.byteLength(JSON.stringify(record));
            if (size >= MAX_FRAME_BYTES) {
                writeLog(process.pid, `dropping oversized frame '${frame.type}' (${size} bytes)`);
                return;
            }
            const entry = { frame: record, size };
            this.journal.push(entry);
            this.journalBytes += size;
            while (this.journal.length > JOURNAL_MAX_FRAMES || this.journalBytes > JOURNAL_MAX_BYTES) {
                const removed = this.journal.shift();
                if (removed)
                    this.journalBytes -= removed.size;
            }
            for (const [conn, state] of this.conns) {
                if (state.subSince === null || conn.destroyed)
                    continue;
                state.subSince = record.seq;
                this.write(conn, record);
            }
        }
        catch (e) {
            writeLog(process.pid, `emit failed: ${e instanceof Error ? e.message : e}`);
        }
    }
    hello(ctx) {
        return {
            v: PROTOCOL_VERSION,
            type: "hello",
            seq: this.seq,
            sessionId: safe(() => ctx.sessionManager.getSessionId()) ?? undefined,
            pid: process.pid,
            cwd: safe(() => ctx.cwd) ?? process.cwd(),
            model: safe(() => (ctx.model?.provider && ctx.model.id ? `${ctx.model.provider}/${ctx.model.id}` : undefined)),
            isIdle: safe(() => ctx.isIdle()),
        };
    }
    /** Write raw bytes to a connection; write failures are the client's problem. */
    write(conn, record) {
        try {
            conn.write(encodeRecord(record));
        }
        catch {
            /* client gone */
        }
    }
    /** Wire host event forwarding into the journal + fan-out. Called once from registration. */
    attachEventForwarding() {
        const on = this.pi.on;
        on("message_end", (event) => {
            const message = event.message;
            if (message?.role === "assistant")
                this.finalAssistant = message;
            this.emit({ type: "event", requestId: this.activeRequestId, event: { type: "message_end", message } });
        });
        on("tool_execution_start", (event) => {
            this.emit({ type: "event", requestId: this.activeRequestId, event: { type: "tool_execution_start", toolCallId: event.toolCallId, toolName: event.toolName, args: event.args } });
        });
        on("tool_execution_end", (event) => {
            this.emit({ type: "event", requestId: this.activeRequestId, event: { type: "tool_execution_end", toolCallId: event.toolCallId, toolName: event.toolName, isError: event.isError } });
        });
        on("agent_settled", (_event, ctx) => {
            const requestId = this.activeRequestId;
            this.emit({ type: "settled", requestId, idle: safe(() => ctx.isIdle()) === true, pending: safe(() => ctx.hasPendingMessages?.()) === true, ...(this.finalAssistant ? { finalAssistant: this.finalAssistant } : {}) });
            if (safe(() => ctx.isIdle()) === true)
                this.activeRequestId = undefined;
        });
    }
}
/** Catch-everything helper: never let a host API probe throw. */
function safe(fn) {
    try {
        return fn();
    }
    catch {
        return undefined;
    }
}
export function registerBridge(pi) {
    const server = new BridgeServer(pi);
    pi.on("session_start", async (_event, ctx) => {
        try {
            await server.start(ctx);
        }
        catch (e) {
            writeLog(process.pid, `session_start handler failed: ${e instanceof Error ? e.stack : e}`);
        }
    });
    pi.on("session_shutdown", async () => {
        server.stop();
    });
    server.attachEventForwarding();
    // Note: no session_before_switch handler — switching sessions fires
    // session_start again, which refreshes registry metadata idempotently.
}
