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
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
export declare class BridgeServer {
    private pi;
    private server;
    private socketPath;
    private busy;
    private pending;
    private conns;
    private sessionId;
    private ctx;
    /** Monotonic seq for server-initiated journaled frames (event/settled). */
    private seq;
    private journal;
    private journalBytes;
    /** Buffered inject blocks, merged into the next prompt under a neutral header. */
    private pendingInjects;
    private pendingInjectBytes;
    /** Request id of the most recent prompt; stamped onto forwarded events. */
    private activeRequestId;
    private finalAssistant;
    constructor(pi: ExtensionAPI);
    /** Idempotent start. Safe to call from every session_start. */
    start(ctx: ExtensionContext): Promise<void>;
    /** Idempotent shutdown, called from session_shutdown. */
    stop(): void;
    private registerInstance;
    /** Try connecting to an existing socket; true if something answers. */
    private probe;
    private handleConnection;
    /** Serial execution: commands run one at a time in arrival order. */
    private enqueue;
    private dispatch;
    /** Command set: control + subscription + catch-up. */
    private execute;
    /** Merge buffered injects into the outgoing text under a neutral header; clears the buffer. */
    private mergeInjects;
    /**
     * Journalize a server frame and fan it out to every live subscriber.
     * Never throws: event forwarding must not propagate into the pi host.
     */
    private emit;
    private hello;
    /** Write raw bytes to a connection; write failures are the client's problem. */
    private write;
    /** Wire host event forwarding into the journal + fan-out. Called once from registration. */
    attachEventForwarding(): void;
}
export declare function registerBridge(pi: ExtensionAPI): void;
