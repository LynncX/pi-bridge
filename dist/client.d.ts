import { type BridgeFrame } from "./protocol.js";
/** Registry mirror of the server-side entry (subset the client needs). */
export interface BridgeRegistryEntry {
    pid: number;
    socketPath: string;
    protocol: number;
    sessionId: string | null;
    sessionFile: string | null;
    cwd: string;
    startedAt: string;
}
export interface BridgeTargetRef {
    sessionId?: string;
    sessionFile?: string;
    pid?: number;
    socketPath?: string;
    registryPath?: string;
}
/** Read the shared registry (missing/corrupt file -> empty). */
export declare function readBridgeRegistry(registryPath?: string): BridgeRegistryEntry[];
/** One live socket connection to a remote pi-bridge. Reconnects are the caller's job. */
export declare class RemoteBridge {
    #private;
    readonly entry: BridgeRegistryEntry;
    constructor(entry: BridgeRegistryEntry, connectTimeoutMs?: number);
    get failed(): Error | null;
    /** One command round-trip. timeoutMs <= 0 means no timeout. */
    request(type: string, payload?: Record<string, unknown>, timeoutMs?: number, explicitId?: string): Promise<Record<string, unknown>>;
    /** Live frame delivery (hello/event/settled); starts a server-side subscription. */
    subscribe(listener: (frame: BridgeFrame) => void, since?: number): Promise<() => void>;
    /** Tap frames without starting a server-side subscription (local correlation only). */
    addListener(listener: (frame: BridgeFrame) => void): () => void;
    unsubscribe(): Promise<void>;
    close(): void;
}
/**
 * Session-level handle over one remote bridge: generic commands plus the
 * settled-frame correlation a prompter needs. The request id doubles as the
 * run id: the server stamps `settled` (and forwarded events) with it.
 */
export declare class BridgeSessionHandle {
    #private;
    readonly remote: RemoteBridge;
    constructor(remote: RemoteBridge);
    request(type: string, payload?: Record<string, unknown>, timeoutMs?: number): Promise<Record<string, unknown>>;
    /** Wait for the settled frame stamped with this request id. timeoutMs <= 0 = unbounded. */
    awaitSettled(requestId: string, timeoutMs?: number): Promise<BridgeFrame>;
    /** Prompt the remote session; resolves only when that run settles. */
    prompt(message: string, timeoutMs?: number, explicitRequestId?: string): Promise<{
        requestId: string;
        settled: BridgeFrame | undefined;
    }>;
    inject(messages: ReadonlyArray<{
        role: "user" | "assistant";
        text: string;
    }>): Promise<Record<string, unknown>>;
    abort(): Promise<void>;
    close(): void;
}
/**
 * Facade for same-process callers: resolve a registry target and open handles.
 * One RemoteBridge per socket path; handles are cheap views over it.
 */
export declare class BridgeClient {
    #private;
    readonly registryPath: string;
    constructor(registryPath?: string);
    /** Resolve a target reference to a live registry entry (stale pids are skipped). */
    resolveEntry(ref: BridgeTargetRef): BridgeRegistryEntry | undefined;
    /** Open (or reuse) the connection to a resolved entry. */
    session(ref: BridgeTargetRef): {
        handle: BridgeSessionHandle;
        entry: BridgeRegistryEntry;
    };
    closeAll(): void;
}
