/**
 * pi-bridge protocol: strict JSONL framing over a Unix socket.
 * Same framing rules as pi RPC mode: split records ONLY on LF (\n),
 * never on Unicode line/paragraph separators (U+2028/U+2029).
 *
 * Wire format (protocol v2 — unified single-mode, multi-client):
 *   request:            {"v":2,"id":"<unique>","type":"<command>",...}
 *   response:           {"v":2,"id":"<unique>","type":"response","success":true,"data":...}
 *                       {"v":2,"id":"<unique>","type":"response","success":false,"error":"..."}
 *   server frames:      {"v":2,"sessionId":"...","seq":N,"type":"hello"|"event"|"settled",...}
 *
 * Any number of clients may connect simultaneously. Control commands are
 * executed serially (one mutex queue) and each request gets its own response.
 * Event frames are fanned out to every subscribed connection; each frame is
 * journaled with a monotonically increasing `seq` for since-based replay.
 *
 * Invariant: exactly ONE response per request, always, even on internal errors.
 */
export declare const PROTOCOL_VERSION = 2;
/** Hard cap for a single inbound JSONL record. Oversized lines surface as parse_error, not a throw. */
export declare const MAX_FRAME_BYTES: number;
export interface BridgeRequest {
    v: number;
    id: string;
    type: string;
    [key: string]: unknown;
}
export interface BridgeResponse {
    v: number;
    id: string;
    type: "response";
    success: boolean;
    data?: unknown;
    error?: string;
}
/** Server-initiated frame (hello / event / settled). Carries the session id and a monotonic seq. */
export interface BridgeFrame {
    v: number;
    sessionId?: string;
    seq: number;
    type: string;
    [key: string]: unknown;
}
/** Accumulates raw bytes and emits complete LF-terminated JSON records. */
export declare class JsonlDecoder {
    private maxFrameBytes;
    private buffer;
    constructor(maxFrameBytes?: number);
    /** Feed raw bytes; returns all complete records (parsed objects) so far. */
    push(chunk: Buffer): unknown[];
}
export declare function encodeRecord(record: unknown): Buffer;
