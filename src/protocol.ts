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

export const PROTOCOL_VERSION = 2;

/** Hard cap for a single inbound JSONL record. Oversized lines surface as parse_error, not a throw. */
export const MAX_FRAME_BYTES = 1024 * 1024;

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
export class JsonlDecoder {
  private buffer = Buffer.alloc(0);

  constructor(private maxFrameBytes = MAX_FRAME_BYTES) {}

  /** Feed raw bytes; returns all complete records (parsed objects) so far. */
  push(chunk: Buffer): unknown[] {
    this.buffer = this.buffer.length === 0 ? Buffer.from(chunk) : Buffer.concat([this.buffer, chunk]);
    const records: unknown[] = [];
    for (;;) {
      const idx = this.buffer.indexOf(0x0a); // LF only — binary-safe
      // Oversized line: drop it as a parse_error record instead of throwing
      // past the connection boundary (or buffering unboundedly).
      if (idx === -1) {
        if (this.buffer.byteLength > this.maxFrameBytes) {
          records.push({ type: "parse_error", error: `frame exceeds ${this.maxFrameBytes} bytes`, raw: this.buffer.subarray(0, 200).toString("utf-8") });
          this.buffer = Buffer.alloc(0);
        }
        break;
      }
      if (idx > this.maxFrameBytes) {
        records.push({ type: "parse_error", error: `frame exceeds ${this.maxFrameBytes} bytes`, raw: this.buffer.subarray(0, 200).toString("utf-8") });
        this.buffer = this.buffer.subarray(idx + 1);
        continue;
      }
      const line = this.buffer.subarray(0, idx).toString("utf-8");
      this.buffer = this.buffer.subarray(idx + 1);
      const trimmed = line.replace(/\r$/, "");
      if (trimmed.length === 0) continue;
      try {
        records.push(JSON.parse(trimmed));
      } catch (e) {
        // Malformed record: surface as a parse error record, never throw past the boundary
        records.push({ type: "parse_error", error: String(e), raw: trimmed.slice(0, 200) });
      }
    }
    return records;
  }
}

export function encodeRecord(record: unknown): Buffer {
  return Buffer.from(JSON.stringify(record) + "\n", "utf-8");
}
