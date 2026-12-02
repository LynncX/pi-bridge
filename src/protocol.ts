/**
 * pi-bridge protocol: strict JSONL framing over a Unix socket.
 * Same framing rules as pi RPC mode: split records ONLY on LF (\n),
 * never on Unicode line/paragraph separators (U+2028/U+2029).
 *
 * Wire format:
 *   request:  {"v":1,"id":"<unique>","type":"<command>",...}
 *   response: {"v":1,"id":"<unique>","type":"response","success":true,"data":...}
 *             {"v":1,"id":"<unique>","type":"response","success":false,"error":"..."}
 *
 * Invariant: exactly ONE response per request, always, even on internal errors.
 */

export const PROTOCOL_VERSION = 1;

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

/** Accumulates raw bytes and emits complete LF-terminated JSON records. */
export class JsonlDecoder {
  private buffer = Buffer.alloc(0);

  /** Feed raw bytes; returns all complete records (parsed objects) so far. */
  push(chunk: Buffer): unknown[] {
    this.buffer = this.buffer.length === 0 ? Buffer.from(chunk) : Buffer.concat([this.buffer, chunk]);
    const records: unknown[] = [];
    for (;;) {
      const idx = this.buffer.indexOf(0x0a); // LF only — binary-safe
      if (idx === -1) break;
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
