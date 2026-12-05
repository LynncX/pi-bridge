/**
 * Unit tests for JsonlDecoder (pure functions, no socket needed).
 * Run: node_modules/.bin/tsx test/unit-decoder.ts
 * Created: 2026-12-04. Goal: framing invariants after the multi-client refactor.
 */
import assert from "node:assert";
import { JsonlDecoder, encodeRecord, PROTOCOL_VERSION } from "../src/protocol.js";

// 1. Records split across chunks decode correctly
{
  const d = new JsonlDecoder();
  const a = encodeRecord({ v: PROTOCOL_VERSION, id: "a", type: "ping" });
  const b = encodeRecord({ v: PROTOCOL_VERSION, id: "b", type: "abort" });
  const all = Buffer.concat([a, b]);
  const out = [...d.push(all.subarray(0, 7)), ...d.push(all.subarray(7, 40)), ...d.push(all.subarray(40))];
  assert.equal(out.length, 2);
  assert.equal((out[0] as any).id, "a");
  assert.equal((out[1] as any).id, "b");
}

// 2. Malformed JSON surfaces as parse_error, never throws
{
  const d = new JsonlDecoder();
  const out = d.push(Buffer.from("not json\n{\"v\":2,\"id\":\"ok\"}\n"));
  assert.equal(out.length, 2);
  assert.equal((out[0] as any).type, "parse_error");
  assert.equal((out[1] as any).id, "ok");
}

// 3. Oversized unterminated frame is dropped as parse_error (no unbounded buffering, no throw)
{
  const d = new JsonlDecoder(64);
  const out = d.push(Buffer.alloc(200, 0x61)); // 'a' x200, no LF
  assert.equal(out.length, 1);
  assert.equal((out[0] as any).type, "parse_error");
  // buffer was dropped; the decoder keeps working normally afterwards
  const next = d.push(Buffer.from('\"v\":2}\n'));
  assert.equal(next.length, 1); // still not valid JSON -> parse_error, buffer state sane
  const last = d.push(Buffer.from('{\"v\":2,\"id\":\"z\"}\n'));
  assert.equal(last.length, 1);
  assert.equal((last[0] as any).id, "z");
}

// 4. Oversized terminated frame: dropped, following frame survives
{
  const d = new JsonlDecoder(64);
  const big = Buffer.from("x".repeat(100) + "\n");
  const good = Buffer.from("{\"v\":2,\"id\":\"g\"}\n");
  const out = d.push(Buffer.concat([big, good]));
  assert.equal(out.length, 2);
  assert.equal((out[0] as any).type, "parse_error");
  assert.equal((out[1] as any).id, "g");
}

// 5. LF-only framing: U+2028/U+2029 inside a JSON string do NOT split records
{
  const d = new JsonlDecoder();
  const line = JSON.stringify({ v: PROTOCOL_VERSION, id: "u", text: "a\u2028b\u2029c" }) + "\n";
  const out = d.push(Buffer.from(line, "utf-8"));
  assert.equal(out.length, 1);
  assert.equal((out[0] as any).text, "a\u2028b\u2029c");
}

// 6. CRLF tolerated; empty lines skipped
{
  const d = new JsonlDecoder();
  const out = d.push(Buffer.from("\r\n{\"v\":2,\"id\":\"c\"}\r\n\n"));
  assert.equal(out.length, 1);
  assert.equal((out[0] as any).id, "c");
}

console.log("decoder unit tests passed");
