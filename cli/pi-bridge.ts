#!/usr/bin/env node
/**
 * pi-bridge CLI — client for controlling a running pi instance via the
 * pi-bridge extension (Unix socket, JSONL protocol).
 *
 * Reason: give scripts a stable, minimal interface to a live pi session.
 * Created: 2026-02-13. Phase 1 focus: connection stability, clear errors.
 *
 * Usage:
 *   pi-bridge ping                                  # probe any live instance
 *   pi-bridge --id <pid> get_state                  # target a specific instance
 *   pi-bridge prompt "hi"                           # send a message
 *   pi-bridge abort                                 # interrupt current run
 *   pi-bridge list                                  # show live instances from registry
 *   pi-bridge --socket <path> --timeout 5000 <cmd>  # explicit socket/timeout
 *   pi-bridge -h | --help
 *
 * Exit codes: 0 ok | 1 usage error | 2 no instance/socket | 3 timeout | 4 command failed
 */

import { connect } from "node:net";
import { existsSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { JsonlDecoder, encodeRecord, PROTOCOL_VERSION, type BridgeResponse } from "../src/protocol.js";

const REGISTRY = join(homedir(), ".cache", "pi-bridge", "registry.json");

interface Args {
  socket?: string;
  id?: string;
  timeout: number;
  since?: number;
  duration?: number;
  command?: string;
  positional: string[];
  help: boolean;
}

function usage(): string {
  return [
    "Usage: pi-bridge [options] <command> [args...]",
    "",
    "Commands:",
    "  ping              Check bridge liveness",
    "  get_state         Session/state snapshot",
    "  prompt <message>  Send a user message",
    "  inject <text>     Buffer a message block for the next prompt",
    "  abort             Interrupt the current run",
    "  subscribe         Stream event/settled frames to stdout (JSONL)",
    "  list              List live pi instances (no connection)",
    "",
    "Options:",
    "  --id <pid|session>  Target instance by pid or sessionId (prefix ok; default: sole live instance)",
    "  --socket <path>     Explicit socket path (overrides registry)",
    "  --timeout <ms>      Response timeout (default 10000)",
    "  --since <seq>       subscribe/replay: start point (default: live tail / 0 for replay)",
    "  --duration <ms>     subscribe: auto-disconnect after ms (default: run forever)",
    "  -h, --help          Show this help",
    "",
    "Exit codes: 0 ok | 1 usage | 2 no instance/socket | 3 timeout | 4 command failed",
  ].join("\n");
}

function parseArgs(argv: string[]): Args {
  const args: Args = { timeout: 10000, positional: [], help: false };
  args.timeout = 10000;
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "-h" || a === "--help") args.help = true;
    else if (a === "--socket") args.socket = argv[++i];
    else if (a === "--id") args.id = argv[++i];
    else if (a === "--timeout") args.timeout = Number(argv[++i]) || 10000;
    else if (a === "--since") args.since = Number(argv[++i]);
    else if (a === "--duration") args.duration = Number(argv[++i]);
    else if (!args.command && !a.startsWith("-")) args.command = a;
    else args.positional.push(a);
  }
  return args;
}

interface Entry {
  pid: number;
  socketPath: string;
  sessionId: string | null;
  sessionFile: string | null;
  cwd: string;
}

function readRegistry(): Entry[] {
  try {
    const raw: Entry[] = JSON.parse(readFileSync(REGISTRY, "utf-8"));
    // Liveness: pid must exist (kill(pid,0) works on self for permission check)
    return raw.filter((e) => {
      try {
        process.kill(e.pid, 0);
        return existsSync(e.socketPath);
      } catch {
        return false;
      }
    });
  } catch {
    return [];
  }
}

function resolveSocket(args: Args): string {
  if (args.socket) return args.socket;
  const live = readRegistry();
  if (live.length === 0) fail(2, "no live pi-bridge instance (registry empty or stale)");
  const target = args.id
    ? live.find((e) => String(e.pid) === args.id || (e.sessionId?.startsWith(args.id!) ?? false))
    : live.length === 1
      ? live[0]
      : null;
  if (!target) {
    fail(2, `ambiguous target (${live.length} live instances); use --id <pid>:\n` +
      live.map((e) => `  pid=${e.pid} session=${e.sessionId ?? "?"} cwd=${e.cwd}`).join("\n"));
  }
  return target.socketPath;
}

function fail(code: number, msg: string): never {
  console.error(`pi-bridge: ${msg}`);
  process.exit(code);
}

function request(socketPath: string, type: string, extra: Record<string, unknown>, timeoutMs: number): Promise<BridgeResponse> {
  const id = randomUUID();
  const decoder = new JsonlDecoder();
  return new Promise((resolve, reject) => {
    const conn = connect(socketPath);
    const timer = setTimeout(() => {
      conn.destroy();
      reject(Object.assign(new Error(`timeout after ${timeoutMs}ms`), { code: 3 }));
    }, timeoutMs);

    conn.once("connect", () => conn.write(encodeRecord({ v: PROTOCOL_VERSION, id, type, ...extra })));
    conn.on("data", (chunk: Buffer) => {
      for (const rec of decoder.push(chunk)) {
        const res = rec as BridgeResponse;
        if (res && res.type === "response" && res.id === id) {
          clearTimeout(timer);
          conn.destroy();
          resolve(res);
        }
        // parse_error / other ids: ignore and keep waiting
      }
    });
    conn.once("error", (e) => {
      clearTimeout(timer);
      reject(Object.assign(new Error(`connection failed: ${e.message}`), { code: 2 }));
    });
  });
}

const args = parseArgs(process.argv.slice(2));
if (args.help || (!args.command && !args.socket)) {
  console.log(usage());
  process.exit(0);
}

if (args.command === "list") {
  const live = readRegistry();
  if (live.length === 0) console.log("no live instances");
  for (const e of live) {
    console.log(`pid=${e.pid} session=${e.sessionId ?? "?"} file=${e.sessionFile ?? "-"} cwd=${e.cwd} socket=${e.socketPath}`);
  }
  process.exit(0);
}

if (args.command === "subscribe") {
  const socketPath = resolveSocket(args);
  subscribeForever(socketPath, args).then(
    () => process.exit(0),
    (e) => fail(e.code ?? 2, e.message),
  );
} else {
if (!args.command) fail(1, "missing command\n" + usage());

const socketPath = resolveSocket(args);
const extra =
  args.command === "prompt"
    ? { message: args.positional.join(" ") }
    : args.command === "inject"
      ? { messages: [{ role: "user", text: args.positional.join(" ") }] }
      : {};

if (args.command === "prompt" && args.positional.length === 0) fail(1, "prompt requires a message argument");
if (args.command === "inject" && args.positional.length === 0) fail(1, "inject requires a text argument");

request(socketPath, args.command, extra, args.timeout).then(
  (res) => {
    if (!res.success) fail(4, res.error ?? "command failed");
    console.log(JSON.stringify(res.data ?? {}, null, 2));
  },
  (e) => fail(e.code ?? 2, e.message),
);
}

/** Long-lived event stream: subscribe, print every server frame as JSONL, until duration or signal. */
async function subscribeForever(socketPath: string, args: Args): Promise<void> {
  const decoder = new JsonlDecoder();
  const conn = connect(socketPath);
  return new Promise<void>((resolve, reject) => {
    const failExit = (code: number, msg: string) => reject(Object.assign(new Error(msg), { code }));
    const timer =
      args.duration && args.duration > 0
        ? setTimeout(() => {
            conn.destroy();
            resolve();
          }, args.duration)
        : null;
    if (timer) timer.unref();
    let acked = false;
    conn.once("connect", () => {
      conn.write(encodeRecord({ v: PROTOCOL_VERSION, id: randomUUID(), type: "subscribe", since: args.since }));
    });
    conn.on("data", (chunk: Buffer) => {
      for (const rec of decoder.push(chunk)) {
        const res = rec as BridgeResponse;
        if (res && res.type === "response") {
          if (!res.success) {
            clearTimeout(timer!);
            conn.destroy();
            failExit(4, res.error ?? "subscribe failed");
            return;
          }
          acked = true;
          continue;
        }
        // hello/event/settled frames -> stdout
        console.log(JSON.stringify(rec));
      }
    });
    conn.once("error", (e) => {
      clearTimeout(timer!);
      if (!acked) failExit(2, `connection failed: ${e.message}`);
      else resolve();
    });
    conn.on("close", () => {
      clearTimeout(timer!);
      resolve();
    });
  });
}
