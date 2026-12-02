/**
 * pi-bridge server side (runs INSIDE the pi instance as an extension).
 *
 * Stability design (phase 1):
 * - Socket server starts ONLY on session_start, never in the extension factory
 *   (factories may run in invocations that never open a session).
 * - session_shutdown handler is idempotent (safe to call multiple times).
 * - Stale socket handling: if the socket file exists but nothing answers,
 *   it is a crash remnant -> unlink and rebind. If something answers, skip.
 * - Commands are processed SERIALLY (one mutex queue): pi host APIs are not
 *   concurrency-safe; serialization eliminates interleaving hazards.
 * - Every command handler is wrapped in try/catch; errors become
 *   {success:false} responses. Nothing ever throws into the pi host.
 * - All diagnostics go to a log file, never stdout (would pollute the TUI).
 */

import { connect, createServer, type Server, type Socket } from "node:net";
import { mkdirSync, readFileSync, renameSync, unlinkSync, writeFileSync, existsSync } from "node:fs";
import { dirname, join } from "node:path";
import { homedir } from "node:os";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { PROTOCOL_VERSION, JsonlDecoder, encodeRecord, type BridgeRequest, type BridgeResponse } from "./protocol.js";

const BRIDGE_DIR = join(homedir(), ".cache", "pi-bridge");
const REGISTRY_PATH = join(BRIDGE_DIR, "registry.json");

interface RegistryEntry {
  pid: number;
  socketPath: string;
  sessionId: string | null;
  sessionFile: string | null;
  cwd: string;
  startedAt: string;
}

/** Atomic rewrite of the whole registry (single-file, no append-only drift). */
function updateRegistry(fn: (entries: RegistryEntry[]) => RegistryEntry[]): void {
  mkdirSync(BRIDGE_DIR, { recursive: true });
  let entries: RegistryEntry[] = [];
  try {
    entries = JSON.parse(readFileSync(REGISTRY_PATH, "utf-8"));
  } catch {
    /* missing or corrupt -> start fresh */
  }
  entries = fn(entries);
  const tmp = REGISTRY_PATH + ".tmp." + process.pid;
  writeFileSync(tmp, JSON.stringify(entries, null, 2));
  renameSync(tmp, REGISTRY_PATH); // atomic replace
}

function writeLog(pid: number, msg: string): void {
  try {
    const logDir = join(BRIDGE_DIR, "logs");
    mkdirSync(logDir, { recursive: true });
    writeFileSync(join(logDir, `${pid}.log`), `[${new Date().toISOString()}] ${msg}\n`, { flag: "a" });
  } catch {
    /* logging must never break the host */
  }
}

export class BridgeServer {
  private server: Server | null = null;
  private socketPath: string | null = null;
  private busy = false;
  private pending: Array<() => void> = [];

  constructor(private pi: ExtensionAPI) {}

  /** Idempotent start. Safe to call from every session_start. */
  async start(ctx: ExtensionContext): Promise<void> {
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
      } catch {
        /* ignore */
      }
    }

    await new Promise<void>((resolve, reject) => {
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
    if (!this.server) return;

    this.registerInstance(ctx);
    writeLog(process.pid, `bridge listening on ${socketPath}`);
  }

  /** Idempotent shutdown, called from session_shutdown. */
  stop(): void {
    if (this.server) {
      try {
        this.server.close();
      } catch {
        /* ignore */
      }
      this.server = null;
    }
    if (this.socketPath) {
      try {
        unlinkSync(this.socketPath);
      } catch {
        /* already gone */
      }
      this.socketPath = null;
    }
    const pid = process.pid;
    updateRegistry((entries) => entries.filter((e) => e.pid !== pid));
    writeLog(pid, "bridge stopped");
  }

  private registerInstance(ctx: ExtensionContext): void {
    const entry: RegistryEntry = {
      pid: process.pid,
      socketPath: join(BRIDGE_DIR, `${process.pid}.sock`),
      sessionId: safe(() => ctx.sessionManager.getSessionId()) ?? null,
      sessionFile: safe(() => ctx.sessionManager.getSessionFile()) ?? null,
      cwd: safe(() => ctx.cwd) ?? process.cwd(),
      startedAt: new Date().toISOString(),
    };
    updateRegistry((entries) => [...entries.filter((e) => e.pid !== entry.pid), entry]);
  }

  /** Try connecting to an existing socket; true if something answers. */
  private probe(socketPath: string, timeoutMs = 500): Promise<boolean> {
    return new Promise((resolve) => {
      const conn = connect(socketPath);
      const done = (v: boolean) => {
        conn.destroy();
        resolve(v);
      };
      conn.once("connect", () => done(true));
      conn.once("error", () => done(false));
      setTimeout(() => done(false), timeoutMs);
    });
  }

  private handleConnection(conn: Socket, getCtx: () => ExtensionContext): void {
    const decoder = new JsonlDecoder();
    conn.on("data", (chunk: Buffer) => {
      for (const record of decoder.push(chunk)) {
        void this.dispatch(record, conn, getCtx);
      }
    });
    conn.on("error", () => {
      /* client vanished; nothing to do */
    });
  }

  /** Serial execution: commands run one at a time in arrival order. */
  private enqueue(job: () => Promise<void>): void {
    const run = () => {
      job().finally(() => {
        const next = this.pending.shift();
        if (next) next();
        else this.busy = false;
      });
    };
    if (this.busy) this.pending.push(run);
    else {
      this.busy = true;
      run();
    }
  }

  private dispatch(record: unknown, conn: Socket, getCtx: () => ExtensionContext): void {
    const respond = (res: BridgeResponse) => {
      try {
        conn.write(encodeRecord(res));
      } catch {
        /* client gone */
      }
    };
    const req = record as BridgeRequest;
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
        const data = await this.execute(req, getCtx());
        respond({ v: PROTOCOL_VERSION, id: req.id, type: "response", success: true, data });
      } catch (e) {
        respond({ v: PROTOCOL_VERSION, id: req.id, type: "response", success: false, error: String(e) });
      }
    });
  }

  /** Phase-1 command set: minimal, verifiable end to end. */
  private async execute(req: BridgeRequest, ctx: ExtensionContext): Promise<unknown> {
    switch (req.type) {
      case "ping":
        return { pid: process.pid, pong: true, time: new Date().toISOString() };

      case "get_state":
        return {
          pid: process.pid,
          sessionId: safe(() => ctx.sessionManager.getSessionId()) ?? null,
          sessionFile: safe(() => ctx.sessionManager.getSessionFile()) ?? null,
          cwd: safe(() => ctx.cwd) ?? null,
          isIdle: safe(() => ctx.isIdle()) ?? null,
          model: safe(() => ctx.model?.id) ?? null,
        };

      case "prompt": {
        const message = typeof req.message === "string" ? req.message : null;
        if (message === null) throw new Error("'message' (string) is required");
        // sendUserMessage returns without waiting for the run to finish
        this.pi.sendUserMessage(message, { expandPromptTemplates: true });
        return { disposition: safe(() => (ctx.isIdle() ? "started" : "queued")) ?? "submitted" };
      }

      case "abort": {
        safe(() => ctx.abort());
        return { aborted: true };
      }

      default:
        throw new Error(`unknown command: ${req.type}`);
    }
  }
}

/** Catch-everything helper: never let a host API probe throw. */
function safe<T>(fn: () => T): T | undefined {
  try {
    return fn();
  } catch {
    return undefined;
  }
}

export function registerBridge(pi: ExtensionAPI): void {
  const server = new BridgeServer(pi);

  pi.on("session_start", async (_event, ctx) => {
    try {
      await server.start(ctx);
    } catch (e) {
      writeLog(process.pid, `session_start handler failed: ${e instanceof Error ? e.stack : e}`);
    }
  });

  pi.on("session_shutdown", async () => {
    server.stop();
  });

  // Note: no session_before_switch handler — switching sessions fires
  // session_start again, which refreshes registry metadata idempotently.
}
