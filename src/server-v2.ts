/**
 * pi-bridge v2 server mode: a single parent (pi-subagents) drives this Pi over
 * one Unix socket with strict JSONL frames (protocol v2).
 *
 * Activated by env at launch: PI_BRIDGE_SOCKET + PI_BRIDGE_SESSION_ID
 * (set by the parent's pibridge-host transport chain). Without them the
 * extension stays in v1 registry mode (server.ts) — the two never mix.
 *
 * Frames (all carry v:2 and sessionId):
 *   child -> parent: ready, accepted, done, event (seq), settled (seq), report (seq)
 *   parent -> child: launch, prompt, steer, follow-up, abort, dispose, inject, query, replay
 *
 * Injected message blocks (transport-neutral `inject`) are buffered and merged
 * into the next prompt under a `⧈` header — the child never learns why the
 * parent aligns context; pi-subagents owns that concept entirely.
 */

import { createServer, type Server, type Socket } from "node:net";
import { appendFileSync, mkdirSync, unlinkSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { Type } from "typebox";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { encodeRecord } from "./protocol.js";

export const PIBRIDGE_PROTOCOL = 2;
export const PIBRIDGE_MAX_FRAME_BYTES = 1024 * 1024;
export const PIBRIDGE_SOCKET_ENV = "PI_BRIDGE_SOCKET";
export const PIBRIDGE_SESSION_ID_ENV = "PI_BRIDGE_SESSION_ID";
const REPLAY_BUFFER_FRAMES = 512;
const SAFE_ID = /^[A-Za-z0-9_-]{8,128}$/u;

export interface PibridgeFrame {
  v: number;
  sessionId?: string;
  seq?: number;
  requestId?: string;
  type: string;
  [key: string]: unknown;
}

class FrameDecoder {
  private buffer = Buffer.alloc(0);
  push(chunk: Buffer): PibridgeFrame[] {
    this.buffer = this.buffer.length === 0 ? Buffer.from(chunk) : Buffer.concat([this.buffer, chunk]);
    const frames: PibridgeFrame[] = [];
    for (;;) {
      const idx = this.buffer.indexOf(0x0a);
      if ((idx === -1 ? this.buffer.byteLength : idx) >= PIBRIDGE_MAX_FRAME_BYTES) throw new Error(`pi-bridge frame exceeds ${PIBRIDGE_MAX_FRAME_BYTES} bytes.`);
      if (idx === -1) break;
      const line = this.buffer.subarray(0, idx).toString("utf-8");
      this.buffer = this.buffer.subarray(idx + 1);
      if (!line.trim()) continue;
      const value = JSON.parse(line) as PibridgeFrame;
      if (value.v !== PIBRIDGE_PROTOCOL || typeof value.type !== "string") throw new Error("pi-bridge protocol mismatch.");
      if (value.sessionId !== this.expectedSessionId) throw new Error("pi-bridge session identity mismatch.");
      frames.push(value);
    }
    return frames;
  }
  constructor(readonly expectedSessionId: string) {}
}

/** Diagnostics only ever go to the log, never stdout (would pollute the TUI). */
function log(msg: string): void {
  try {
    appendLog(msg);
  } catch {}
}

function appendLog(msg: string): void {
  const dir = join(homedir(), ".cache", "pi-bridge");
  mkdirSync(dir, { recursive: true });
  appendFileSync(join(dir, "v2.log"), `${new Date().toISOString()} pid=${process.pid} ${msg}\n`);
}

interface InjectedMessage { role: "user" | "assistant"; text: string }

export class PibridgeV2Server {
  private server: Server | null = null;
  private socketPath: string;
  private readonly sessionId: string;
  private client: Socket | null = null;
  private seq = 0;
  private journal: PibridgeFrame[] = [];
  private journalBytes = 0;
  /** Buffered inject blocks, merged into the next prompt under a header. */
  private pendingInjects: InjectedMessage[] = [];
  /** Parent aliases in connect order: super1, super2, ... */
  private parents: string[] = [];
  private disposed = false;
  private activeRequestId: string | undefined;
  private finalAssistant: unknown;
  private ctx: ExtensionContext | undefined;

  constructor(private readonly pi: ExtensionAPI) {
    this.socketPath = process.env[PIBRIDGE_SOCKET_ENV] ?? "";
    const sessionId = process.env[PIBRIDGE_SESSION_ID_ENV] ?? "";
    if (!this.socketPath.startsWith("/") || !SAFE_ID.test(sessionId)) throw new Error(`pi-bridge v2 env invalid: ${PIBRIDGE_SOCKET_ENV}/${PIBRIDGE_SESSION_ID_ENV}.`);
    this.sessionId = sessionId;
  }

  get active(): boolean {
    return this.server !== null;
  }

  start(ctx: ExtensionContext): void {
    if (this.server) return;
    this.ctx = ctx;
    try {
      unlinkSync(this.socketPath); // crash remnant; the parent owns the path
    } catch {}
    this.server = createServer((conn) => this.handleConnection(conn));
    this.server.once("error", (error) => log(`server error: ${error}`));
    this.server.listen(this.socketPath, () => log(`v2 listening on ${this.socketPath} session=${this.sessionId}`));
    process.on("uncaughtException", (error) => log(`uncaught: ${error.stack ?? error.message}`));
    process.on("unhandledRejection", (reason) => log(`unhandled rejection: ${String(reason)}`));
  }

  stop(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.server?.close();
    this.server = null;
    this.client?.destroy();
    try {
      unlinkSync(this.socketPath);
    } catch {}
    log("v2 stopped");
  }

  private send(frame: Record<string, unknown>): void {
    const record = { v: PIBRIDGE_PROTOCOL, sessionId: this.sessionId, seq: ++this.seq, ...frame } as PibridgeFrame;
    const size = Buffer.byteLength(JSON.stringify(record));
    if (size >= PIBRIDGE_MAX_FRAME_BYTES) throw new Error(`pi-bridge frame '${frame.type}' is ${size} bytes, over the ${PIBRIDGE_MAX_FRAME_BYTES}-byte limit.`);
    this.journal.push(record);
    this.journalBytes += size;
    while (this.journal.length > REPLAY_BUFFER_FRAMES || this.journalBytes > 8 * 1024 * 1024) {
      const removed = this.journal.shift();
      if (removed) this.journalBytes -= Buffer.byteLength(JSON.stringify(removed));
    }
    if (this.client && !this.client.destroyed) this.client.write(encodeRecord(record));
  }

  private handleConnection(conn: Socket): void {
    conn.on("error", (error) => log(`parent socket error: ${error}`));
    conn.on("close", (hadError) => {
      log(`parent socket closed (hadError=${hadError})`);
      if (this.client === conn) this.client = null;
    });
    const decoder = new FrameDecoder(this.sessionId);
    let total = 0;
    conn.on("data", (chunk: Buffer) => {
      total += chunk.byteLength;
      if (total > PIBRIDGE_MAX_FRAME_BYTES * 32) {
        conn.destroy(new Error("pi-bridge byte budget exceeded."));
        return;
      }
      try {
        const frames = decoder.push(chunk);
        if (frames.length && this.client !== conn) {
          // Readiness probes connect, read the ready frame, and hang up without
          // sending anything; only a connection that actually speaks becomes the
          // parent client. A probe's server-side socket is not `destroyed` yet,
          // so a `destroyed` check here would race and reject the real parent.
          if (this.client && !this.client.destroyed) {
            log("second parent rejected: a client already holds the channel");
            conn.destroy(new Error("pi-bridge channel already held by another parent."));
            return;
          }
          this.client = conn;
          const alias = this.noteParentConnection();
          log(`parent took the channel as ${alias}`);
        }
        for (const frame of frames) void this.dispatch(frame, conn);
      } catch (error) {
        this.ctx?.ui?.notify(`pi-bridge: ${(error as Error).message}`, "error");
        conn.destroy(error as Error);
      }
    });
    this.sendReady(conn);
  }

  private sendReady(conn: Socket): void {
    const ctx = this.ctx;
    // Written to this connection directly: probes are not registered as this.client.
    conn.write(encodeRecord({
      v: PIBRIDGE_PROTOCOL, sessionId: this.sessionId, seq: 0, type: "ready",
      pid: process.pid,
      cwd: this.ctx?.cwd ?? process.cwd(),
      nativeSessionId: ctx ? safe(() => ctx.sessionManager.getSessionId()) : undefined,
      sessionFile: ctx ? safe(() => ctx.sessionManager.getSessionFile()) : undefined,
      model: ctx?.model?.provider && ctx.model.id ? `${ctx.model.provider}/${ctx.model.id}` : undefined,
      isIdle: ctx ? safe(() => ctx.isIdle()) : undefined,
    }));
  }

  private async dispatch(frame: PibridgeFrame, conn: Socket): Promise<void> {
    const respond = (type: string, extra: Record<string, unknown> = {}) => conn.write(encodeRecord({ v: PIBRIDGE_PROTOCOL, sessionId: this.sessionId, type, requestId: frame.requestId, ...extra }));
    switch (frame.type) {
      case "done": {
        // Acknowledgement of a report frame this child sent.
        this.resolveReportWaiter(frame);
        return;
      }
      case "launch": {
        // Labels only (name/description for the pane title); the fork/resume semantics
        // already happened via CLI args. Accept and acknowledge.
        respond("accepted");
        respond("done", { ok: true, ackModel: this.ctx?.model?.id });
        return;
      }
      case "prompt": {
        log("prompt frame received");
        const text = typeof frame.text === "string" ? frame.text : "";
        const merged = this.mergeInjects(text);
        respond("accepted");
        this.activeRequestId = frame.requestId;
        this.finalAssistant = undefined;
        (this.pi as unknown as { sendUserMessage(text: string, options?: object): void }).sendUserMessage(merged, { expandPromptTemplates: true });
        return;
      }
      case "steer":
      case "follow-up": {
        respond("accepted");
        (this.pi as unknown as { sendUserMessage(text: string, options?: { deliverAs?: string }): void }).sendUserMessage(this.mergeInjects(String(frame.text ?? "")), { deliverAs: frame.type });
        respond("done", { ok: true });
        return;
      }
      case "abort": {
        respond("accepted");
        safe(() => this.ctx?.abort());
        respond("done", { ok: true });
        return;
      }
      case "inject": {
        // Transport-neutral message block; buffered and merged into the next prompt.
        const messages = Array.isArray(frame.messages) ? frame.messages : [];
        for (const message of messages) {
          if (message && typeof message === "object" && typeof (message as InjectedMessage).text === "string") {
            this.pendingInjects.push({ role: (message as InjectedMessage).role === "assistant" ? "assistant" : "user", text: (message as InjectedMessage).text });
          }
        }
        respond("accepted");
        respond("done", { ok: true, buffered: this.pendingInjects.length });
        return;
      }
      case "dispose": {
        respond("accepted");
        respond("done", { ok: true });
        this.stop();
        return;
      }
      case "query": {
        const ctx = this.ctx;
        respond("accepted");
        respond("done", {
          ok: true,
          isIdle: ctx ? safe(() => ctx.isIdle()) : undefined,
          hasPendingMessages: ctx ? safe(() => (ctx as unknown as { hasPendingMessages?(): boolean }).hasPendingMessages?.()) : undefined,
          sessionId: ctx ? safe(() => ctx.sessionManager.getSessionId()) : undefined,
          pendingInjects: this.pendingInjects.length,
        });
        return;
      }
      case "replay": {
        const since = typeof frame.since === "number" ? frame.since : 0;
        for (const record of this.journal) {
          if ((record.seq ?? 0) > since && !conn.destroyed) conn.write(encodeRecord(record));
        }
        return;
      }
      default:
        log(`unknown frame type: ${frame.type}`);
    }
  }

  /** Merge buffered injects into the outgoing text under a header; clears the buffer. */
  private mergeInjects(text: string): string {
    if (!this.pendingInjects.length) return text;
    const blocks = this.pendingInjects.map((message) => `[${message.role === "assistant" ? "parent said" : "parent context"}]\n${message.text}`);
    this.pendingInjects = [];
    return `${blocks.join("\n\n")}${text ? `\n\n${text}` : ""}`;
  }

  /** Wire child -> parent event forwarding. Called once from the extension registration. */
  attachEventForwarding(): void {
    const on = this.pi.on as unknown as (name: string, handler: (event: Record<string, unknown>, ctx: ExtensionContext) => unknown) => void;
    on("message_end", (event) => {
      const message = event.message as Record<string, unknown> | undefined;
      if (message?.role === "assistant") this.finalAssistant = message;
      this.send({ type: "event", requestId: this.activeRequestId, event: { ...event, message } });
    });
    on("tool_execution_start", (event) => this.send({ type: "event", requestId: this.activeRequestId, event: { type: "tool_execution_start", toolCallId: event.toolCallId, toolName: event.toolName, args: event.args } }));
    on("tool_execution_end", (event) => this.send({ type: "event", requestId: this.activeRequestId, event: { type: "tool_execution_end", toolCallId: event.toolCallId, toolName: event.toolName, isError: event.isError } }));
    on("agent_settled", (_event, ctx) => {
      const requestId = this.activeRequestId;
      this.send({ type: "settled", requestId, idle: safe(() => ctx.isIdle()) === true, pending: safe(() => (ctx as unknown as { hasPendingMessages?(): boolean }).hasPendingMessages?.()) === true, ...(this.finalAssistant ? { finalAssistant: this.finalAssistant } : {}) });
      if (safe(() => ctx.isIdle()) === true) this.activeRequestId = undefined;
    });
  }

  /** Register the child -> parent communication tool (name-based addressing, "super1"). */
  registerReportTool(): void {
    this.pi.registerTool({
      name: "report_to_parent",
      label: "Report to parent",
      description: "Send a report or answer to the supervising agent session. Use this instead of waiting to be asked.",
      parameters: Type.Object(
        {
          text: Type.String({ description: "The report content.", maxLength: 65_536 }),
          target: Type.Optional(Type.String({ description: `Parent alias; defaults to the first parent. Known: ${this.parents.join(", ") || "super1"}.` })),
        },
        { additionalProperties: false },
      ),
      execute: async (_toolCallId: string, input: { text: string; target?: string }) => {
        const target = input.target ?? this.parents[0] ?? "super1";
        if (!this.client || this.client.destroyed) throw new Error("No parent session is connected over pi-bridge.");
        const requestId = `report_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;
        const done = new Promise<void>((resolve, reject) => {
          const waiter = { resolve, reject };
          this.reportWaiters.set(requestId, waiter);
          setTimeout(() => {
            if (this.reportWaiters.delete(requestId)) reject(new Error("Parent did not acknowledge the report within 10s."));
          }, 10_000).unref?.();
        });
        this.send({ type: "report", requestId, target, text: input.text.slice(0, 65_536) });
        await done;
        return { content: [{ type: "text", text: "Report delivered to the parent session." }], details: { target } };
      },
    });
  }

  private reportWaiters = new Map<string, { resolve(): void; reject(error: Error): void }>();

  /** Called from dispatch when a parent's done frame arrives. */
  resolveReportWaiter(frame: PibridgeFrame): void {
    const waiter = typeof frame.requestId === "string" ? this.reportWaiters.get(frame.requestId) : undefined;
    if (waiter && frame.ok !== false) {
      this.reportWaiters.delete(String(frame.requestId));
      waiter.resolve();
    }
  }

  /** Record a parent alias on connection (super1, super2, ...). */
  noteParentConnection(): string {
    const alias = `super${this.parents.length + 1}`;
    this.parents.push(alias);
    return alias;
  }
}

function safe<T>(fn: () => T): T | undefined {
  try {
    return fn();
  } catch {
    return undefined;
  }
}

/** Re-exported for tests. */
export { FrameDecoder };
