/**
 * pi-bridge in-process client (the mediator side of the four-node model).
 *
 * Same-process callers (pi-subagents, scripts embedded in the host, tests) use
 * this instead of hand-rolling socket clients. It owns every transport detail:
 * socket connect, JSONL framing, request/response matching, hello capture,
 * subscription fan-in, settled-frame correlation, liveness probing.
 * Callers only express intent: "prompt this session and wait for it to settle",
 * "subscribe me to that session's events".
 *
 * Endpoint nodes keep ALL session policy (when to prompt, what, reuse/revive);
 * this client executes. It never reads or writes session content beyond what a
 * command needs.
 */
import { connect, type Socket } from "node:net";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { homedir } from "node:os";
import { JsonlDecoder, encodeRecord, PROTOCOL_VERSION, type BridgeFrame } from "./protocol.js";

const DEFAULT_REGISTRY_PATH = join(homedir(), ".cache", "pi-bridge", "registry.json");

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
export function readBridgeRegistry(registryPath = DEFAULT_REGISTRY_PATH): BridgeRegistryEntry[] {
	try {
		const parsed = JSON.parse(readFileSync(registryPath, "utf-8")) as unknown;
		return Array.isArray(parsed) ? (parsed as BridgeRegistryEntry[]) : [];
	} catch {
		return [];
	}
}

/** Cheap process-liveness probe; a killed pi leaves stale registry rows behind. */
function pidAlive(pid: number): boolean {
	try {
		process.kill(pid, 0);
		return true;
	} catch {
		return false;
	}
}

/** One live socket connection to a remote pi-bridge. Reconnects are the caller's job. */
export class RemoteBridge {
	readonly entry: BridgeRegistryEntry;
	readonly #waiters = new Map<string, { resolve(value: Record<string, unknown>): void; reject(error: Error): void }>();
	readonly #listeners = new Set<(frame: BridgeFrame) => void>();
	readonly #socket: Socket;
	#failed: Error | null = null;
	#nextId = 0;

	constructor(entry: BridgeRegistryEntry, connectTimeoutMs = 5_000) {
		this.entry = entry;
		const socket = connect(entry.socketPath);
		this.#socket = socket;
		const decoder = new JsonlDecoder();
		socket.on("data", (chunk: Buffer) => {
			for (const frame of decoder.push(chunk)) this.#frame(frame as BridgeFrame);
		});
		socket.on("error", () => this.#fail(new Error("pi-bridge connection failed.")));
		socket.on("close", () => this.#fail(new Error("pi-bridge connection was lost; task state is unknown.")));
	}

	#frame(frame: BridgeFrame): void {
		if (!frame || typeof frame !== "object") return;
		const id = typeof frame.id === "string" ? frame.id : undefined;
		if (frame.type === "response" && id) {
			const waiter = this.#waiters.get(id);
			if (waiter) {
				this.#waiters.delete(id);
				const response = frame as unknown as { success?: boolean; data?: unknown; error?: string };
				if (response.success === true) waiter.resolve((response.data ?? {}) as Record<string, unknown>);
				else waiter.reject(new Error(String(response.error ?? "pi-bridge command failed")));
				}
			return;
		}
		if (frame.type === "parse_error") return;
		for (const listener of this.#listeners) {
			try {
				listener(frame);
			} catch {
				/* a listener must not break the channel */
				}
		}
	}

	#fail(error: Error): void {
		if (this.#failed) return;
		this.#failed = error;
		for (const waiter of this.#waiters.values()) waiter.reject(error);
		this.#waiters.clear();
	}

	get failed(): Error | null {
		return this.#failed;
	}

	/** One command round-trip. timeoutMs <= 0 means no timeout. */
	request(type: string, payload: Record<string, unknown> = {}, timeoutMs = 10_000, explicitId?: string): Promise<Record<string, unknown>> {
		if (this.#failed) return Promise.reject(this.#failed);
		const id = explicitId ?? `c${++this.#nextId}`;
		let timer: NodeJS.Timeout | undefined;
		const promise = new Promise<Record<string, unknown>>((resolve, reject) => {
			this.#waiters.set(id, { resolve, reject });
				if (timeoutMs > 0) {
					timer = setTimeout(() => {
					if (this.#waiters.delete(id)) reject(new Error(`pi-bridge did not answer '${type}' within ${timeoutMs}ms.`));
					}, timeoutMs);
					timer.unref?.();
				}
			this.#socket.write(encodeRecord({ v: PROTOCOL_VERSION, id, type, ...payload }));
		});
		return promise.finally(() => {
			if (timer) clearTimeout(timer);
			this.#waiters.delete(id);
		});
	}

	/** Live frame delivery (hello/event/settled); starts a server-side subscription. */
	async subscribe(listener: (frame: BridgeFrame) => void, since?: number): Promise<() => void> {
		this.#listeners.add(listener);
		try {
			await this.request("subscribe", since === undefined ? {} : { since });
		} catch (error) {
			this.#listeners.delete(listener);
			throw error;
		}
		return () => {
			this.#listeners.delete(listener);
		};
	}

	/** Tap frames without starting a server-side subscription (local correlation only). */
	addListener(listener: (frame: BridgeFrame) => void): () => void {
		this.#listeners.add(listener);
		return () => this.#listeners.delete(listener);
	}

	async unsubscribe(): Promise<void> {
		try {
			await this.request("unsubscribe", {}, 5_000);
		} catch {
			/* remote may already be gone */
		}
	}

	close(): void {
		this.#socket.destroy();
	}
}

/**
 * Session-level handle over one remote bridge: generic commands plus the
 * settled-frame correlation a prompter needs. The request id doubles as the
 * run id: the server stamps `settled` (and forwarded events) with it.
 */
export class BridgeSessionHandle {
	readonly #settledWaiters = new Map<string, { resolve(frame: BridgeFrame): void; reject(error: Error): void }>();
	readonly #off: () => void;

	constructor(readonly remote: RemoteBridge) {
		this.#off = remote.addListener((frame) => {
			if (frame.type !== "settled") return;
			const requestId = typeof frame.requestId === "string" ? frame.requestId : undefined;
			if (!requestId) return;
			const waiter = this.#settledWaiters.get(requestId);
			if (waiter) {
				this.#settledWaiters.delete(requestId);
				waiter.resolve(frame);
				}
		});
	}

	request(type: string, payload?: Record<string, unknown>, timeoutMs?: number): Promise<Record<string, unknown>> {
		return this.remote.request(type, payload, timeoutMs);
	}

	/** Wait for the settled frame stamped with this request id. timeoutMs <= 0 = unbounded. */
	awaitSettled(requestId: string, timeoutMs = 0): Promise<BridgeFrame> {
		let timer: NodeJS.Timeout | undefined;
			const promise = new Promise<BridgeFrame>((resolve, reject) => {
				this.#settledWaiters.set(requestId, { resolve, reject });
				if (timeoutMs > 0) {
					timer = setTimeout(() => {
						if (this.#settledWaiters.delete(requestId)) reject(new Error(`pi-bridge run ${requestId} did not settle within ${timeoutMs}ms.`));
					}, timeoutMs);
					timer.unref?.();
				}
		});
		return promise.finally(() => {
			if (timer) clearTimeout(timer);
			this.#settledWaiters.delete(requestId);
		});
	}

	/** Prompt the remote session; resolves only when that run settles. */
	async prompt(message: string, timeoutMs = 0, explicitRequestId?: string): Promise<{ requestId: string; settled: BridgeFrame | undefined }> {
		const requestId = explicitRequestId ?? `p${Date.now().toString(36)}${Math.random().toString(36).slice(2, 8)}`;
		const settled = this.awaitSettled(requestId, timeoutMs);
		try {
			await this.remote.request("prompt", { message }, 10_000, requestId);
		} catch (error) {
			this.#settledWaiters.delete(requestId);
			throw error;
		}
		return { requestId, settled: await settled };
	}

	async inject(messages: ReadonlyArray<{ role: "user" | "assistant"; text: string }>): Promise<Record<string, unknown>> {
		return this.remote.request("inject", { messages: [...messages] });
	}

	async abort(): Promise<void> {
		await this.remote.request("abort", {});
	}

	close(): void {
		this.#off();
		this.remote.close();
	}
}

/**
 * Facade for same-process callers: resolve a registry target and open handles.
 * One RemoteBridge per socket path; handles are cheap views over it.
 */
export class BridgeClient {
	readonly #remotes = new Map<string, RemoteBridge>();

	constructor(readonly registryPath: string = DEFAULT_REGISTRY_PATH) {}

	/** Resolve a target reference to a live registry entry (stale pids are skipped). */
	resolveEntry(ref: BridgeTargetRef): BridgeRegistryEntry | undefined {
		if (ref.socketPath) {
			return readBridgeRegistry(this.registryPath).find((entry) => entry.socketPath === ref.socketPath) ?? { pid: -1, socketPath: ref.socketPath, protocol: PROTOCOL_VERSION, sessionId: null, sessionFile: null, cwd: "", startedAt: "" };
		}
		const candidates = readBridgeRegistry(this.registryPath).filter((entry) => {
			if (ref.pid !== undefined) return entry.pid === ref.pid;
			if (ref.sessionId !== undefined) return entry.sessionId === ref.sessionId;
			if (ref.sessionFile !== undefined) return entry.sessionFile === ref.sessionFile;
			return false;
		});
		// Live rows first: a killed pi can leave stale rows behind.
		return candidates.find((entry) => pidAlive(entry.pid)) ?? candidates[0];
	}

	/** Open (or reuse) the connection to a resolved entry. */
	session(ref: BridgeTargetRef): { handle: BridgeSessionHandle; entry: BridgeRegistryEntry } {
		const entry = this.resolveEntry(ref);
		if (!entry) throw new Error(`pi-bridge: no registry entry matches ${JSON.stringify({ ...(ref.socketPath ? { socketPath: ref.socketPath } : {}), ...(ref.sessionId ? { sessionId: ref.sessionId } : {}), ...(ref.sessionFile ? { sessionFile: ref.sessionFile } : {}), ...(ref.pid !== undefined ? { pid: ref.pid } : {}) })}`);
		let remote = this.#remotes.get(entry.socketPath);
		if (!remote || remote.failed) {
			if (remote) remote.close();
			remote = new RemoteBridge(entry);
			this.#remotes.set(entry.socketPath, remote);
		}
		return { handle: new BridgeSessionHandle(remote), entry };
	}

	closeAll(): void {
		for (const remote of this.#remotes.values()) remote.close();
		this.#remotes.clear();
	}
}
