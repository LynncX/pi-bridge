/**
 * pi-bridge extension entry. Loaded by pi via jiti; keeps the factory
 * minimal — all logic lives in BridgeServer, and background resources
 * only start on session_start (never in the factory).
 *
 * Single unified mode: a registry-based Unix socket with multi-client
 * JSONL protocol (see src/protocol.ts). pi-bridge is infrastructure and
 * knows nothing about parent/child or orchestration semantics — upper
 * layers (pi-subagents, pi-send, scripts) connect as protocol clients.
 */
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { registerBridge } from "../src/server.js";

export default function (pi: ExtensionAPI) {
  registerBridge(pi);
}
