/**
 * pi-bridge extension entry. Loaded by pi via jiti; keeps the factory
 * minimal — all logic lives in BridgeServer, and background resources
 * only start on session_start (never in the factory).
 */
import { registerBridge } from "../src/server.js";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

export default function (pi: ExtensionAPI) {
  registerBridge(pi);
}
