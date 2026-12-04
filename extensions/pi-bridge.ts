/**
 * pi-bridge extension entry. Loaded by pi via jiti; keeps the factory
 * minimal — all logic lives in BridgeServer, and background resources
 * only start on session_start (never in the factory).
 *
 * v2 parent-link mode: when the parent (pi-subagents) launched this Pi with
 * PI_BRIDGE_SOCKET/PI_BRIDGE_SESSION_ID, a PibridgeV2Server takes over and the
 * v1 registry mode stays off. The two modes never mix in one process.
 */
import { existsSync, readFileSync } from "node:fs";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { registerBridge } from "../src/server.js";
import { PibridgeV2Server, PIBRIDGE_SOCKET_ENV, PIBRIDGE_SESSION_ID_ENV } from "../src/server-v2.js";

export default function (pi: ExtensionAPI) {
  const socketPath = process.env[PIBRIDGE_SOCKET_ENV];
  const sessionId = process.env[PIBRIDGE_SESSION_ID_ENV];
  if (socketPath && sessionId) {
    let server: PibridgeV2Server;
    try {
      server = new PibridgeV2Server(pi);
    } catch (error) {
      // v2 env broken: fall back to v1 so the session stays controllable.
      console.error(`pi-bridge v2 disabled: ${(error as Error).message}`);
      registerBridge(pi);
      return;
    }
    server.registerReportTool();
    server.attachEventForwarding();
    pi.on("session_start", async (_event, ctx) => {
      server.start(ctx);
    });
    pi.on("session_shutdown", async () => {
      server.stop();
    });
    void existsSync;
    void readFileSync;
    return;
  }
  registerBridge(pi);
}
