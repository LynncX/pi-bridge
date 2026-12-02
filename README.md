# pi-bridge

Control a **running** pi instance (TUI or RPC) from external scripts, via a
Unix-socket JSONL protocol. The bridge is a pi extension that lives inside the
pi process; `pi-bridge` is its CLI client.

## Install

```bash
pi install /path/to/pi-bridge        # load the extension into pi
pnpm install && pnpm link --global   # or alias cli/pi-bridge.ts via tsx
```

## Usage

```bash
pi-bridge list                 # live instances (from registry, no connection)
pi-bridge ping                 # probe liveness
pi-bridge get_state            # session snapshot
pi-bridge prompt "hi"          # send a user message
pi-bridge abort                # interrupt the current run
pi-bridge --id <pid> get_state # target a specific instance
pi-bridge --socket <path> ...  # explicit socket
```

Exit codes: `0` ok | `1` usage | `2` no instance/socket | `3` timeout | `4` command failed.

## Architecture

- **Protocol**: strict JSONL (LF framing only — binary-safe decoder, no
  Unicode-separator splitting), versioned (`v: 1`), one response per request,
  always — errors surface as `{success:false}` instead of hanging.
- **Lifecycle**: socket server starts only on `session_start` (never in the
  extension factory); `session_shutdown` cleanup is idempotent; stale sockets
  are probed and unlinked; registry (`~/.cache/pi-bridge/registry.json`) is
  atomically rewritten and auto-cleaned on shutdown.
- **Concurrency**: commands are processed serially (mutex queue) — pi host
  APIs are not concurrency-safe; `prompt` returns immediately with a
  disposition (like pi RPC), releasing the queue.
- **Observability**: server logs to `~/.cache/pi-bridge/logs/<pid>.log`,
  never stdout; client failures produce typed exit codes.

## Roadmap

Phase 1 (this): stability substrate + `ping / get_state / prompt / abort`.
Later: session-tree ops (`get_tree`/`fork`/`navigateTree`), context injection
(`pi.appendEntry`), event streaming (subscription model), multi-command
batching.
