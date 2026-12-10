# opencode-xingchi-recovery

An [OpenCode](https://opencode.ai) v2 plugin that handles **XingchiAPI** (`xingchiapi`) provider limits cleanly during long unattended or multi-agent runs:

1. **Turn-99 auto-compaction (`TURN_LIMIT = 99`)** — XingchiAPI enforces a hard 100-model-turn cap per conversation window. The plugin triggers OpenCode's native compaction on the **99th model turn** (after 98 completed turns), reserving room for the summary request so sessions compact and resume automatically instead of failing at 100.
2. **Model-turn counting (not raw input items)** — Counts actual model turns across `body.input`, OpenCode's `session.hook("context")` message window, and completed `http.response` calls. Tool-heavy steps with many `function_call` / `function_call_output` items no longer cause premature compaction every few turns.
3. **10-concurrency limit protection (`CONCURRENCY_LIMIT = 10`)** — Combines an in-process FIFO semaphore with a cross-process lock-slot pool (`slot-0.lock` .. `slot-9.lock`, with dead-PID and stale-lease reclamation) so subagents, auxiliary `title`/`compaction` requests, and separate local OpenCode processes queue instead of hitting `Concurrency limit exceeded for user`. Holds each slot until the SSE stream finishes or cancels, and adds jittered retry backoff in `session.hook("retry")` if an upstream concurrency limit still occurs.
4. **Encrypted history & stream recovery** — Maps upstream `invalid_encrypted_content`, `model turns`, and `会话模型已回复` errors on multi-turn `primary` requests to `context_length_exceeded` so OpenCode compacts and continues, detects truncated SSE streams, and stops retrying immediately on terminal auth/quota errors.
5. **Strictly scoped to `xingchiapi`** — All hooks (`provider.transform`, `context`, `http.request`, `http.response`, `retry`, and `aisdk.hook("sdk")`) filter by `providerID === "xingchiapi"`. Other providers configured in OpenCode (such as `agentrouter`, `omniai`, or `turborouter`) are never throttled or force-compacted.

---

## How Turn-99 Compaction Works

- **Turns 1–98** run normally on `xingchiapi`, regardless of how many tool calls each step issues.
- **On the 99th primary turn** (`effectiveTurns >= 98`), `http.request` short-circuits with `400 context_length_exceeded` before calling upstream.
- **Compaction requests (`kind: "compaction"`), `title`, and `generate`** are never blocked by the turn guard.
- **Reset only after verified compaction**: the session turn tracker resets only when `session.hook("context")` observes the uncompacted assistant window shrink after a completed compaction. If compaction fails transiently, the guard stays active so turn 100 cannot slip through.

---

## Installation

1. Clone this repository into your OpenCode config directory (or anywhere on disk) and install its dependency:

```bash
git clone https://github.com/pranav256/opencode-xingchi-recovery.git ~/.config/opencode/xingchi-recovery
cd ~/.config/opencode/xingchi-recovery
npm install
```

2. Store your XingchiAPI key in a local secret file (never commit it):

```bash
mkdir -p ~/.config/opencode/secrets
# Put your key inside ~/.config/opencode/secrets/xingchiapi.key
```

3. Register the provider and plugin in `~/.config/opencode/opencode.json` (see [`opencode.example.json`](./opencode.example.json)):

```json
{
  "model": "xingchiapi/gpt-6.1-sol",
  "providers": {
    "xingchiapi": {
      "name": "Xingchi API",
      "package": "@opencode/ai/providers/openai-compatible/responses",
      "settings": {
        "baseURL": "https://api.xingchiapi.com/v1",
        "apiKey": "{file:secrets/xingchiapi.key}"
      },
      "models": {
        "gpt-6.1-sol": {
          "modelID": "gpt-6.1-sol",
          "name": "GPT-6.1 Sol",
          "limit": { "context": 1000000, "output": 8192 }
        }
      }
    }
  },
  "plugins": [
    "file:///C:/Users/YOU/.config/opencode/xingchi-recovery"
  ]
}
```

> On macOS/Linux, use `"file:///home/YOU/.config/opencode/xingchi-recovery"` (or `~/.config/opencode/xingchi-recovery`).

4. Reload OpenCode if the background service is already running:

```bash
opencode reload
opencode debug config
```

---

## Cross-Process Concurrency Slot Directory

By default, local lock slots are stored under:
- `$XDG_STATE_HOME/opencode/xingchi-concurrency` (if `XDG_STATE_HOME` is set), or
- `<os.tmpdir()>/opencode-xingchi-concurrency`

Each slot file records `{ pid, token, acquiredAt }`. Dead processes (`ESRCH`), stale 0-byte files, and expired leases are automatically reclaimed.

---

## Running Tests

```bash
npm test
```

The unit suite (`test/recovery.test.mjs`) verifies:
- `countInputTurns()` grouping across reasoning, assistant messages, `function_call`, and `function_call_output` items
- Tool-heavy turns below 99 passing without early compaction
- Turn-99 triggering, `compaction`/`title`/`generate` bypass, and reset behavior on failed vs completed compaction
- Strict `xingchiapi` scoping across every hook
- 10-concurrency in-process FIFO queueing, stream `cancel()`/`done` release, abort cleanup, and cross-process dead-PID lock reclamation
- Encrypted-history HTTP/SSE mapping, terminal error short-circuiting, and concurrency retry backoff

## License

[MIT](./LICENSE)
