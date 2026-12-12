# TownCrier Session Summary (LLM)

A sandboxed WebAssembly (`wasip1/wasm`) plugin for [TownCrier](https://github.com/mrpoundsign/TownCrier) — plus an offline CLI explorer — that turns live stream chat, Whisper STT speech-to-text transcripts, and platform alerts into rolling summaries, whole-stream compressed memory, `!catchup` viewer TL;DRs, and post-stream recaps.

Requires TownCrier `0.5.0-beta2`+ with Plugin API `v1.6.0` (`llm.chat.v1`).

## Features

- **Low-Priority LLM Execution**: Sends inference requests via `llm.chat.v1` at `LLM_PRIORITY_LOW` so live TTS, STT, and chat translation always preempt background summarization.
- **Rolling Window Summaries & Batched `/compress` Memory**: Summarizes 5-minute chunks and periodically folds aged-out windows into a persistent `"Story So Far"` digest (`RunningSummary`), keeping context flat across multi-hour streams.
- **Startup Full-Session History Bootstrap**: Reads earlier Event Log history for the active session on startup (and on demand) so `!catchup` has full-stream arc awareness right away.
- **Restart State & Crash Backfill Persistence**: Flushes unsummarized events on graceful `Shutdown` and reconciles against TownCrier's SQLite Event Log across restarts or reloads.
- **Prompt-Injection Guardrails & Allowlisted `!catchup` Tones**: Separates trusted `streamer_mic` / `platform_alert` events from untrusted viewer chat with randomized XML boundary tags, strips URLs/mentions/IPs/commands from outputs, and constrains viewer `!catchup <tone>` choices (`default`, `dry-sarcasm`, `hype`, `wholesome`, `deadpan`, `sportscaster`, `noir`, `nature-doc`, `corporate-minutes`, `pirate`).

## Bot Tab Wiring

1. **5-Minute Timer** (`300s`, while live): **Plugin Action** → `Session Summary (LLM)` → `Summarize Recent Window` (`summarize_window`). Exposes `%window_headline%`, `%window_summary%`, `%window_vibe%`, `%window_clip_score%`, `%window_notable%`, and `%running_summary%`.
2. **`!catchup` Command**: **Plugin Action** → `Generate !catchup TL;DR` (`catchup`, param `tone = %rawInput%`) → **Send Chat Message** (and/or **Speak TTS**) with `%catchup%`.
3. **End-of-Stream Recap**: **Plugin Action** → `Generate Stream Recap & Chapters` (`generate_recap`) → outputs `%recap%`, `%chapters%`, `%highlights%`, and Markdown `%export_path%`.

## Building Locally (WSL / Linux)

```bash
chmod +x ./build.sh
./build.sh all
```

Outputs `build/bin/towncrier-session-summary.wasm`.

## Standalone CLI

```bash
go run ./cmd/session-summary-cli -help
```

## License

GNU Affero General Public License v3.0 (AGPL-3.0) — see [LICENSE](LICENSE).
