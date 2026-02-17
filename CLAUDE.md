# Agent Office

Real-time web dashboard visualizing Claude Code agent teams at work.

## What This Is

A lightweight web dashboard (port 37779) that shows Claude Code agent activity in real-time. Two modes:
- **Text Mode** — Clean event log with agent status, tasks, and messages
- **Office Mode** — CSS-animated office scene with agents at desks

## Architecture

```
Claude Code hooks -> hook.py (POST event) -> agent-office.py (state + WebSocket) -> Browser
```

Four files total. No database (optional JSONL persistence), no build step, no npm. Single Python file serves everything.

## Key Files

- `agent-office.py` — Server (HTTP + WebSocket + embedded HTML/CSS/JS)
- `hook.py` — Hook script called by Claude Code (stdlib only)
- `install.sh` — One-command systemd setup + hook installation
- `docs/prd.md` — Product requirements
- `docs/spec.md` — Technical specification

## Design Decisions

- **Single-file server** — Same pattern as knowledge-mcp/dashboard.py. No framework.
- **Asyncio-native HTTP** — No `http.server`. Raw asyncio protocol avoids sync/async mismatch.
- **No database** — In-memory state with optional JSONL persistence for session history.
- **CSS office, not PixiJS** — Responsive grid + GPU-composited animations. Colored circle avatars with initials.
- **Dedicated venv** — Own `.venv` with just `websockets`. Isolated from other projects.
- **Additive hooks** — Never removes existing hooks. Installed only via `install.sh`, never at runtime.
- **textContent only** — No innerHTML anywhere. Prevents XSS from untrusted tool_input data.
- **Mobile = Text Mode** — Auto-detect small screens, hide Office Mode toggle.

## Prior Art Studied

- [claude-office](https://github.com/paulrobello/claude-office) — Next.js + PixiJS + FastAPI. Our event schema follows theirs.
- [ccworkspace](https://github.com/pknull/ccworkspace) — Godot game. File-watching approach (we use hooks instead).
- [claude-quest](https://github.com/Michaelliv/claude-quest) — Go + Raylib RPG. Inspiration for fun visualization.

## Port Assignments

| Port | Service |
|------|---------|
| 37777 | claude-mem dashboard |
| 37778 | knowledge-base dashboard |
| 37779 | agent-office dashboard |
