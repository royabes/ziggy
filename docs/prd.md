# Agent Office — Product Requirements Document

## 1. Problem

When Claude Code runs agent teams (3-8 agents working in parallel), the only visibility is a terminal with Shift+Up/Down navigation. You can't see:
- Which agents are active and what they're doing
- Messages flowing between agents
- Task progress across the team
- When agents get stuck or idle

This makes it hard to monitor, steer, and understand multi-agent work — especially when running from a phone via Happy or checking in between focus blocks.

## 2. Solution

A lightweight web dashboard (port 37779, next to claude-mem :37777 and knowledge-base :37778) that visualizes Claude Code agent activity in real-time. Two display modes:

1. **Office Mode** — Pixel-art office scene with agents at desks, speech bubbles, status indicators, and animated workflows. Fun, visual, glanceable.
2. **Text Mode** — Clean log-style feed showing agent activity, messages, task state changes, and tool usage. Compact, information-dense, mobile-friendly.

Both modes update in real-time via WebSocket. Users toggle between them.

## 3. Target User

Roy (single user), running Claude Code on Linux (orion), monitoring via browser or phone (Happy/Telegram).

## 4. Requirements

### P0 — Must Have

| ID | Requirement |
|----|-------------|
| R1 | Receive real-time events from Claude Code via hooks (SessionStart, PreToolUse, PostToolUse, SubagentStart, SubagentStop, Stop) |
| R2 | Track agent state: spawned, working, idle, completed, error |
| R3 | Display agent activity in Text Mode: timestamped log of events with agent name, tool, and status |
| R4 | Display agent activity in Office Mode: agents at desks with working/idle indicators |
| R5 | Show task list with status (pending/in_progress/completed) synced from `~/.claude/tasks/` |
| R6 | WebSocket push updates — no polling from browser |
| R7 | Run as systemd service, auto-start on login |
| R8 | Single Python file, zero new dependencies beyond what's already installed |

### P1 — Should Have

| ID | Requirement |
|----|-------------|
| R9 | Office Mode: speech/thought bubbles showing current tool usage |
| R10 | Office Mode: animated arrival (agent appears at desk) and departure (agent leaves) |
| R11 | Message log: show inter-agent SendMessage events |
| R12 | Session selector: switch between active sessions |
| R13 | Mobile-responsive layout (usable on phone via Happy web view) |

### P2 — Nice to Have

| ID | Requirement |
|----|-------------|
| R14 | Office Mode: configurable desk layout and agent colors |
| R15 | Token usage tracking (input/output per agent) |
| R16 | Tool usage breakdown (pie chart or bar) |
| R17 | Sound effects toggle (notification on agent complete, error beep) |
| R18 | Replay mode: replay a completed session's events |

## 5. Non-Requirements

- No AI-powered summaries (claude-office uses Haiku for agent names — we skip this to avoid API cost)
- No git integration (claude-office polls git status — unnecessary complexity)
- No database (events are transient — hold in memory, discard on restart)
- No Electron or desktop app — web-only, served by the same Python process
- No PixiJS or heavy rendering — use HTML Canvas or pure CSS for office mode

## 6. Existing Solutions Evaluated

| Project | Why Not Use As-Is |
|---------|-------------------|
| **claude-office** | Requires Python 3.14+, FastAPI, PixiJS, Next.js, SQLAlchemy, Alembic — too heavy. 15+ dependencies. |
| **ccworkspace** | Requires Godot 4.5 game engine — completely different tech stack |
| **claude-quest** | RPG theme doesn't fit office visualization; Go + Raylib dependency |

**Decision: Build our own.** Reuse claude-office's hook event schema and state machine concepts, but implement in a single Python file with stdlib + websockets (already in our venv). The same pattern as our knowledge-base dashboard (:37778).

## 7. Success Criteria

1. Running `/delegate review src/` shows the reviewer agent appear and work in the dashboard
2. Running an agent team shows all teammates with real-time status
3. Text mode provides full event log usable from a phone
4. Office mode shows a fun visual that makes multi-agent work glanceable
5. Total file size < 1000 lines of Python
6. Memory usage < 50MB
7. Zero configuration needed — hooks auto-install on first run

## 8. Constraints

- Must coexist with existing hooks (Notification, Stop, TaskCompleted, TeammateIdle)
- Must not slow down Claude Code (hook scripts must complete < 500ms)
- Must work without internet (no CDN dependencies in the dashboard)
- Dark theme (Tokyo Night colors) matching existing dashboards
