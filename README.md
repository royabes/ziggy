# Ziggy

Watch your AI agents build software — as a pyramid.

Real-time isometric visualization dashboard for [Claude Code](https://docs.anthropic.com/en/docs/claude-code) agent teams. Each file becomes a voxel block in a growing ziggurat, agents walk around carrying blocks, and the whole thing comes alive with sound effects and fireworks when the build completes.

![Builder Mode](screenshots/builder-mode.png)

## The Story

One long weekend I wanted to see what Claude's agents were actually doing. I had a team of 4-5 agents building a project and all I could see was terminal output scrolling by. So I built this — a dashboard that hooks into Claude Code and visualizes every tool call, file write, test run, and agent spawn in real time. The pyramid was inspired by watching the agents lay down config files first, then backend logic, then frontend, then tests — like building a ziggurat from the ground up.

## What It Does

Ziggy connects to Claude Code via hooks. Every time Claude reads a file, writes code, runs a test, or spawns a subagent, Ziggy captures it and renders it live in the browser.

- **Passive visualization** — Ziggy watches, it doesn't interfere. No prompting, no chat. Just open the dashboard and watch your agents work.
- **Main agent + subagents** — The main Claude agent appears as a larger golden character at the center. Ephemeral subagents (spawned per task in Claude Code v4.6+) appear as smaller colored characters that orbit around, pick up blocks, and disappear when their mission is done.
- **Solo mode** — Works just as well with a single agent building alone.

## Features

- **Pyramid Building** — Stepped ziggurat (9x9 base narrowing to 1x1 capstone, 165 blocks) where each file becomes a color-coded voxel block, filled bottom-up
- **Rotatable World** — Click arrows or press Q/E to rotate the isometric view 90 degrees, R to reset
- **Animated Agent Characters** — Robot-style agents with role accessories (glasses for coders, magnifying glass for researchers, hard hat for architects, clipboard for QA)
- **Main Agent Distinction** — The orchestrator agent is larger with a golden star, subagents are smaller and orbit around it
- **Real-time Task Tracking** — Live task progress bar, per-agent task assignments, celebration with multi-wave fireworks on completion
- **Sound Effects** — Web Audio API generates typing clicks, build thuds, test pass/fail chimes, message dings, and fanfares (toggle with SFX button)
- **Text Log View** — Clean event log with agent status, task list, and message history
- **Session Tabs** — Switch between multiple concurrent Claude Code sessions

## How It Works

```
Claude Code hooks ──POST──> hook.py ──POST──> agent-office.py ──WebSocket──> Browser
   (on every tool use)         (port 37780)      (port 37779)
```

Three files. No database, no build step, no npm. Single Python file serves the entire dashboard as inline HTML/JS/CSS.

## Quick Start

```bash
# Clone
git clone https://github.com/royabes/ziggy.git
cd ziggy

# Install (creates venv, registers Claude Code hooks, starts systemd service)
bash install.sh

# Open dashboard
xdg-open http://127.0.0.1:37779
```

**Important:** Restart Claude Code after installation for hooks to take effect.

## Requirements

- Python 3.10+
- [Claude Code](https://docs.anthropic.com/en/docs/claude-code) CLI installed
- Linux with systemd (for auto-start service) — works manually on macOS too

## Manual Start (no systemd)

```bash
python3 -m venv .venv
.venv/bin/pip install websockets
.venv/bin/python3 agent-office.py
```

Then manually add hooks to `~/.claude/settings.json` (see `install.sh` for the hook configuration).

## Architecture

| Component | File | Purpose |
|-----------|------|---------|
| Server | `agent-office.py` | Asyncio HTTP + WebSocket server, serves dashboard, maintains state |
| Hook | `hook.py` | Runs on every Claude Code tool use, POSTs events to server |
| Installer | `install.sh` | One-command setup: venv, hooks, systemd service |

### Ports

| Port | Service |
|------|---------|
| 37779 | Dashboard (WebSocket + HTTP GET) |
| 37780 | Event ingestion (HTTP POST) |

### Event Flow

1. Claude Code fires a hook (PreToolUse, PostToolUse, SubagentStart, SubagentStop, etc.)
2. `hook.py` normalizes the event and POSTs JSON to port 37780
3. `agent-office.py` processes the event, updates in-memory session state
4. Server broadcasts the event payload to all connected WebSocket clients
5. Browser applies the event to local state, re-renders the visualization

### Visualization Modes

**Text Mode** — Two-panel layout: left sidebar (tasks + agents), right panel (scrolling event log). Best for monitoring.

**Builder Mode** — Isometric 2.5D canvas with:
- Voxel pyramid grid where files appear as colored blocks (filled bottom-up)
- Main agent (large, golden star) at center, subagents (smaller) orbiting
- Animated characters that walk, carry blocks, and show speech bubbles
- Foundation plate with cyan glow under the building
- Ghost wireframe blocks for unplaced files
- Red flash + smoke on test failures
- Green burst + fireworks on task completion
- Progress bar with BUILD COMPLETE state

## Toggle On/Off

No Claude Code restart needed:

```bash
# Disable (hooks exit immediately, <1ms overhead)
rm ~/.local/share/ziggy/enabled

# Enable
touch ~/.local/share/ziggy/enabled
```

## Service Management

```bash
systemctl --user status ziggy
systemctl --user restart ziggy
journalctl --user -u ziggy -n 50
```

## Screenshots

### Builder Mode — Agents at work
![Builder Mode](screenshots/builder-mode.png)

### Text Mode — Event log
![Text Mode](screenshots/text-mode.png)

## Design Decisions

- **Single-file server** — No framework, no dependencies beyond `websockets`. Easy to audit, fork, and modify.
- **No external assets** — All HTML, CSS, JS, and SVG are inline in the Python file. No CDN, no npm, no build step.
- **Asyncio-native** — No sync/async mismatch. Raw asyncio TCP for the event port, websockets library for the dashboard.
- **Hook fast-exit** — When disabled, `hook.py` exits in <1ms (no imports, just a file existence check). Zero overhead on Claude Code.
- **textContent only** — No innerHTML anywhere in the dashboard JS. Prevents XSS from untrusted tool input data.
- **Session pinning** — Dashboard filters WebSocket events by session ID, so watching one session won't be interrupted by another.
- **Visualization only** — No prompting, no chat, no interference. Ziggy observes but never modifies your Claude Code sessions.

## Prior Art

- [claude-office](https://github.com/paulrobello/claude-office) — Next.js + PixiJS + FastAPI dashboard
- [ccworkspace](https://github.com/pknull/ccworkspace) — Godot-based game visualization
- [claude-quest](https://github.com/Michaelliv/claude-quest) — Go + Raylib RPG-style visualization

## License

MIT
