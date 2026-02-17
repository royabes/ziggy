# Ziggy

Watch AI agents build software — as a pyramid.

Real-time isometric dashboard that visualizes Claude Code agent teams constructing a stepped ziggurat, block by block. Each file becomes a voxel in the pyramid, agents walk around carrying blocks, and the whole thing comes alive with sound effects and fireworks.

![Builder Mode](screenshots/builder-mode.png)

## Features

- **Pyramid Building** — Stepped ziggurat structure (5x5 base narrowing to 1x1 capstone) where each file becomes a color-coded voxel block
- **Rotatable World** — Click arrows or press Q/E to rotate the isometric view 90 degrees, R to reset
- **Animated Agent Characters** — Robot-style agents with role accessories (glasses for coders, magnifying glass for researchers, hard hat for architects, clipboard for QA)
- **Real-time Task Tracking** — Live task progress bar, per-agent task assignments, BUILD COMPLETE celebration with multi-wave fireworks
- **Sound Effects** — Web Audio API generates typing clicks, build thuds, test pass/fail chimes, message dings, and celebration fanfares (toggle with SFX button)
- **Text Log View** — Clean event log with agent status, task list, and message history
- **Session Tabs** — Switch between multiple concurrent Claude Code sessions
- **Demo Mode** — One-click demo showing a full 4-agent build scenario (habit-tracker app with test failure and fix)
- **Chat UI** — Send prompts to start new build sessions from the dashboard

## How It Works

```
Claude Code hooks ──POST──> hook.py ──POST──> agent-office.py ──WebSocket──> Browser
   (on every tool use)         (port 37780)      (port 37779)
```

Three files. No database, no build step, no npm. Single Python file serves the entire dashboard as inline HTML/JS/CSS.

## Quick Start

```bash
# Clone
git clone https://github.com/royrusso/ziggy.git
cd ziggy

# Install (creates venv, registers Claude Code hooks, starts systemd service)
bash install.sh

# Open dashboard
xdg-open http://127.0.0.1:37779
```

**Important:** Restart Claude Code after installation for hooks to take effect.

## Requirements

- Python 3.10+
- Claude Code CLI installed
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

1. Claude Code fires a hook (PreToolUse, PostToolUse, SubagentStart, etc.)
2. `hook.py` normalizes the event and POSTs JSON to port 37780
3. `agent-office.py` processes the event, updates in-memory session state
4. Server broadcasts the event payload to all connected WebSocket clients
5. Browser applies the event to local state, re-renders UI

### Visualization Modes

**Text Mode** — Two-panel layout: left sidebar (tasks + agents), right panel (scrolling event log). Best for monitoring.

**Builder Mode** — Isometric 2.5D canvas with:
- Voxel building grid (5x5x6) where files appear as colored blocks
- Animated agent characters that walk, carry blocks, and show speech bubbles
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
- **Session pinning** — Dashboard filters WebSocket events by session ID, so watching a demo won't be interrupted by live sessions.

## Prior Art

- [claude-office](https://github.com/paulrobello/claude-office) — Next.js + PixiJS + FastAPI dashboard
- [ccworkspace](https://github.com/pknull/ccworkspace) — Godot-based game visualization
- [claude-quest](https://github.com/Michaelliv/claude-quest) — Go + Raylib RPG-style visualization

## License

MIT
