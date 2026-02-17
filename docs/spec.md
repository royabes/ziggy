# Agent Office — Technical Specification

*Updated after multi-model review (GPT + Gemini) on Feb 16, 2026*

## 1. Architecture Overview

```
Claude Code CLI
    |
    | (hook scripts: POST event JSON)
    v
agent-office.py (Python, port 37779)
    |-- HTTP server (asyncio protocol, no http.server)
    |-- WebSocket server (websockets library)
    |-- In-memory state + optional JSONL persistence
    |-- Embedded HTML/CSS/JS (no build step)
    |
    | WebSocket push (state snapshots + incremental events)
    v
Browser (desktop or phone)
    |-- Text Mode: event log + task list (default on mobile)
    |-- Office Mode: CSS office scene (desktop only)
```

## 2. Components

### 2.1 Hook Script (`hook.py`)

**Location:** `~/second-brain/agent-office/hook.py`

A minimal Python script called by Claude Code hooks. Follows claude-office's pattern:
- Reads JSON from stdin
- Maps to normalized event
- POSTs to `http://127.0.0.1:37780/api/event` (event port, separate from dashboard port)
- Suppresses stdout/stderr (would inject into Claude's context)
- Always exits 0
- Split timeouts: **0.1s connect**, **0.5s read** (fast fail on server down)
- Catches `ConnectionRefusedError` immediately (no wait)
- Zero dependencies (stdlib only: `urllib.request`, `json`, `sys`)

**Registered hooks:**

| Hook | Matcher | Data Extracted |
|------|---------|---------------|
| `PreToolUse` | `.*` | tool_name, tool_input, tool_use_id, agent_id |
| `PostToolUse` | `.*` | tool_name, tool_use_id, success (from tool_response) |
| `SubagentStart` | `.*` | agent_id, agent_type, description |
| `SubagentStop` | `.*` | agent_id |
| `SessionStart` | — | session_id, project |
| `Stop` | — | session_id |
| `UserPromptSubmit` | — | prompt text (truncated to 100 chars) |

**Special handling:**
- `PreToolUse` where `tool_name == "Task"`: emit as `agent_spawn` with agent description from `tool_input.description`
- `PreToolUse` where `tool_name == "SendMessage"`: emit as `agent_message` with sender, recipient, summary
- `PreToolUse` where `tool_name == "TaskUpdate"`: emit as `task_update` with task_id, status, owner

**Event schema (POST body):**
```json
{
  "type": "tool_use|agent_spawn|agent_stop|agent_message|task_update|session_start|session_stop|user_prompt",
  "session_id": "string",
  "timestamp": "ISO-8601",
  "seq": 0,
  "agent_id": "main|subagent_{tool_use_id}",
  "parent_agent_id": "string|null",
  "data": {
    "tool_name": "string",
    "tool_input_summary": "string (truncated to 100 chars)",
    "description": "string",
    "success": true,
    "sender": "string",
    "recipient": "string",
    "message_summary": "string",
    "task_id": "string",
    "task_status": "string",
    "task_owner": "string"
  }
}
```

**Schema additions from review:**
- `seq` — Monotonically increasing sequence number per session (for ordering, dedup, gap detection)
- `parent_agent_id` — Links subagents to their parent for hierarchy visualization

### 2.2 Server (`agent-office.py`)

**Location:** `~/second-brain/agent-office/agent-office.py`

Single Python file. **Two-port asyncio architecture:**

1. **Port 37779 — Dashboard + WebSocket** (via `websockets.serve` with `process_request`):
   - `GET /` — Serves embedded HTML dashboard (inline CSS + JS)
   - `GET /api/state` — Returns current state snapshot (for page load)
   - `GET /api/sessions` — Returns list of known sessions
   - `ws://127.0.0.1:37779/ws` — WebSocket for real-time push to browsers
   - **Origin check**: Reject WebSocket connections not from `localhost`/`127.0.0.1`

2. **Port 37780 — Event Receiver** (via `asyncio.start_server` with raw HTTP parsing):
   - `POST /api/event` — Receives hook events, validates, updates state, broadcasts via WebSocket

**Why two ports:** `websockets` library (v16+) only accepts GET requests at the HTTP parser level, rejecting POST. Rather than fighting the library or adding a framework, a lightweight asyncio TCP handler on a separate port handles POST events cleanly. The hook POSTs to :37780, browsers connect to :37779.

**In-memory state:**

```python
@dataclass
class AgentState:
    id: str
    name: str               # "Researcher", "Coder", etc. (from description)
    status: str             # spawning, working, idle, completed, error
    current_tool: str       # last tool used
    tool_count: int         # total tool calls
    desk_index: int         # 0-7, assigned on spawn
    parent_id: str | None   # parent agent for hierarchy
    spawn_time: datetime
    last_activity: datetime

@dataclass
class TaskState:
    id: str
    subject: str
    status: str             # pending, in_progress, completed
    owner: str              # agent name

@dataclass
class MessageEvent:
    timestamp: datetime
    sender: str
    recipient: str
    summary: str

@dataclass
class SessionState:
    id: str
    project: str
    agents: dict[str, AgentState]   # agent_id -> AgentState
    tasks: list[TaskState]
    messages: list[MessageEvent]    # last 50
    events: list[dict]              # last 2000 events (ring buffer)
    event_seq: int                  # next sequence number
    started: datetime
    active: bool

# Global state
sessions: dict[str, SessionState] = {}
current_session_id: str | None = None
```

**Ring buffer increased from 200 to 2000** — 200 is consumed in minutes with a 4-agent team. 2000 events at ~200 bytes each = ~400KB, well within memory budget.

**State transitions on events:**

| Event Type | State Change |
|---|---|
| `session_start` | Create new SessionState, set as current |
| `agent_spawn` | Create AgentState(status="spawning", parent_id=parent), assign desk_index |
| `SubagentStart` | Update agent status to "working" |
| `tool_use` (pre) | Set agent.current_tool, agent.status = "working" |
| `tool_use` (post) | Increment agent.tool_count, update last_activity |
| `agent_message` | Append to session.messages |
| `task_update` | Update or create TaskState |
| `SubagentStop` / `agent_stop` | Set agent.status = "completed" |
| `session_stop` | Set session.active = False, optionally persist to JSONL |

**Optional JSONL persistence:**
- On session end, append session summary to `~/.local/share/agent-office/history.jsonl`
- One JSON line per session: `{id, project, started, ended, agent_count, task_count, events_count}`
- Enables session selector to show past sessions
- Not required for core functionality — graceful fallback if write fails

### 2.3 Dashboard Frontend (Embedded HTML)

The HTML, CSS, and JavaScript are embedded as a string in `agent-office.py` (same pattern as `knowledge-mcp/dashboard.py`). No build step, no npm, no bundler.

**Critical security rule:** All dynamic content rendered via `textContent`, never `innerHTML`. Prevents XSS from untrusted tool_input data.

#### Text Mode (Default on Mobile)

```
+--------------------------------------------------+
| AGENT OFFICE  [Text] [Office]  Session: prdspec   |
+--------------------------------------------------+
| TASKS                    | EVENT LOG              |
| [x] Research patterns    | 04:15 Researcher: Read |
| [>] Implement feature    |   src/main.py          |
| [ ] Write tests          | 04:15 Coder: Edit      |
|                          |   src/utils.py         |
| AGENTS                   | 04:14 Lead -> Coder:   |
| * Lead      working      |   "Implement the auth" |
| * Researcher idle        | 04:14 Researcher: done |
| * Coder     working      | 04:13 Researcher: Grep |
| * Tester    pending      |   "authentication"     |
+--------------------------------------------------+
```

**Layout:** CSS grid, two-column on desktop (tasks+agents | event log), single-column on mobile.

**Auto-detection:** `window.innerWidth < 768` defaults to Text Mode. Office Mode button hidden on mobile.

**Event log entries:**
- Tool use: `HH:MM AgentName: ToolName target` (e.g., "04:15 Researcher: Read src/main.py")
- Messages: `HH:MM Sender -> Recipient: "summary"` (italic, different color)
- Task changes: `HH:MM Task "subject" -> status (owner)` (bold for completed)
- Agent lifecycle: `HH:MM AgentName joined | completed | error`

**Colors (Tokyo Night):**
- Background: #1a1b26
- Surface: #24283b
- Border: #414868
- Text: #a9b1d6
- Agent working: #7aa2f7 (blue)
- Agent idle: #565f89 (gray)
- Agent completed: #9ece6a (green)
- Agent error: #f7768e (red)
- Messages: #bb9af7 (purple)
- Task completed: #9ece6a (green)
- Task in_progress: #e0af68 (yellow)

#### Office Mode (Desktop)

CSS-based office scene (no Canvas, no PixiJS). Uses **responsive CSS Grid** + CSS animations.

**Responsive layout (NOT fixed viewport):**

```css
.office-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(200px, 1fr));
  gap: 16px;
  padding: 16px;
}
```

This auto-fills: 1 agent = centered, 4 agents = 2x2 or 4x1, 8 agents = fills naturally. No fixed 960x600 viewport.

**Scene structure:**
```
+------------------------------------------+
|  [Status Bar: session + clock + progress] |
|                                          |
|  [Desk Grid: auto-fill, 1-8 desks]      |
|                                          |
|  [Footer: Task Board | Message Log]      |
+------------------------------------------+
```

**Agent visualization — each desk:**
- **Colored circle avatar** with agent initial (e.g., blue circle with "R" for Researcher)
  - `width: 48px; height: 48px; border-radius: 50%; font-size: 20px;`
  - Color matches status (blue=working, gray=idle, green=done, red=error)
- Agent name label below avatar
- Current tool badge (small pill below name)
- Speech bubble for current activity (CSS pseudo-element with triangle)
  - **Throttled**: Updates at most once per second (debounce rapid tool calls)

**CSS animations — GPU-composited only (`transform` + `opacity`):**
```css
@keyframes pulse {
  0%, 100% { transform: scale(1); opacity: 1; }
  50% { transform: scale(1.05); opacity: 0.8; }
}
@keyframes fadeIn {
  from { transform: translateY(10px); opacity: 0; }
  to { transform: translateY(0); opacity: 1; }
}
@keyframes fadeOut {
  from { opacity: 1; }
  to { opacity: 0; transform: scale(0.95); }
}
@keyframes bounce {
  0%, 100% { transform: translateY(0); }
  50% { transform: translateY(-4px); }
}

/* Ambient: scanning line gradient on working desks */
@keyframes scanline {
  from { background-position: 0 0; }
  to { background-position: 0 100%; }
}

/* Respect reduced motion */
@media (prefers-reduced-motion: reduce) {
  *, *::before, *::after {
    animation-duration: 0.01ms !important;
    transition-duration: 0.01ms !important;
  }
}
```

**No `box-shadow` animations.** The review identified that animating `box-shadow` triggers paint on every frame. Instead:
- Working glow: Use a `::before` pseudo-element with static `box-shadow` and animate its `opacity`
- This composites on GPU, no repaints

**Desk styling:**
```css
.desk {
  background: #24283b;
  border: 1px solid #414868;
  border-radius: 12px;
  padding: 16px;
  position: relative;
  transition: border-color 0.3s ease;
}
.desk::before {
  content: '';
  position: absolute; inset: -2px;
  border-radius: 14px;
  box-shadow: 0 0 12px rgba(122,162,247,0.4);
  opacity: 0;
  transition: opacity 0.3s ease;
  pointer-events: none;
}
.desk.working::before { opacity: 1; }
.desk.working { border-color: #7aa2f7; }
.desk.idle { opacity: 0.6; }
```

**Depth and visual richness (without sprites):**
- Subtle gradient on office background: `linear-gradient(180deg, #1a1b26 0%, #16161e 100%)`
- Inner shadow on desk cards: `box-shadow: inset 0 1px 0 rgba(255,255,255,0.05);`
- Status bar with session clock and activity ring (conic-gradient showing % agents working)
- Subtle separator lines with gradient fades

**Ambient status bar element:**
```css
.activity-ring {
  width: 32px; height: 32px;
  border-radius: 50%;
  background: conic-gradient(#7aa2f7 var(--active-pct), #414868 0);
  /* --active-pct set by JS: working_agents / total_agents * 360deg */
}
```

**No pixel art sprites. No CSS particles.** The office aesthetic comes from:
- Dark theme with layered gradients for depth
- Colored circle avatars with initials
- Glowing borders on active desks (pseudo-element opacity, GPU-composited)
- Speech bubbles for current activity (throttled)
- Smooth CSS transitions
- Clean typography
- Activity ring ambient indicator

This keeps the implementation under 300 lines of CSS.

### 2.4 Hook Installation (install.sh only)

**Hooks are installed ONLY by `install.sh`**, never at runtime. The server does not modify `~/.claude/settings.json`.

The `install.sh` script:
1. Reads `~/.claude/settings.json`
2. Uses `flock` for file locking (prevents corruption from concurrent Claude Code writes)
3. For each required hook type, checks if an `agent-office` entry exists
4. If missing, appends the hook entry (preserving all existing hooks)
5. Writes back atomically (write to temp file, then `mv`)
6. Warns user: **"Claude Code must be restarted for hooks to take effect"**

**Hook command format:**
```bash
python3 ~/second-brain/agent-office/hook.py
```

**Important:** Hooks are additive — we never remove existing hooks. Multiple hooks per event type are supported by Claude Code.

**Why not auto-install at runtime:** Both reviewers flagged runtime settings.json modification as a security concern exhibiting "malware-like behavior." Explicit user-initiated installation during `install.sh` is safer, more transparent, and avoids concurrent write conflicts.

### 2.5 Systemd Service

**Location:** `~/.config/systemd/user/agent-office.service`

```ini
[Unit]
Description=Agent Office Dashboard
After=network.target

[Service]
Type=simple
ExecStart=%h/second-brain/agent-office/.venv/bin/python3 %h/second-brain/agent-office/agent-office.py
Restart=on-failure
RestartSec=10
MemoryMax=128M
CPUQuota=10%

[Install]
WantedBy=default.target
```

**MemoryMax increased from 64M to 128M** — 64M is too aggressive with 2000-event ring buffer + WebSocket connections + embedded HTML string. 128M provides headroom without being wasteful. OOM kills lose all in-memory state.

## 3. File Structure

```
~/second-brain/agent-office/
    agent-office.py          # Server (HTTP + WebSocket + embedded HTML)
    hook.py                  # Hook script (stdlib only, called by Claude Code)
    install.sh               # One-command: create venv, symlink systemd, install hooks, enable+start
    requirements.txt         # websockets
```

Four files total. Dedicated venv with `websockets` as sole dependency.

## 4. Dependencies

| Dependency | Source | Purpose |
|---|---|---|
| Python 3.x | System | Server runtime |
| `websockets` | Dedicated venv | WebSocket push |
| `asyncio` | stdlib | Async event loop, HTTP serving |
| `json` | stdlib | Event parsing |
| `urllib.request` | stdlib | Hook HTTP POST |

**Dedicated venv** — Both reviewers rejected reusing knowledge-mcp's venv. A `pip install` of unrelated tools could break agent-office. The venv contains only `websockets` (~200KB). Created by `install.sh`:

```bash
python3 -m venv ~/second-brain/agent-office/.venv
~/second-brain/agent-office/.venv/bin/pip install websockets
```

## 5. WebSocket Protocol

**Server -> Client messages:**

```typescript
// Full state snapshot (on connect)
{
  type: "state",
  session: {
    id: string,
    project: string,
    active: boolean,
    agents: {
      [id: string]: {
        name: string,
        status: "spawning" | "working" | "idle" | "completed" | "error",
        current_tool: string | null,
        tool_count: number,
        desk_index: number,
        parent_id: string | null
      }
    },
    tasks: [{ id, subject, status, owner }],
    messages: [{ timestamp, sender, recipient, summary }],  // last 50
    events: [{ timestamp, type, agent_id, summary, seq }]   // last 100 (most recent)
  }
}

// Incremental event (real-time updates)
{
  type: "event",
  event: {
    timestamp: string,
    type: string,
    seq: number,
    agent_id: string,
    parent_agent_id: string | null,
    summary: string,      // human-readable one-liner
    data: {}              // raw event data
  }
}
```

**Delta vs full state:** After the initial state snapshot on connect, the server sends incremental `event` messages. The client applies these to its local state. If the client detects a sequence gap (`event.seq != expected`), it requests a full state refresh via WebSocket message `{"type": "refresh"}`.

**Client -> Server messages:**
```typescript
{ type: "refresh" }  // Request full state snapshot (on sequence gap or reconnect)
```

## 6. Implementation Plan

### Phase 1: Core (P0) — ~500 lines
1. `hook.py` — Event capture and POST with split timeouts (~80 lines)
2. `agent-office.py` — Asyncio HTTP handler + state management (~280 lines)
3. Embedded HTML — Text mode dashboard (~140 lines HTML/CSS/JS)

### Phase 2: Office Mode (P1) — ~350 lines
4. Responsive CSS Grid office scene with desks, circle avatars, status indicators
5. Speech bubbles (throttled) and GPU-composited animations
6. Message visualization and activity ring
7. Toggle between Text and Office modes (auto-detect mobile -> Text)

### Phase 3: Polish (P2) — ~250 lines
8. Session selector (from JSONL history)
9. Token tracking (default on)
10. Tool usage breakdown
11. `install.sh` — create venv, flock-based hook install, systemd setup
12. `prefers-reduced-motion` support

### Phase 4: Enhancement — ~100 lines
13. Sound effects toggle
14. Replay mode (from JSONL history)
15. Mobile-optimized Text Mode refinements

## 7. Integration Points

| System | Integration |
|--------|------------|
| Claude Code hooks | PreToolUse, PostToolUse, SubagentStart, SubagentStop, SessionStart, Stop, UserPromptSubmit |
| Existing hooks | Coexists with Notification, Stop, TaskCompleted, TeammateIdle hooks |
| systemd | User service at :37779, alongside :37777 (claude-mem) and :37778 (knowledge-base) |
| Happy (phone) | Dashboard accessible via browser on phone when Happy CLI routes traffic |
| ntfy | Could add notification on agent error (future) |

## 8. Security

- **Binds to 127.0.0.1 only** (explicitly, not 0.0.0.0)
- **WebSocket origin check** — Reject connections with origin not matching localhost
- **No `innerHTML`** — All dynamic content via `textContent` to prevent XSS from tool_input
- No authentication needed (local-only, origin-checked)
- Hook script never logs sensitive data (tool_input truncated to 100 chars)
- **No runtime settings.json modification** — Hooks installed only via explicit `install.sh`
- No external API calls
- JSONL persistence is append-only, no sensitive data stored

## 9. Review Feedback Incorporated

Summary of changes made after GPT + Gemini multi-model review:

| Area | Original | Updated | Rationale |
|------|----------|---------|-----------|
| HTTP server | `http.server` via asyncio | Raw asyncio protocol | Avoids sync/async impedance mismatch |
| Event schema | No sequence/hierarchy | `seq` + `parent_agent_id` | Ordering, dedup, hierarchy visualization |
| Ring buffer | 200 events | 2000 events | 200 consumed in minutes with 4 agents |
| Viewport | Fixed 960x600px | Responsive auto-fill grid | Works with 1-8 agents, any screen size |
| Agent visual | Colored dot | Colored circle with initial | Better recognition and accessibility |
| Animations | `box-shadow` pulse | `transform`/`opacity` only | GPU compositing, no repaints |
| Particles | CSS particles considered | Scanline gradient + activity ring | Particles are DOM-heavy |
| Venv | Reuse knowledge-mcp | Dedicated venv | Isolation from unrelated updates |
| Hook install | Runtime auto-install | `install.sh` only | No malware-like behavior |
| File locking | None | `flock` in install.sh | Prevents concurrent write corruption |
| Memory limit | 64MB | 128MB | Headroom for ring buffer + WebSocket |
| Mobile | Same as desktop | Auto-default to Text Mode | Office Mode unusable on small screens |
| XSS prevention | Not specified | `textContent` only | Untrusted tool_input data |
| Reduced motion | Not specified | `prefers-reduced-motion` | Accessibility |
| Persistence | None | Optional JSONL | Session history for selector + replay |
