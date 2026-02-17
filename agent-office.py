#!/usr/bin/env python3
"""
Ziggy — Real-time dashboard for Claude Code agent teams.

Asyncio HTTP + WebSocket server on port 37779.
Receives hook events, maintains in-memory state, pushes updates to browsers.

Architecture:
  - websockets.serve handles WebSocket (GET /ws) + GET HTTP routes via process_request
  - Separate asyncio TCP server on port 37780 handles POST /api/event
  - hook.py POSTs to :37780, browsers connect to :37779

Usage:
    python3 agent-office.py
"""

import asyncio
import email.utils
import json
import signal
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from http import HTTPStatus
from pathlib import Path
from typing import Optional

import websockets
from websockets.datastructures import Headers
from websockets.http11 import Response

# ─── Configuration ────────────────────────────────────────────────────────────

HOST = "127.0.0.1"
PORT = 37779
EVENT_PORT = 37780
MAX_EVENTS = 2000
MAX_MESSAGES = 50
HISTORY_PATH = Path.home() / ".local" / "share" / "agent-office" / "history.jsonl"

# ─── State Dataclasses ────────────────────────────────────────────────────────

@dataclass
class AgentState:
    id: str
    name: str
    status: str = "spawning"       # spawning, working, idle, completed, error
    current_tool: str = ""
    tool_count: int = 0
    desk_index: int = 0
    parent_id: Optional[str] = None
    spawn_time: str = ""
    last_activity: str = ""

@dataclass
class TaskState:
    id: str
    subject: str
    status: str = "pending"        # pending, in_progress, completed
    owner: str = ""

@dataclass
class MessageEvent:
    timestamp: str
    sender: str
    recipient: str
    summary: str

@dataclass
class SessionState:
    id: str
    project: str
    agents: dict = field(default_factory=dict)
    tasks: list = field(default_factory=list)
    messages: list = field(default_factory=list)
    events: list = field(default_factory=list)
    event_seq: int = 0
    started: str = ""
    active: bool = True

# ─── Global State ─────────────────────────────────────────────────────────────

sessions: dict[str, SessionState] = {}
current_session_id: Optional[str] = None
ws_clients: set = set()
_next_desk_index: int = 0

# ─── State Management ─────────────────────────────────────────────────────────

MAX_SESSIONS = 20  # Keep at most 20 sessions in memory

def get_current_session() -> Optional[SessionState]:
    if current_session_id and current_session_id in sessions:
        return sessions[current_session_id]
    return None

def assign_desk_index() -> int:
    global _next_desk_index
    idx = _next_desk_index
    _next_desk_index = (_next_desk_index + 1) % 8
    return idx

def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

def cleanup_old_sessions():
    """Remove oldest inactive sessions if we exceed MAX_SESSIONS."""
    if len(sessions) <= MAX_SESSIONS:
        return
    # Sort by last event timestamp, keep newest
    by_age = sorted(sessions.items(),
                    key=lambda kv: kv[1].events[-1]["timestamp"] if kv[1].events else kv[1].started,
                    reverse=True)
    keep = {sid for sid, _ in by_age[:MAX_SESSIONS]}
    for sid in list(sessions.keys()):
        if sid not in keep and sid != current_session_id:
            del sessions[sid]

def process_event(event: dict) -> Optional[dict]:
    """Process an incoming event, update state, return broadcast payload."""
    global current_session_id, _next_desk_index

    etype = event.get("type", "")
    session_id = event.get("session_id", "unknown")
    agent_id = event.get("agent_id", "main")
    parent_agent_id = event.get("parent_agent_id")
    data = event.get("data", {})
    ts = event.get("timestamp", now_iso())

    # Session start
    if etype == "session_start":
        project = data.get("project", session_id)
        session = SessionState(id=session_id, project=project, started=ts, active=True)
        session.agents["main"] = AgentState(
            id="main", name="Lead", status="working",
            desk_index=0, spawn_time=ts, last_activity=ts,
        )
        sessions[session_id] = session
        current_session_id = session_id
        _next_desk_index = 1
        cleanup_old_sessions()
        return _make_event_payload(session, ts, etype, agent_id, parent_agent_id,
                                   f"Session started: {project}")

    # Ensure session exists
    session = sessions.get(session_id)
    if not session:
        session = SessionState(id=session_id, project=session_id, started=ts, active=True)
        session.agents["main"] = AgentState(
            id="main", name="Lead", status="working",
            desk_index=0, spawn_time=ts, last_activity=ts,
        )
        sessions[session_id] = session
        current_session_id = session_id
        _next_desk_index = 1

    # Try to infer project name from file paths if still using UUID
    if session.project == session_id and etype == "tool_use":
        summary = data.get("tool_input_summary", "")
        project = _infer_project_from_path(summary)
        if project:
            session.project = project

    if etype == "agent_spawn":
        desc = data.get("description", "Agent")
        agent_name = data.get("name", "") or _extract_agent_name(desc)
        # Prefer explicit name (from Task tool's name param) for the key
        spawn_key = agent_name.lower().replace(" ", "-") if agent_name and agent_name != "Agent" else f"spawn-{session.event_seq}"
        agent = AgentState(
            id=spawn_key, name=agent_name, status="spawning",
            desk_index=assign_desk_index(), parent_id=agent_id,
            spawn_time=ts, last_activity=ts,
        )
        session.agents[spawn_key] = agent
        return _make_event_payload(session, ts, etype, spawn_key, agent_id,
                                   f"{agent_name} joined")

    if etype == "agent_start":
        # Merge with existing spawn entry if found, or create new
        agent_type = data.get("agent_type", "")
        desc = data.get("description", agent_id)
        # Try to find matching spawn entry by name
        merged = False
        for key, existing in list(session.agents.items()):
            if existing.status == "spawning" and (
                existing.name.lower().replace(" ", "-") == agent_id.lower() or
                existing.name.lower() == desc.lower()
            ):
                # Merge: re-key under the actual agent_id
                existing.id = agent_id
                existing.status = "working"
                existing.last_activity = ts
                if key != agent_id:
                    session.agents[agent_id] = existing
                    del session.agents[key]
                merged = True
                break
        if not merged:
            session.agents[agent_id] = AgentState(
                id=agent_id, name=desc or agent_id, status="working",
                desk_index=assign_desk_index(), parent_id=parent_agent_id,
                spawn_time=ts, last_activity=ts,
            )
        return _make_event_payload(session, ts, etype, agent_id, parent_agent_id,
                                   f"{desc or agent_id} started")

    if etype == "agent_stop":
        agent = session.agents.get(agent_id)
        if agent:
            agent.status = "completed"
            agent.last_activity = ts
            return _make_event_payload(session, ts, etype, agent_id, parent_agent_id,
                                       f"{agent.name} completed")
        return _make_event_payload(session, ts, etype, agent_id, parent_agent_id,
                                   f"Agent {agent_id} stopped")

    if etype == "tool_use":
        agent = session.agents.get(agent_id)
        if not agent:
            agent = AgentState(
                id=agent_id, name=agent_id, status="working",
                desk_index=assign_desk_index(), spawn_time=ts, last_activity=ts,
            )
            session.agents[agent_id] = agent

        tool_name = data.get("tool_name", "")
        tool_summary = data.get("tool_input_summary", "")
        is_post = data.get("phase") == "post"

        if is_post:
            agent.tool_count += 1
            agent.last_activity = ts
            success = data.get("success", True)
            summary = f"{agent.name}: {tool_name} {'failed' if not success else 'done'}"
        else:
            agent.current_tool = tool_name
            agent.status = "working"
            agent.last_activity = ts
            summary = f"{agent.name}: {tool_name}"
            if tool_summary:
                summary += f" {tool_summary}"

        return _make_event_payload(session, ts, etype, agent_id, parent_agent_id, summary)

    if etype == "agent_message":
        sender = data.get("sender", "?")
        recipient = data.get("recipient", "?")
        msg_summary = data.get("message_summary", "")
        msg = MessageEvent(timestamp=ts, sender=sender, recipient=recipient, summary=msg_summary)
        session.messages.append(msg)
        if len(session.messages) > MAX_MESSAGES:
            session.messages = session.messages[-MAX_MESSAGES:]
        return _make_event_payload(session, ts, etype, agent_id, parent_agent_id,
                                   f'{sender} -> {recipient}: "{msg_summary}"')

    if etype == "task_update":
        task_id = data.get("task_id", "")
        task_status = data.get("task_status", "")
        task_owner = data.get("task_owner", "")
        task_subject = data.get("task_subject", "")

        existing = None
        for t in session.tasks:
            if t.id == task_id:
                existing = t
                break

        if existing:
            if task_status:
                existing.status = task_status
            if task_owner:
                existing.owner = task_owner
            if task_subject:
                existing.subject = task_subject
        else:
            session.tasks.append(TaskState(
                id=task_id, subject=task_subject or f"Task {task_id}",
                status=task_status or "pending", owner=task_owner,
            ))

        subj = existing.subject if existing else (task_subject or task_id)
        owner_str = f" ({task_owner})" if task_owner else ""
        payload = _make_event_payload(session, ts, etype, agent_id, parent_agent_id,
                                   f'Task "{subj}" -> {task_status or "updated"}{owner_str}')
        payload["task_data"] = {"id": task_id, "subject": subj, "status": task_status or "pending", "owner": task_owner}
        return payload

    if etype == "session_stop":
        session.active = False
        _persist_session(session, ts)
        return _make_event_payload(session, ts, etype, agent_id, parent_agent_id,
                                   "Session ended")

    if etype == "user_prompt":
        prompt = data.get("prompt", "")[:100]
        return _make_event_payload(session, ts, etype, agent_id, parent_agent_id,
                                   f"User: {prompt}")

    return _make_event_payload(session, ts, etype, agent_id, parent_agent_id,
                               f"{etype}: {json.dumps(data)[:80]}")


def _make_event_payload(session: SessionState, ts: str, etype: str,
                        agent_id: str, parent_agent_id: Optional[str],
                        summary: str) -> dict:
    session.event_seq += 1
    payload = {
        "timestamp": ts, "type": etype, "seq": session.event_seq,
        "agent_id": agent_id, "parent_agent_id": parent_agent_id,
        "summary": summary,
    }
    session.events.append(payload)
    if len(session.events) > MAX_EVENTS:
        session.events = session.events[-MAX_EVENTS:]
    return payload


def _infer_project_from_path(path: str) -> Optional[str]:
    """Try to extract project name from a file path like /home/user/Projects/foo/..."""
    if not path:
        return None
    parts = path.split("/")
    for i, p in enumerate(parts):
        if p == "Projects" and i + 1 < len(parts) and parts[i + 1]:
            return parts[i + 1]
    return None


def _extract_agent_name(description: str) -> str:
    if not description:
        return "Agent"
    words = description.strip().split()
    if len(words) <= 2:
        return description.strip()
    return " ".join(words[:2])


def _persist_session(session: SessionState, ended_ts: str):
    try:
        HISTORY_PATH.parent.mkdir(parents=True, exist_ok=True)
        summary = {
            "id": session.id, "project": session.project,
            "started": session.started, "ended": ended_ts,
            "agent_count": len(session.agents), "task_count": len(session.tasks),
            "events_count": len(session.events),
        }
        with open(HISTORY_PATH, "a") as f:
            f.write(json.dumps(summary) + "\n")
    except Exception:
        pass


def build_sessions_list() -> dict:
    return {
        "type": "sessions",
        "sessions": [
            {"id": s.id, "project": s.project, "active": s.active}
            for s in sessions.values()
        ],
    }


def build_state_snapshot(session_id: str = None) -> dict:
    if session_id and session_id in sessions:
        session = sessions[session_id]
    else:
        session = get_current_session()
    if not session:
        return {"type": "state", "session": None}

    return {
        "type": "state",
        "session": {
            "id": session.id,
            "project": session.project,
            "active": session.active,
            "agents": {
                aid: {
                    "name": a.name, "status": a.status,
                    "current_tool": a.current_tool or None,
                    "tool_count": a.tool_count, "desk_index": a.desk_index,
                    "parent_id": a.parent_id,
                }
                for aid, a in session.agents.items()
            },
            "tasks": [
                {"id": t.id, "subject": t.subject, "status": t.status, "owner": t.owner}
                for t in session.tasks
            ],
            "messages": [
                {"timestamp": m.timestamp, "sender": m.sender,
                 "recipient": m.recipient, "summary": m.summary}
                for m in session.messages[-MAX_MESSAGES:]
            ],
            "events": session.events[-100:],
        },
    }


# ─── WebSocket Handler ────────────────────────────────────────────────────────

async def ws_handler(websocket):
    ws_clients.add(websocket)
    try:
        # Send current state + session list on connect
        await websocket.send(json.dumps(build_state_snapshot()))
        await websocket.send(json.dumps(build_sessions_list()))
        async for message in websocket:
            try:
                msg = json.loads(message)
                if msg.get("type") == "refresh":
                    await websocket.send(json.dumps(build_state_snapshot()))
                elif msg.get("type") == "switch":
                    sid = msg.get("session_id", "")
                    await websocket.send(json.dumps(build_state_snapshot(sid)))
                elif msg.get("type") == "demo":
                    # Launch demo scenario and tell client the session ID
                    demo_sid = f"demo-{int(time.time())}"
                    asyncio.get_event_loop().create_task(run_demo_scenario(demo_sid))
                    await websocket.send(json.dumps({"type": "demo_started", "session_id": demo_sid}))
                # (chat handler removed — Ziggy is visualization-only)
            except (json.JSONDecodeError, KeyError):
                pass
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        ws_clients.discard(websocket)


async def broadcast_event(event_payload: dict, session_id: str = None):
    if not ws_clients:
        return
    msg = json.dumps({"type": "event", "event": event_payload, "session_id": session_id or current_session_id})
    dead = set()
    for ws in ws_clients.copy():
        try:
            await ws.send(msg)
        except websockets.exceptions.ConnectionClosed:
            dead.add(ws)
    for d in dead:
        ws_clients.discard(d)


async def broadcast_sessions():
    if not ws_clients:
        return
    msg = json.dumps(build_sessions_list())
    dead = set()
    for ws in ws_clients.copy():
        try:
            await ws.send(msg)
        except websockets.exceptions.ConnectionClosed:
            dead.add(ws)
    for d in dead:
        ws_clients.discard(d)


# ─── HTTP GET routes (via websockets process_request) ─────────────────────────

def _http_response(status_code: int, body: str, content_type: str = "text/plain") -> Response:
    """Build a proper websockets Response for HTTP."""
    encoded = body.encode("utf-8") if isinstance(body, str) else body
    headers = Headers([
        ("Date", email.utils.formatdate(usegmt=True)),
        ("Connection", "close"),
        ("Content-Length", str(len(encoded))),
        ("Content-Type", content_type),
    ])
    phrase = HTTPStatus(status_code).phrase
    return Response(status_code, phrase, headers, encoded)


def process_http_request(connection, request):
    """Handle GET HTTP routes. Return None for WebSocket upgrade at /ws."""

    # WebSocket upgrade — let it through
    if request.path == "/ws":
        origin = request.headers.get("Origin", "")
        if origin and not _is_localhost_origin(origin):
            return connection.respond(HTTPStatus.FORBIDDEN, "Forbidden")
        return None

    # GET / — Dashboard HTML
    if request.path in ("/", "/index.html"):
        return _http_response(200, HTML_TEMPLATE, "text/html; charset=utf-8")

    # GET /api/state
    if request.path == "/api/state":
        return _http_response(200, json.dumps(build_state_snapshot()), "application/json")

    # GET /api/sessions
    if request.path == "/api/sessions":
        session_list = [
            {"id": s.id, "project": s.project, "active": s.active,
             "started": s.started, "agents": len(s.agents), "tasks": len(s.tasks)}
            for s in sessions.values()
        ]
        return _http_response(200, json.dumps(session_list), "application/json")

    # GET /api/demo — Launch a timed demo scenario
    if request.path == "/api/demo":
        demo_sid = f"demo-{int(time.time())}"
        asyncio.get_event_loop().create_task(run_demo_scenario(demo_sid))
        return _http_response(200, json.dumps({"ok": True, "session_id": demo_sid}), "application/json")

    return _http_response(404, "Not Found")


async def run_demo_scenario(sid: str = None):
    """Fire a realistic multi-agent build demo with timed delays."""
    if not sid:
        sid = f"demo-{int(time.time())}"
    ts_base = datetime.now(timezone.utc)
    seq = 0

    def ts(offset_s=0):
        return (ts_base + __import__('datetime').timedelta(seconds=offset_s)).isoformat()

    async def fire(etype, data, agent="main", delay=0):
        nonlocal seq
        if delay > 0:
            await asyncio.sleep(delay)
        event = {
            "session_id": sid, "type": etype,
            "agent_id": agent, "parent_agent_id": None,
            "data": data, "timestamp": now_iso(), "seq": seq,
        }
        seq += 1
        payload = process_event(event)
        if payload:
            await broadcast_event(payload, sid)
            if etype == "session_start":
                await broadcast_sessions()

    async def write_file(fname, agent, delay=0.8):
        await fire("tool_use", {"tool_name": "Write", "tool_input_summary": fname, "phase": "pre", "tool_use_id": f"w-{fname}"}, agent, delay)
        await fire("tool_use", {"tool_name": "Write", "tool_input_summary": fname, "phase": "post", "success": True, "tool_use_id": f"w-{fname}"}, agent, 0.6)

    async def edit_file(fname, agent, delay=0.5):
        await fire("tool_use", {"tool_name": "Edit", "tool_input_summary": fname, "phase": "pre", "tool_use_id": f"e-{fname}-{seq}"}, agent, delay)
        await fire("tool_use", {"tool_name": "Edit", "tool_input_summary": fname, "phase": "post", "success": True, "tool_use_id": f"e-{fname}-{seq}"}, agent, 0.4)

    async def run_cmd(cmd, agent, success=True, delay=0.5):
        await fire("tool_use", {"tool_name": "Bash", "tool_input_summary": cmd, "phase": "pre", "tool_use_id": f"b-{seq}"}, agent, delay)
        await fire("tool_use", {"tool_name": "Bash", "tool_input_summary": cmd, "phase": "post", "success": success, "tool_use_id": f"b-{seq}"}, agent, 1.0 if "test" in cmd else 0.5)

    # --- Act 1: Project kickoff ---
    await fire("session_start", {"project": "habit-tracker"})
    await fire("user_prompt", {"prompt": "Build a habit tracker app with streaks, reminders, and a beautiful dashboard"}, delay=0.3)

    # Spawn agents with staggered timing
    for name, desc in [
        ("architect", "Design system architecture and project structure"),
        ("backend-dev", "Build the FastAPI backend with database models"),
        ("frontend-dev", "Create the React dashboard with charts"),
        ("qa-tester", "Write comprehensive tests and validate quality"),
    ]:
        await fire("agent_spawn", {"tool_name": "Task", "name": name, "description": desc, "tool_input_summary": desc}, delay=0.6)
        await fire("agent_start", {"agent_type": name, "description": name}, agent=name, delay=0.2)

    # --- Act 2: Planning & Foundation ---
    await fire("task_update", {"tool_name": "TaskUpdate", "task_id": "1", "task_status": "in_progress", "task_owner": "architect", "task_subject": "Design system architecture"}, agent="architect", delay=0.5)
    await fire("task_update", {"tool_name": "TaskUpdate", "task_id": "2", "task_status": "in_progress", "task_owner": "backend-dev", "task_subject": "Build FastAPI backend"}, agent="backend-dev", delay=0.2)
    await fire("task_update", {"tool_name": "TaskUpdate", "task_id": "3", "task_status": "in_progress", "task_owner": "frontend-dev", "task_subject": "Create React dashboard"}, agent="frontend-dev", delay=0.2)
    await fire("task_update", {"tool_name": "TaskUpdate", "task_id": "4", "task_status": "in_progress", "task_owner": "qa-tester", "task_subject": "Write tests & QA"}, agent="qa-tester", delay=0.2)

    # Architect lays foundation
    await write_file("package.json", "architect", 0.8)
    await write_file("tsconfig.json", "architect")
    await write_file("docker-compose.yml", "architect")
    await write_file("requirements.txt", "architect")

    await fire("agent_message", {"tool_name": "SendMessage", "sender": "architect", "recipient": "backend-dev", "message_summary": "Schema designed. Models: User, Habit, HabitLog, Reminder"}, agent="architect", delay=0.5)
    await fire("task_update", {"tool_name": "TaskUpdate", "task_id": "1", "task_status": "completed", "task_owner": "architect"}, agent="architect", delay=0.3)

    # --- Act 3: Backend construction ---
    await write_file("models.py", "backend-dev", 1.0)
    await write_file("database.py", "backend-dev")
    await write_file("auth.py", "backend-dev")

    await fire("agent_message", {"tool_name": "SendMessage", "sender": "architect", "recipient": "frontend-dev", "message_summary": "API endpoints: GET/POST /habits, GET /streaks, POST /log"}, agent="architect", delay=0.4)

    await write_file("routes.py", "backend-dev", 1.0)
    await write_file("habits_api.py", "backend-dev")
    await write_file("streaks.py", "backend-dev")

    # --- Act 4: Frontend in parallel ---
    await write_file("App.tsx", "frontend-dev", 0.8)
    await write_file("HabitCard.tsx", "frontend-dev")
    await write_file("StreakChart.tsx", "frontend-dev")
    await write_file("Dashboard.tsx", "frontend-dev")
    await write_file("ReminderList.tsx", "frontend-dev")
    await write_file("theme.css", "frontend-dev")

    await fire("task_update", {"tool_name": "TaskUpdate", "task_id": "2", "task_status": "completed", "task_owner": "backend-dev"}, agent="backend-dev", delay=0.5)

    # --- Act 5: Testing (with a failure!) ---
    await write_file("test_habits.py", "qa-tester", 0.8)
    await write_file("test_streaks.py", "qa-tester")
    await write_file("test_auth.py", "qa-tester")

    # Run tests - FAIL
    await run_cmd("pytest test_habits.py -v", "qa-tester", success=False, delay=0.8)

    # QA reports the bug
    await fire("agent_message", {"tool_name": "SendMessage", "sender": "qa-tester", "recipient": "backend-dev", "message_summary": "Bug: streak calculation off-by-one on timezone boundary"}, agent="qa-tester", delay=0.5)

    # Backend fixes it
    await edit_file("streaks.py", "backend-dev", 1.0)
    await edit_file("routes.py", "backend-dev", 0.5)

    # Tests pass now
    await run_cmd("pytest -v", "qa-tester", success=True, delay=1.0)

    await fire("agent_message", {"tool_name": "SendMessage", "sender": "qa-tester", "recipient": "backend-dev", "message_summary": "All 12 tests passing. Nice fix!"}, agent="qa-tester", delay=0.5)

    # --- Act 6: Polish and complete ---
    await edit_file("Dashboard.tsx", "frontend-dev", 0.6)
    await edit_file("theme.css", "frontend-dev", 0.4)

    await fire("task_update", {"tool_name": "TaskUpdate", "task_id": "3", "task_status": "completed", "task_owner": "frontend-dev"}, agent="frontend-dev", delay=0.5)
    await fire("task_update", {"tool_name": "TaskUpdate", "task_id": "4", "task_status": "completed", "task_owner": "qa-tester"}, agent="qa-tester", delay=0.8)

    # --- Wrap up: stop all agents ---
    for name in ["architect", "backend-dev", "frontend-dev", "qa-tester"]:
        await fire("agent_stop", {}, agent=name, delay=0.3)


def _is_localhost_origin(origin: str) -> bool:
    origin = origin.lower()
    return any(h in origin for h in ("localhost", "127.0.0.1", "[::1]"))


# ─── POST /api/event handler (raw asyncio TCP on EVENT_PORT) ─────────────────

async def handle_event_connection(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    """Handle a TCP connection on the event port. Expects POST /api/event."""
    try:
        # Read request line
        request_line = await asyncio.wait_for(reader.readline(), timeout=5.0)
        if not request_line:
            writer.close()
            return

        # Parse method and path
        parts = request_line.decode("utf-8", errors="replace").strip().split(" ")
        if len(parts) < 2:
            _send_http_error(writer, 400, "Bad Request")
            return

        method, path = parts[0], parts[1]

        # Read headers
        content_length = 0
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=5.0)
            if line in (b"\r\n", b"\n", b""):
                break
            header = line.decode("utf-8", errors="replace").strip()
            if header.lower().startswith("content-length:"):
                content_length = int(header.split(":", 1)[1].strip())

        # Only handle POST /api/event
        if method != "POST" or path != "/api/event":
            _send_http_error(writer, 404, "Not Found")
            return

        # Read body
        body = b""
        if content_length > 0:
            body = await asyncio.wait_for(reader.readexactly(content_length), timeout=5.0)

        # Process event
        try:
            event_data = json.loads(body)
            evt_sid = event_data.get("session_id", "")
            event_payload = process_event(event_data)
            if event_payload:
                await broadcast_event(event_payload, evt_sid)
                # Broadcast updated session list on session start/stop
                if event_data.get("type") in ("session_start", "session_stop"):
                    await broadcast_sessions()
            response_body = b'{"ok":true}'
            writer.write(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: application/json\r\n"
                b"Content-Length: " + str(len(response_body)).encode() + b"\r\n"
                b"Connection: close\r\n"
                b"\r\n" + response_body
            )
        except json.JSONDecodeError:
            _send_http_error(writer, 400, '{"error":"invalid json"}', "application/json")
        except Exception as e:
            _send_http_error(writer, 500, json.dumps({"error": str(e)}), "application/json")

        await writer.drain()
    except (asyncio.TimeoutError, ConnectionResetError, BrokenPipeError):
        pass
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


def _send_http_error(writer, status: int, body: str, content_type: str = "text/plain"):
    phrase = HTTPStatus(status).phrase
    encoded = body.encode("utf-8")
    writer.write(
        f"HTTP/1.1 {status} {phrase}\r\n".encode()
        + f"Content-Type: {content_type}\r\n".encode()
        + f"Content-Length: {len(encoded)}\r\n".encode()
        + b"Connection: close\r\n"
        + b"\r\n"
        + encoded
    )


# ─── Embedded HTML Dashboard ──────────────────────────────────────────────────

HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Ziggy</title>
<style>
:root {
    --bg: #1a1b26;
    --bg-deep: #16161e;
    --surface: #24283b;
    --surface-hover: #292e42;
    --border: #414868;
    --blue-dim: rgba(122,162,247,0.2);
    --text: #a9b1d6;
    --text-dim: #565f89;
    --blue: #7aa2f7;
    --green: #9ece6a;
    --yellow: #e0af68;
    --red: #f7768e;
    --purple: #bb9af7;
    --cyan: #7dcfff;
    --orange: #ff9e64;
}
* { box-sizing: border-box; margin: 0; padding: 0; }
html, body {
    height: 100vh;
    max-height: 100vh;
    overflow: hidden;
}
body {
    font-family: 'JetBrains Mono', 'Fira Code', 'Cascadia Code', monospace;
    background: linear-gradient(180deg, var(--bg) 0%, var(--bg-deep) 100%);
    color: var(--text);
    display: flex;
    flex-direction: column;
}
header {
    background: var(--surface);
    border-bottom: 1px solid var(--border);
    padding: 8px 20px;
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-shrink: 0;
}
header h1 { font-size: 0.9em; letter-spacing: 3px; color: var(--blue); }
.header-right { display: flex; align-items: center; gap: 12px; }
#project-tabs { display: flex; gap: 0; }
.project-tab {
    padding: 4px 12px; font-size: 0.7em; font-family: inherit;
    color: var(--text-dim); background: transparent;
    border: 1px solid var(--border); border-right: none;
    cursor: pointer; letter-spacing: 1px; transition: all 0.2s ease;
}
.project-tab:first-child { border-radius: 4px 0 0 4px; }
.project-tab:last-child { border-radius: 0 4px 4px 0; border-right: 1px solid var(--border); }
.project-tab:only-child { border-radius: 4px; border-right: 1px solid var(--border); }
.project-tab.active { color: var(--blue); background: rgba(122,162,247,0.1); border-color: var(--blue); }
.project-tab .tab-dot {
    display: inline-block; width: 6px; height: 6px;
    border-radius: 50%; margin-right: 6px;
}
.project-tab.active .tab-dot { background: var(--green); }
.project-tab:not(.active) .tab-dot { background: var(--text-dim); }
.mode-toggle {
    display: flex; gap: 0;
}
.mode-btn {
    padding: 4px 10px; font-size: 0.68em; font-family: inherit;
    color: var(--text-dim); background: transparent;
    border: 1px solid var(--border); cursor: pointer; letter-spacing: 1px;
}
.mode-btn:first-child { border-radius: 4px 0 0 4px; }
.mode-btn:last-child { border-radius: 0 4px 4px 0; border-left: none; }
.mode-btn.active { color: var(--green); background: rgba(158,206,106,0.1); border-color: var(--green); }
#connection-status {
    width: 8px; height: 8px; border-radius: 50%;
    background: var(--red); display: inline-block;
}
#connection-status.connected { background: var(--green); }

/* === TEXT MODE === */
.text-view {
    display: grid; grid-template-columns: 320px 1fr;
    flex: 1; min-height: 0;
}
@media (max-width: 768px) {
    .text-view { grid-template-columns: 1fr; grid-template-rows: auto 1fr; }
}
.left-panel { border-right: 1px solid var(--border); overflow-y: auto; padding: 16px; }
@media (max-width: 768px) {
    .left-panel { border-right: none; border-bottom: 1px solid var(--border); max-height: 40vh; }
}
.section-title {
    font-size: 0.7em; letter-spacing: 2px; color: var(--text-dim);
    text-transform: uppercase; margin-bottom: 8px; margin-top: 16px;
}
.section-title:first-child { margin-top: 0; }
.task-list, .agent-list { list-style: none; }
.task-item, .agent-item {
    padding: 6px 8px; border-radius: 4px; font-size: 0.82em;
    margin-bottom: 4px; display: flex; align-items: center; gap: 8px;
}
.task-icon { width: 16px; text-align: center; flex-shrink: 0; }
.task-pending .task-icon { color: var(--text-dim); }
.task-in_progress .task-icon { color: var(--yellow); }
.task-completed .task-icon { color: var(--green); }
.task-subject { flex: 1; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.task-owner { font-size: 0.75em; color: var(--text-dim); flex-shrink: 0; }
.agent-dot { width: 8px; height: 8px; border-radius: 50%; flex-shrink: 0; }
.agent-working .agent-dot { background: var(--blue); }
.agent-spawning .agent-dot { background: var(--yellow); }
.agent-idle .agent-dot { background: var(--text-dim); }
.agent-completed .agent-dot { background: var(--green); }
.agent-error .agent-dot { background: var(--red); }
.agent-name { flex: 1; }
.agent-status { font-size: 0.75em; color: var(--text-dim); }
.agent-tool {
    font-size: 0.7em; color: var(--blue);
    background: rgba(122,162,247,0.1); padding: 1px 6px; border-radius: 3px;
}
.right-panel { display: flex; flex-direction: column; overflow: hidden; }
.event-header {
    padding: 12px 16px; border-bottom: 1px solid var(--border);
    font-size: 0.7em; letter-spacing: 2px; color: var(--text-dim);
    text-transform: uppercase; flex-shrink: 0;
}
#event-log { flex: 1; overflow-y: auto; padding: 8px 16px; font-size: 0.78em; line-height: 1.6; }
.event-line { padding: 2px 0; white-space: pre-wrap; word-break: break-word; }
.event-time { color: var(--text-dim); }
.event-tool_use { color: var(--text); }
.event-agent_message { color: var(--purple); font-style: italic; }
.event-task_update { color: var(--yellow); }
.event-agent_spawn, .event-agent_stop { color: var(--green); }
.event-session_start { color: var(--blue); }
.event-session_stop { color: var(--red); }
.event-user_prompt { color: var(--text-dim); font-style: italic; }
.empty-state {
    color: var(--text-dim); text-align: center; padding: 40px 20px;
    font-style: italic; font-size: 0.85em;
}

/* === BUILDER MODE === */
.builder-view {
    display: none; flex: 1; min-height: 0;
    flex-direction: column; overflow: hidden; position: relative;
}
.builder-view.active { display: flex; }
.text-view.active { display: grid; }
.text-view:not(.active) { display: none; }

/* Status bar */
.builder-status {
    padding: 10px 20px; background: var(--surface);
    border-bottom: 1px solid var(--border);
    display: flex; align-items: center; gap: 16px; flex-shrink: 0;
}
.activity-ring {
    width: 28px; height: 28px; border-radius: 50%; flex-shrink: 0;
    background: conic-gradient(var(--blue) var(--active-pct, 0deg), var(--border) 0);
    display: flex; align-items: center; justify-content: center;
    transition: background 0.5s ease;
}
.activity-ring-inner {
    width: 20px; height: 20px; border-radius: 50%; background: var(--surface);
}
.builder-project { font-size: 0.95em; color: var(--text); font-weight: bold; }
.builder-stats { font-size: 0.75em; color: var(--text-dim); margin-left: auto; display: flex; gap: 16px; }
.builder-stats span { display: flex; align-items: center; gap: 4px; }
.builder-clock { font-size: 0.75em; color: var(--text-dim); font-variant-numeric: tabular-nums; }

/* Canvas area */
.builder-canvas-wrap { flex: 1; position: relative; overflow: hidden; display: flex; }
.builder-canvas-wrap canvas { display: block; flex: 1; }

/* HUD Panels (overlay on canvas) */
.hud-panel {
    width: 290px; flex-shrink: 0;
    background: rgba(26,27,38,0.94); border-color: var(--border);
    overflow-y: auto; font-size: 0.88em; color: var(--text-dim);
    scrollbar-width: thin; scrollbar-color: var(--border) transparent;
    display: flex; flex-direction: column;
}
.hud-panel::-webkit-scrollbar { width: 4px; }
.hud-panel::-webkit-scrollbar-thumb { background: var(--border); border-radius: 2px; }
.hud-left { border-right: 1px solid var(--border); }
.hud-right { border-left: 1px solid var(--border); }

/* HUD Tabs (right panel) */
.hud-tabs {
    display: flex; border-bottom: 1px solid var(--border); flex-shrink: 0;
}
.hud-tab {
    flex: 1; padding: 8px 4px; background: none; border: none;
    color: var(--text-dim); cursor: pointer; font-size: 0.78em;
    font-family: 'JetBrains Mono', monospace; text-transform: uppercase;
    letter-spacing: 0.05em; transition: all 0.2s; border-bottom: 2px solid transparent;
}
.hud-tab:hover { color: var(--text); background: rgba(122,162,247,0.05); }
.hud-tab.active { color: var(--blue); border-bottom-color: var(--blue); }
.hud-tab-content { display: none; flex: 1; overflow-y: auto; }
.hud-tab-content.active { display: flex; flex-direction: column; }

.hud-section { padding: 14px 16px; border-bottom: 1px solid rgba(65,72,104,0.3); }
.hud-title {
    font-size: 0.8em; text-transform: uppercase; letter-spacing: 0.1em;
    color: var(--text-dim); margin-bottom: 10px; font-weight: bold;
}
.hud-prompt {
    color: var(--blue); font-size: 1.05em; line-height: 1.5;
    padding: 10px 12px; background: rgba(122,162,247,0.08);
    border-left: 3px solid var(--blue); border-radius: 3px;
}
.hud-agent-row {
    display: flex; align-items: center; gap: 10px;
    padding: 5px 0; font-size: 1.05em;
}
.hud-agent-dot {
    width: 9px; height: 9px; border-radius: 50%; flex-shrink: 0;
}
.hud-agent-name { flex: 1; color: var(--text); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; font-size: 1em; }
.hud-agent-status { font-size: 0.92em; }
.hud-agent-status.working { color: var(--yellow); }
.hud-agent-status.completed { color: var(--green); }
.hud-agent-status.spawning { color: var(--text-dim); }

.hud-file-row {
    display: flex; align-items: center; gap: 8px;
    padding: 4px 0; font-size: 1em; color: var(--text-dim);
}
.hud-file-icon { font-size: 1.05em; }
.hud-file-name { flex: 1; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: var(--text); }

.hud-event-row {
    padding: 4px 0; font-size: 0.95em; line-height: 1.5;
    border-bottom: 1px solid rgba(65,72,104,0.15);
}
.hud-event-time { color: var(--text-dim); font-size: 0.88em; }
.hud-event-agent { color: var(--purple); }
.hud-event-tool { color: var(--cyan); }
.hud-event-detail { color: var(--text); }

/* Full log (text mode style inside builder) */
.hud-log-entry {
    padding: 3px 0; font-size: 0.9em; line-height: 1.4;
    border-bottom: 1px solid rgba(65,72,104,0.1);
    color: var(--text);
}
.hud-log-entry .log-time { color: var(--text-dim); margin-right: 6px; }
.hud-log-entry.log-tool_use { color: var(--cyan); }
.hud-log-entry.log-agent_message { color: var(--purple); }
.hud-log-entry.log-task_update { color: var(--yellow); }
.hud-log-entry.log-session_start { color: var(--blue); }
.hud-log-entry.log-user_prompt { color: var(--green); }

.hud-stat-row {
    display: flex; justify-content: space-between; padding: 4px 0; font-size: 1em;
}
.hud-stat-label { color: var(--text-dim); }
.hud-stat-value { color: var(--text); font-weight: bold; font-size: 1.1em; }

/* Toolbar bar */
.builder-toolbar {
    padding: 8px 16px; background: linear-gradient(180deg, rgba(26,27,38,0.95), rgba(36,40,59,0.98));
    border-top: 1px solid var(--blue-dim); display: flex; gap: 10px; flex-shrink: 0;
    align-items: center;
}
.toolbar-btn {
    background: var(--surface); border: 1px solid var(--border); color: var(--text);
    border-radius: 8px; padding: 8px 14px; cursor: pointer;
    font-family: 'JetBrains Mono', monospace; font-size: 0.8em; font-weight: bold;
    letter-spacing: 0.04em; transition: all 0.2s; white-space: nowrap;
}
.toolbar-btn:hover {
    background: var(--surfaceHi); border-color: var(--blue); color: var(--blue);
    transform: translateY(-1px); box-shadow: 0 2px 8px rgba(122,162,247,0.2);
}
.toolbar-btn-accent {
    background: linear-gradient(135deg, var(--purple), #7040c0); color: var(--bg);
    border-color: var(--purple); box-shadow: 0 2px 8px rgba(187,154,247,0.25);
}
.toolbar-btn-accent:hover {
    background: linear-gradient(135deg, #9b7ae0, #8050d0); color: var(--bg);
    border-color: var(--purple); box-shadow: 0 4px 12px rgba(187,154,247,0.35);
}
.toolbar-btn-active {
    background: var(--blue) !important; color: var(--bg) !important;
    border-color: var(--blue) !important;
}
.hud-right.collapsed { width: 0; min-width: 0; overflow: hidden; border: none; padding: 0; }

/* Task bar at bottom */
.builder-tasks {
    padding: 10px 20px; background: var(--surface);
    border-top: 1px solid var(--border); flex-shrink: 0;
    display: flex; gap: 10px; overflow-x: auto; font-size: 0.72em;
}
.builder-task {
    padding: 4px 12px; border-radius: 6px; white-space: nowrap;
    border: 1px solid var(--border); transition: all 0.3s ease;
    position: relative; overflow: hidden;
}
.builder-task.pending { color: var(--text-dim); }
.builder-task.in_progress { color: var(--yellow); border-color: var(--yellow); }
.builder-task.completed { color: var(--green); border-color: var(--green); }
.builder-task.just-completed { animation: taskComplete 0.6s ease; }
@keyframes taskComplete {
    0% { transform: scale(1); }
    30% { transform: scale(1.08); box-shadow: 0 0 12px rgba(158,206,106,0.4); }
    100% { transform: scale(1); }
}
.builder-task.in_progress::after {
    content: ''; position: absolute; bottom: 0; left: 0; height: 2px;
    background: var(--yellow); animation: taskProgress 8s linear infinite;
}
@keyframes taskProgress {
    0% { width: 0%; } 50% { width: 100%; } 51% { width: 0%; } 100% { width: 0%; }
}
@keyframes agentPulse {
    0% { background: transparent; }
    20% { background: rgba(125,207,255,0.08); }
    100% { background: transparent; }
}
@media (prefers-reduced-motion: reduce) {
    *, *::before, *::after {
        animation-duration: 0.01ms !important;
        transition-duration: 0.01ms !important;
    }
}
@media (max-width: 768px) {
    .mode-toggle { display: none; }
}
</style>
</head>
<body>

<header>
    <div><h1>ZIGGY</h1></div>
    <div class="header-right">
        <div class="mode-toggle">
            <button class="mode-btn active" data-mode="text">TEXT</button>
            <button class="mode-btn" data-mode="builder">BUILDER</button>
        </div>
        <button id="sound-toggle" title="Toggle sound" style="background:none;border:1px solid var(--border);color:var(--text-dim);border-radius:6px;padding:4px 8px;cursor:pointer;font-size:0.8em;font-family:monospace;">SFX ON</button>
        <div id="project-tabs"></div>
        <span id="connection-status" title="Disconnected"></span>
    </div>
</header>

<!-- TEXT MODE -->
<div class="text-view active" id="text-view">
    <div class="left-panel">
        <div class="section-title">Tasks</div>
        <ul class="task-list" id="task-list">
            <li class="empty-state">No tasks</li>
        </ul>
        <div class="section-title">Agents</div>
        <ul class="agent-list" id="agent-list">
            <li class="empty-state">No agents</li>
        </ul>
    </div>
    <div class="right-panel">
        <div class="event-header">Event Log</div>
        <div id="event-log">
            <div class="empty-state">Waiting for events...</div>
        </div>
    </div>
</div>

<!-- BUILDER MODE -->
<div class="builder-view" id="builder-view">
    <div class="builder-status">
        <div class="activity-ring"><div class="activity-ring-inner"></div></div>
        <span class="builder-project" id="builder-project">No session</span>
        <span class="builder-clock" id="builder-clock"></span>
        <div class="builder-stats">
            <span id="builder-agent-count">0 agents</span>
            <span id="builder-event-count">0 events</span>
        </div>
    </div>
    <div class="builder-canvas-wrap" id="builder-canvas-wrap">
        <div class="hud-panel hud-left" id="hud-left">
            <div class="hud-section">
                <div class="hud-title">Mission</div>
                <div class="hud-prompt" id="hud-prompt">Waiting for prompt...</div>
            </div>
            <div class="hud-section">
                <div class="hud-title">Team</div>
                <div id="hud-agents"></div>
            </div>
            <div class="hud-section">
                <div class="hud-title">Tasks</div>
                <div id="hud-tasks"><span style="color:var(--text-dim)">No tasks yet</span></div>
            </div>
            <div class="hud-section">
                <div class="hud-title">Stats</div>
                <div id="hud-stats"></div>
            </div>
        </div>
        <canvas id="builder-canvas"></canvas>
        <div class="hud-panel hud-right" id="hud-right">
            <div class="hud-tabs">
                <button class="hud-tab active" data-tab="files">Files</button>
                <button class="hud-tab" data-tab="activity">Activity</button>
                <button class="hud-tab" data-tab="log">Full Log</button>
            </div>
            <div class="hud-tab-content active" id="hud-tab-files">
                <div class="hud-section">
                    <div id="hud-files"><span style="color:var(--text-dim)">No files yet</span></div>
                </div>
            </div>
            <div class="hud-tab-content" id="hud-tab-activity">
                <div class="hud-section" style="flex:1; display:flex; flex-direction:column;">
                    <div id="hud-events" style="flex:1; overflow-y:auto;"></div>
                </div>
            </div>
            <div class="hud-tab-content" id="hud-tab-log">
                <div class="hud-section" style="flex:1; display:flex; flex-direction:column;">
                    <div id="hud-full-log" style="flex:1; overflow-y:auto;"></div>
                </div>
            </div>
        </div>
    </div>
    <div class="builder-toolbar" id="builder-toolbar">
        <div style="display:flex;gap:6px;align-items:center;">
            <button id="cam-rotate-left" class="toolbar-btn" title="Rotate left (Q)">&#x21B6; Rotate</button>
            <button id="cam-rotate-right" class="toolbar-btn" title="Rotate right (E)">Rotate &#x21B7;</button>
            <button id="cam-top-view" class="toolbar-btn toolbar-btn-accent" title="Top view (T)">&#x25CE; Top</button>
            <button id="cam-reset" class="toolbar-btn" title="Reset view (R)">&#x21BA; Reset</button>
        </div>
        <div style="flex:1; text-align:center; color:var(--text-dim); font-size:0.75em; opacity:0.5;">
            Drag to pan &middot; Scroll to zoom &middot; Right-drag to rotate
        </div>
        <div style="display:flex;gap:6px;align-items:center;">
            <button id="toggle-right-panel" class="toolbar-btn" title="Toggle activity panel">&#x25E8; Panel</button>
        </div>
    </div>
    <div class="builder-tasks" id="builder-tasks"></div>
</div>

<script>
(function() {
    "use strict";

    var ws = null;
    var reconnectTimer = null;
    var expectedSeq = 0;
    var state = null;
    var allSessions = {};
    var currentSessionId = null;
    var userPinned = false;  // true when user explicitly selected a session
    var currentMode = "text";
    var speechThrottle = {};

    // Agent color palette
    var AGENT_COLORS = [
        {bg: "#7aa2f7", label: "Lead"},
        {bg: "#bb9af7", label: "Purple"},
        {bg: "#9ece6a", label: "Green"},
        {bg: "#e0af68", label: "Yellow"},
        {bg: "#7dcfff", label: "Cyan"},
        {bg: "#ff9e64", label: "Orange"},
        {bg: "#f7768e", label: "Red"},
        {bg: "#c0caf5", label: "White"}
    ];

    // Claude bot SVG (simplified logo mark)
    var BOT_SVG = '<svg viewBox="0 0 24 24" fill="currentColor"><path d="M12 2C6.48 2 2 6.48 2 12s4.48 10 10 10 10-4.48 10-10S17.52 2 12 2zm-1 15.5v-2h2v2h-2zm0-4v-2c1.1 0 2-.9 2-2s-.9-2-2-2-2 .9-2 2H7c0-2.76 2.24-5 5-5s5 2.24 5 5c0 2.03-1.22 3.77-2.97 4.55L13 13.5h-2z"/></svg>';

    // ── Sound Engine (Web Audio API) ──
    var audioCtx = null;
    var soundEnabled = true;
    var soundVolume = 0.15;

    function ensureAudio() {
        if (!audioCtx) {
            try { audioCtx = new (window.AudioContext || window.webkitAudioContext)(); }
            catch(e) { soundEnabled = false; }
        }
        if (audioCtx && audioCtx.state === "suspended") audioCtx.resume();
        return audioCtx;
    }

    function playTone(freq, duration, type, vol) {
        if (!soundEnabled) return;
        var ctx = ensureAudio();
        if (!ctx) return;
        var osc = ctx.createOscillator();
        var gain = ctx.createGain();
        osc.type = type || "sine";
        osc.frequency.value = freq;
        gain.gain.setValueAtTime((vol || soundVolume) * 0.5, ctx.currentTime);
        gain.gain.exponentialRampToValueAtTime(0.001, ctx.currentTime + duration);
        osc.connect(gain);
        gain.connect(ctx.destination);
        osc.start(ctx.currentTime);
        osc.stop(ctx.currentTime + duration);
    }

    function playNoise(duration, vol) {
        if (!soundEnabled) return;
        var ctx = ensureAudio();
        if (!ctx) return;
        var bufSize = ctx.sampleRate * duration;
        var buf = ctx.createBuffer(1, bufSize, ctx.sampleRate);
        var data = buf.getChannelData(0);
        for (var i = 0; i < bufSize; i++) data[i] = (Math.random() * 2 - 1) * 0.3;
        var src = ctx.createBufferSource();
        src.buffer = buf;
        var gain = ctx.createGain();
        var filt = ctx.createBiquadFilter();
        filt.type = "bandpass";
        filt.frequency.value = 2000;
        filt.Q.value = 0.5;
        gain.gain.setValueAtTime((vol || soundVolume) * 0.3, ctx.currentTime);
        gain.gain.exponentialRampToValueAtTime(0.001, ctx.currentTime + duration);
        src.connect(filt);
        filt.connect(gain);
        gain.connect(ctx.destination);
        src.start(); src.stop(ctx.currentTime + duration);
    }

    var SFX = {
        keystroke: function() { playTone(800 + Math.random() * 400, 0.05, "square", soundVolume * 0.3); },
        write: function() { playTone(440, 0.12, "triangle"); playTone(554, 0.08, "triangle"); },
        build: function() { playTone(220, 0.15, "sawtooth"); playNoise(0.08, soundVolume * 0.5); },
        testPass: function() {
            playTone(523, 0.12, "sine"); setTimeout(function(){ playTone(659, 0.12, "sine"); }, 100);
            setTimeout(function(){ playTone(784, 0.2, "sine"); }, 200);
        },
        testFail: function() {
            playTone(330, 0.15, "sawtooth"); setTimeout(function(){ playTone(262, 0.25, "sawtooth"); }, 150);
        },
        message: function() { playTone(880, 0.06, "sine"); setTimeout(function(){ playTone(1100, 0.08, "sine"); }, 80); },
        agentSpawn: function() {
            playTone(330, 0.1, "triangle"); setTimeout(function(){ playTone(440, 0.1, "triangle"); }, 100);
            setTimeout(function(){ playTone(554, 0.15, "triangle"); }, 200);
        },
        agentDone: function() { playTone(784, 0.1, "sine"); playTone(1047, 0.15, "sine"); },
        taskComplete: function() {
            playTone(523, 0.08, "sine"); setTimeout(function(){ playTone(659, 0.08, "sine"); }, 80);
            setTimeout(function(){ playTone(784, 0.12, "sine"); }, 160);
        },
        celebration: function() {
            var notes = [523, 659, 784, 1047, 784, 1047, 1319];
            notes.forEach(function(n, i) {
                setTimeout(function(){ playTone(n, 0.18, "sine", soundVolume * 0.6); }, i * 120);
            });
        }
    };

    function $(id) { return document.getElementById(id); }

    // Mode toggle
    document.querySelectorAll(".mode-btn").forEach(function(btn) {
        btn.addEventListener("click", function() {
            var mode = this.getAttribute("data-mode");
            setMode(mode);
        });
    });

    // Sound toggle
    var sfxBtn = $("sound-toggle");
    if (sfxBtn) {
        sfxBtn.addEventListener("click", function() {
            soundEnabled = !soundEnabled;
            sfxBtn.textContent = soundEnabled ? "SFX ON" : "SFX OFF";
            sfxBtn.style.color = soundEnabled ? "var(--green)" : "var(--text-dim)";
            sfxBtn.style.borderColor = soundEnabled ? "var(--green)" : "var(--border)";
            if (soundEnabled) SFX.keystroke();
        });
    }

    function setMode(mode) {
        currentMode = mode;
        document.querySelectorAll(".mode-btn").forEach(function(b) {
            b.classList.toggle("active", b.getAttribute("data-mode") === mode);
        });
        $("text-view").classList.toggle("active", mode === "text");
        $("builder-view").classList.toggle("active", mode === "builder");
        if (mode === "builder") {
            renderBuilder();
        } else {
            stopCanvas();
        }
    }

    function connect() {
        var protocol = location.protocol === "https:" ? "wss:" : "ws:";
        ws = new WebSocket(protocol + "//" + location.host + "/ws");

        ws.onopen = function() {
            $("connection-status").className = "connected";
            $("connection-status").title = "Connected";
            if (reconnectTimer) { clearTimeout(reconnectTimer); reconnectTimer = null; }
        };

        ws.onclose = function() {
            $("connection-status").className = "";
            $("connection-status").title = "Disconnected";
            ws = null;
            scheduleReconnect();
        };

        ws.onerror = function() { if (ws) ws.close(); };

        ws.onmessage = function(e) {
            var msg;
            try { msg = JSON.parse(e.data); } catch(_) { return; }
            if (msg.type === "state") {
                state = msg.session;
                if (state) {
                    currentSessionId = state.id;
                    allSessions[state.id] = {
                        id: state.id, project: state.project, active: state.active
                    };
                }
                expectedSeq = 0;
                if (state && state.events && state.events.length > 0) {
                    expectedSeq = state.events[state.events.length - 1].seq || 0;
                }
                renderFull();
            } else if (msg.type === "event") {
                // Only apply events for the session we're viewing
                var evtSid = msg.session_id || "";
                if (evtSid && currentSessionId && evtSid !== currentSessionId) {
                    // Different session — update tab dot but don't apply to view
                    renderTabs();
                    return;
                }
                handleEvent(msg.event);
            } else if (msg.type === "demo_started") {
                // Auto-switch to the demo session
                switchSession(msg.session_id);
            } else if (msg.type === "sessions") {
                (msg.sessions || []).forEach(function(s) {
                    allSessions[s.id] = s;
                });
                renderTabs();
            }
        };
    }

    function scheduleReconnect() {
        if (reconnectTimer) return;
        reconnectTimer = setTimeout(function() {
            reconnectTimer = null;
            connect();
        }, 2000);
    }

    function handleEvent(evt) {
        if (expectedSeq > 0 && evt.seq && evt.seq !== expectedSeq + 1) {
            if (ws && ws.readyState === WebSocket.OPEN) {
                ws.send(JSON.stringify({type: "refresh"}));
            }
            return;
        }
        if (evt.seq) expectedSeq = evt.seq;

        if (!state) {
            state = {id: "", project: "", active: true, agents: {}, tasks: [], messages: [], events: []};
        }

        applyEvent(evt);
        appendEventLine(evt);
        renderAgents();
        renderTasks();
        if (currentMode === "builder") renderBuilder();

        // Sound effects
        var et = evt.type, sm = evt.summary || "";
        if (et === "agent_spawn" || et === "agent_start") SFX.agentSpawn();
        else if (et === "agent_stop") SFX.agentDone();
        else if (et === "agent_message") SFX.message();
        else if (et === "task_update" && sm.indexOf("completed") !== -1) SFX.taskComplete();
        else if (et === "tool_use") {
            if (sm.indexOf("failed") !== -1 || sm.indexOf("Bash failed") !== -1) SFX.testFail();
            else if (sm.indexOf("Bash") !== -1 && sm.indexOf("test") !== -1) SFX.testPass();
            else if (sm.indexOf("Write") !== -1 && sm.indexOf("done") === -1) SFX.write();
            else if (sm.indexOf("Edit") !== -1 && sm.indexOf("done") === -1) SFX.keystroke();
            else if (sm.indexOf("done") !== -1) SFX.build();
        }
    }

    function applyEvent(evt) {
        if (!state) return;
        state.events.push(evt);
        if (state.events.length > 200) state.events = state.events.slice(-200);

        var etype = evt.type;
        var aid = evt.agent_id;

        if (etype === "agent_spawn") {
            var name = evt.summary ? evt.summary.replace(" joined", "") : aid;
            state.agents[aid] = {
                name: name, status: "spawning", current_tool: null,
                tool_count: 0, desk_index: Object.keys(state.agents).length,
                parent_id: evt.parent_agent_id, last_summary: ""
            };
        } else if (etype === "agent_stop") {
            if (state.agents[aid]) state.agents[aid].status = "completed";
        } else if (etype === "tool_use" && state.agents[aid]) {
            state.agents[aid].status = "working";
            var parts = (evt.summary || "").split(": ");
            if (parts.length >= 2) {
                state.agents[aid].current_tool = parts[1].split(" ")[0];
                state.agents[aid].last_summary = parts.slice(1).join(": ");
            }
        } else if (etype === "agent_message") {
            // nothing extra
        } else if (etype === "task_update") {
            var td = evt.task_data;
            if (td) {
                if (!state.tasks) state.tasks = [];
                var found = false;
                for (var i = 0; i < state.tasks.length; i++) {
                    if (state.tasks[i].id === td.id) {
                        if (td.status) state.tasks[i].status = td.status;
                        if (td.owner) state.tasks[i].owner = td.owner;
                        if (td.subject) state.tasks[i].subject = td.subject;
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    state.tasks.push({id: td.id, subject: td.subject || "Task " + td.id, status: td.status || "pending", owner: td.owner || ""});
                }
            }
        } else if (etype === "session_start") {
            // Reset artifacts on new session
            buildArtifacts = {};
            agentFiles = {};
        } else if (etype === "session_stop") {
            state.active = false;
        }
    }

    function renderFull() {
        // Extract artifacts from historical events
        buildArtifacts = {};
        agentFiles = {};
        if (state && state.events) {
            state.events.forEach(function(evt) {
                extractArtifacts(evt);
            });
        }
        renderTabs();
        renderTasks();
        renderAgents();
        renderEventLog();
        if (currentMode === "builder") renderBuilder();
    }

    function extractArtifacts(evt) {
        if (evt.type !== "tool_use") return;
        var aid = evt.agent_id || "main";
        var parts = (evt.summary || "").split(": ");
        if (parts.length < 2) return;
        var toolName = parts[1].split(" ")[0];
        // Only track file-oriented tools
        var fileTools = ["Read", "Write", "Edit", "Glob", "Grep"];
        if (fileTools.indexOf(toolName) === -1) return;
        var filePath = parts.slice(1).join(": ").replace(toolName, "").trim();
        if (filePath && (filePath.includes("/") || filePath.includes("."))) {
            var shortFile = filePath.split("/").pop();
            // Clean up: remove flags, spaces, and junk
            shortFile = shortFile.split(" ")[0];
            if (shortFile && shortFile.length > 1 && shortFile.length < 60 && shortFile.indexOf("-") !== 0) {
                var isWrite = (toolName === "Write" || toolName === "Edit");
                if (!buildArtifacts[shortFile]) {
                    buildArtifacts[shortFile] = {agent: aid, action: isWrite ? "write" : "read", time: evt.timestamp};
                } else if (isWrite) {
                    buildArtifacts[shortFile].action = "write";
                }
                if (!agentFiles[aid]) agentFiles[aid] = [];
                if (agentFiles[aid].indexOf(shortFile) === -1 && agentFiles[aid].length < 5) {
                    agentFiles[aid].push(shortFile);
                }
            }
        }
    }

    function renderTabs() {
        var el = $("project-tabs");
        while (el.firstChild) el.removeChild(el.firstChild);
        var ids = Object.keys(allSessions);
        if (ids.length === 0 && state) {
            ids = [state.id || "unknown"];
            allSessions[ids[0]] = {id: state.id, project: state.project, active: state.active};
        }
        if (ids.length === 0) return;
        ids.forEach(function(sid) {
            var s = allSessions[sid] || {};
            var btn = document.createElement("button");
            btn.className = "project-tab" + (sid === currentSessionId ? " active" : "");
            var dot = document.createElement("span");
            dot.className = "tab-dot";
            var label = document.createTextNode(s.project || sid.substring(0, 8));
            btn.appendChild(dot);
            btn.appendChild(label);
            btn.addEventListener("click", function() { switchSession(sid); });
            el.appendChild(btn);
        });
    }

    function switchSession(sid) {
        currentSessionId = sid;
        userPinned = true;
        if (ws && ws.readyState === WebSocket.OPEN) {
            ws.send(JSON.stringify({type: "switch", session_id: sid}));
        }
    }

    // === TEXT MODE RENDERERS ===

    function renderTasks() {
        var el = $("task-list");
        while (el.firstChild) el.removeChild(el.firstChild);
        if (!state || !state.tasks || state.tasks.length === 0) {
            var empty = document.createElement("li");
            empty.className = "empty-state";
            empty.textContent = "No tasks";
            el.appendChild(empty);
            return;
        }
        state.tasks.forEach(function(t) {
            var li = document.createElement("li");
            li.className = "task-item task-" + (t.status || "pending");
            var icon = document.createElement("span");
            icon.className = "task-icon";
            if (t.status === "completed") icon.textContent = "[x]";
            else if (t.status === "in_progress") icon.textContent = "[>]";
            else icon.textContent = "[ ]";
            var subj = document.createElement("span");
            subj.className = "task-subject";
            subj.textContent = t.subject || t.id;
            var owner = document.createElement("span");
            owner.className = "task-owner";
            owner.textContent = t.owner || "";
            li.appendChild(icon);
            li.appendChild(subj);
            li.appendChild(owner);
            el.appendChild(li);
        });
    }

    function renderAgents() {
        var el = $("agent-list");
        while (el.firstChild) el.removeChild(el.firstChild);
        if (!state || !state.agents || Object.keys(state.agents).length === 0) {
            var empty = document.createElement("li");
            empty.className = "empty-state";
            empty.textContent = "No agents";
            el.appendChild(empty);
            return;
        }
        Object.keys(state.agents).forEach(function(aid) {
            var a = state.agents[aid];
            var li = document.createElement("li");
            li.className = "agent-item agent-" + (a.status || "idle");
            var dot = document.createElement("span");
            dot.className = "agent-dot";
            var name = document.createElement("span");
            name.className = "agent-name";
            name.textContent = a.name || aid;
            var status = document.createElement("span");
            status.className = "agent-status";
            status.textContent = a.status || "idle";
            li.appendChild(dot);
            li.appendChild(name);
            li.appendChild(status);
            if (a.current_tool && a.status === "working") {
                var tool = document.createElement("span");
                tool.className = "agent-tool";
                tool.textContent = a.current_tool;
                li.appendChild(tool);
            }
            el.appendChild(li);
        });
    }

    function renderEventLog() {
        var el = $("event-log");
        while (el.firstChild) el.removeChild(el.firstChild);
        if (!state || !state.events || state.events.length === 0) {
            var empty = document.createElement("div");
            empty.className = "empty-state";
            empty.textContent = "Waiting for events...";
            el.appendChild(empty);
            return;
        }
        state.events.forEach(function(evt) { el.appendChild(createEventLine(evt)); });
        el.scrollTop = el.scrollHeight;
    }

    function appendEventLine(evt) {
        var el = $("event-log");
        var empty = el.querySelector(".empty-state");
        if (empty) empty.remove();
        el.appendChild(createEventLine(evt));
        if ((el.scrollHeight - el.scrollTop - el.clientHeight) < 60) {
            el.scrollTop = el.scrollHeight;
        }
    }

    function createEventLine(evt) {
        var div = document.createElement("div");
        div.className = "event-line event-" + (evt.type || "unknown");
        var ts = "";
        if (evt.timestamp) {
            try {
                var d = new Date(evt.timestamp);
                ts = ("0" + d.getHours()).slice(-2) + ":" + ("0" + d.getMinutes()).slice(-2);
            } catch(_) { ts = "--:--"; }
        }
        var time = document.createElement("span");
        time.className = "event-time";
        time.textContent = ts + " ";
        var content = document.createElement("span");
        content.textContent = evt.summary || evt.type;
        div.appendChild(time);
        div.appendChild(content);
        return div;
    }

    // === ISOMETRIC 2.5D VISUALIZATION ENGINE ===

    // -- Iso Config --
    var TILE_W = 64, TILE_H = 32, Z_H = 32;
    var WORLD_R = 9, BUILD_R = 3;
    var BUILD_CX = 0, BUILD_CY = 0;

    var AGENT_RADIUS = 5.5;  // Distance from build center to agent positions

    // -- Colors --
    var COL = {
        bg:[26,27,38], surface:[36,40,59], surfaceHi:[45,50,72], border:[65,72,104],
        text:[169,177,214], dim:[86,95,137],
        blue:[122,162,247], green:[158,206,106], yellow:[224,175,104],
        red:[247,118,142], purple:[187,154,247], cyan:[125,207,255],
        orange:[255,158,100], white:[192,202,245],
        metal:[80,90,120], metalLt:[110,120,150]
    };
    var PALETTE = [COL.blue,COL.purple,COL.green,COL.yellow,COL.cyan,COL.orange,COL.red,COL.white];

    // -- Utility --
    function rgb(c,a) { return "rgba("+c[0]+","+c[1]+","+c[2]+","+(a===undefined?1:a)+")"; }
    function lerp(a,b,t) { return a+(b-a)*Math.min(t,1); }
    function shade(c,f) { return [Math.min(255,Math.round(c[0]*f)),Math.min(255,Math.round(c[1]*f)),Math.min(255,Math.round(c[2]*f))]; }

    // -- Canvas State --
    var cvs, ctx, dpr = 1;
    var cam = { x: 0, y: 0, zoom: 1, baseX: 0, baseY: 0, rot: 0, topView: false };  // rot: 0-3 (0/90/180/270 deg)
    var camDrag = { active: false, startX: 0, startY: 0, camStartX: 0, camStartY: 0 };
    var rotDrag = { active: false, startX: 0, startRot: 0 };  // right-click drag to rotate
    var cAgents = {};
    var cParticles = [];
    var cArcs = [];
    var cProjectiles = [];  // Tool projectiles (blocks flying from agent to core)
    var cCodeFrags = [];    // Floating code fragments above build area
    var cShootingStars = []; // Ambient shooting stars
    var MAX_PARTICLES = 1000; // Cap particles to prevent slowdown
    var cAnimating = false;
    var cLastTime = 0;
    var sessionStartTime = null;
    var clockInterval = null;
    var prevTaskStatuses = {};
    var buildArtifacts = {};
    var agentFiles = {};
    // Screen shake state
    var shake = { x: 0, y: 0, intensity: 0, decay: 8 };
    // Platform bob (subtle floating)
    var platformBobZ = 0;
    var traceGlow = 0;

    // === Building Grid System ===
    // The product being built is a voxel structure that starts translucent and solidifies
    var BLDG_W = 9, BLDG_D = 9;
    // Stepped pyramid layers: each level shrinks by 2 (wider base = more imposing ziggurat)
    var PYRAMID = [
        {w: 9, d: 9},  // z=0: foundation (81 blocks)
        {w: 7, d: 7},  // z=1: base level (49 blocks)
        {w: 5, d: 5},  // z=2: core (25 blocks)
        {w: 3, d: 3},  // z=3: upper (9 blocks)
        {w: 1, d: 1},  // z=4: capstone (1 block)
    ];
    var BLDG_MAX_H = PYRAMID.length;
    var BLDG_BLOCK_SZ = 0.52;  // world units per block

    function isInPyramid(x, y, z) {
        if (z < 0 || z >= PYRAMID.length) return false;
        var layer = PYRAMID[z];
        var ofsX = Math.floor((BLDG_W - layer.w) / 2);
        var ofsY = Math.floor((BLDG_D - layer.d) / 2);
        return x >= ofsX && x < ofsX + layer.w && y >= ofsY && y < ofsY + layer.d;
    }
    var bldgGrid = null;       // [x][y][z] = block object or null
    var bldgBlocks = [];       // flat list of all allocated blocks (for rendering)
    var bldgFileMap = {};      // filename -> block reference
    var bldgNextSlot = 0;      // next available slot index
    // Supply pile position (edge of platform)
    var SUPPLY_WX = BUILD_CX - BUILD_R - 1.5, SUPPLY_WY = BUILD_CY + BUILD_R + 0.5;
    // Adaptive quality
    var _qualityLevel = 1;  // 1=full, 0.5=reduced
    var _frameTimes = [];
    // Day-night cycle
    var _sessionStartMs = Date.now();
    // Click interaction
    var _clickedAgent = null;
    var _clickedAgentTime = 0;
    // Parallax offset (background drifts with camera)
    var _parallaxX = 0, _parallaxY = 0;

    // -- Isometric Projection (with zoom + rotation) --
    function rotateWorld(wx, wy) {
        // Rotate world coords by cam.rot * 90 degrees around origin
        switch (cam.rot) {
            case 0: return { x: wx, y: wy };
            case 1: return { x: -wy, y: wx };
            case 2: return { x: -wx, y: -wy };
            case 3: return { x: wy, y: -wx };
        }
        return { x: wx, y: wy };
    }
    function toScr(wx, wy, wz) {
        var z = cam.zoom;
        var r = rotateWorld(wx, wy);
        if (cam.topView) {
            // Top-down orthographic view
            return {
                x: r.x * TILE_W * 0.6 * z + cam.x,
                y: r.y * TILE_W * 0.6 * z + cam.y
            };
        }
        return {
            x: (r.x - r.y) * TILE_W / 2 * z + cam.x,
            y: (r.x + r.y) * TILE_H / 2 * z - (wz || 0) * Z_H * z + cam.y
        };
    }
    function depthKey(wx, wy, wz) {
        var r = rotateWorld(wx, wy);
        return (r.x + r.y) * 1000 + (wz || 0);
    }

    // -- Draw Isometric Cube (3 visible faces with lighting) --
    function drawIsoCube(wx, wy, wz, sw, sh, sd, color, al) {
        al = al === undefined ? 1 : al;
        if (al < 0.01 || sd < 0.01) return;
        var bt = toScr(wx, wy, wz + sd);
        var rt = toScr(wx + sw, wy, wz + sd);
        var ft = toScr(wx + sw, wy + sh, wz + sd);
        var lt = toScr(wx, wy + sh, wz + sd);
        var rb = toScr(wx + sw, wy, wz);
        var fb = toScr(wx + sw, wy + sh, wz);
        var lb = toScr(wx, wy + sh, wz);
        // Top face (brightest)
        ctx.fillStyle = rgb(color, al);
        ctx.beginPath();
        ctx.moveTo(bt.x,bt.y); ctx.lineTo(rt.x,rt.y);
        ctx.lineTo(ft.x,ft.y); ctx.lineTo(lt.x,lt.y);
        ctx.closePath(); ctx.fill();
        // Left face (medium)
        ctx.fillStyle = rgb(shade(color,0.62), al);
        ctx.beginPath();
        ctx.moveTo(lt.x,lt.y); ctx.lineTo(ft.x,ft.y);
        ctx.lineTo(fb.x,fb.y); ctx.lineTo(lb.x,lb.y);
        ctx.closePath(); ctx.fill();
        // Right face (darkest)
        ctx.fillStyle = rgb(shade(color,0.40), al);
        ctx.beginPath();
        ctx.moveTo(rt.x,rt.y); ctx.lineTo(ft.x,ft.y);
        ctx.lineTo(fb.x,fb.y); ctx.lineTo(rb.x,rb.y);
        ctx.closePath(); ctx.fill();
    }

    // Draw a flat isometric diamond tile
    function drawIsoTile(wx, wy, color, al) {
        var c = toScr(wx + 0.5, wy + 0.5, 0);
        var hw = TILE_W / 2 * cam.zoom, hh = TILE_H / 2 * cam.zoom;
        ctx.fillStyle = rgb(color, al || 1);
        ctx.beginPath();
        ctx.moveTo(c.x, c.y - hh); ctx.lineTo(c.x + hw, c.y);
        ctx.lineTo(c.x, c.y + hh); ctx.lineTo(c.x - hw, c.y);
        ctx.closePath(); ctx.fill();
    }

    // -- Init & Resize --
    function initCanvas() {
        cvs = $("builder-canvas");
        if (!cvs) return;
        ctx = cvs.getContext("2d");
        dpr = window.devicePixelRatio || 1;
        resizeCanvas();
        window.addEventListener("resize", resizeCanvas);
        setupCameraControls();
    }

    function resizeCanvas() {
        if (!cvs) return;
        var wrap = $("builder-canvas-wrap");
        if (!wrap) return;
        // Canvas width = wrapper minus HUD panels
        var panelW = 0;
        var panels = wrap.querySelectorAll(".hud-panel");
        panels.forEach(function(p) { panelW += p.offsetWidth; });
        var w = wrap.clientWidth - panelW, h = wrap.clientHeight;
        if (w < 200) w = 200;
        cvs.width = w * dpr; cvs.height = h * dpr;
        cvs.style.width = w + "px"; cvs.style.height = h + "px";
        ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
        cam.baseX = w / 2;
        cam.baseY = h * 0.38;
        cam.x = cam.baseX;
        cam.y = cam.baseY;
    }

    // -- Camera Controls --
    function setupCameraControls() {
        if (!cvs) return;
        // Zoom with scroll wheel
        cvs.addEventListener("wheel", function(e) {
            e.preventDefault();
            var zoomDelta = e.deltaY > 0 ? 0.9 : 1.1;
            var oldZoom = cam.zoom;
            cam.zoom = Math.max(0.4, Math.min(3, cam.zoom * zoomDelta));
            // Zoom toward mouse position
            var rect = cvs.getBoundingClientRect();
            var mx = e.clientX - rect.left, my = e.clientY - rect.top;
            cam.x = mx - (mx - cam.x) * (cam.zoom / oldZoom);
            cam.y = my - (my - cam.y) * (cam.zoom / oldZoom);
        }, { passive: false });

        // Pan with left-click drag
        cvs.addEventListener("mousedown", function(e) {
            if (e.button === 0) {
                camDrag.active = true;
                camDrag.startX = e.clientX;
                camDrag.startY = e.clientY;
                camDrag.camStartX = cam.x;
                camDrag.camStartY = cam.y;
                cvs.style.cursor = "grabbing";
            }
            // Right-click drag to rotate
            if (e.button === 2) {
                rotDrag.active = true;
                rotDrag.startX = e.clientX;
                rotDrag.startRot = cam.rot;
            }
        });
        cvs.addEventListener("contextmenu", function(e) { e.preventDefault(); });
        window.addEventListener("mousemove", function(e) {
            if (camDrag.active) {
                cam.x = camDrag.camStartX + (e.clientX - camDrag.startX);
                cam.y = camDrag.camStartY + (e.clientY - camDrag.startY);
            }
            if (rotDrag.active) {
                var dx = e.clientX - rotDrag.startX;
                // Every 80px of drag = one 90-degree rotation snap
                var steps = Math.round(dx / 80);
                cam.rot = ((rotDrag.startRot + steps) % 4 + 4) % 4;
            }
        });
        window.addEventListener("mouseup", function(e) {
            if (camDrag.active) {
                camDrag.active = false;
                if (cvs) cvs.style.cursor = "grab";
            }
            if (e.button === 2) rotDrag.active = false;
        });

        // Double-click to recenter
        cvs.addEventListener("dblclick", function() {
            cam.zoom = 1;
            cam.rot = 0;
            var wrap = $("builder-canvas-wrap");
            if (wrap) { cam.x = wrap.clientWidth / 2; cam.y = wrap.clientHeight * 0.38; }
        });

        // Keyboard: Q/E to rotate, R to reset
        window.addEventListener("keydown", function(e) {
            if (currentMode !== "builder") return;
            if (e.target.tagName === "INPUT" || e.target.tagName === "TEXTAREA") return;
            if (e.key === "q" || e.key === "Q") {
                cam.rot = (cam.rot + 3) % 4;  // rotate left
                SFX.keystroke();
            } else if (e.key === "e" || e.key === "E") {
                cam.rot = (cam.rot + 1) % 4;  // rotate right
                SFX.keystroke();
            } else if (e.key === "t" || e.key === "T") {
                cam.topView = !cam.topView;
                var topBtn = $("cam-top-view");
                if (topBtn) topBtn.classList.toggle("toolbar-btn-active", cam.topView);
                SFX.keystroke();
            } else if (e.key === "r" || e.key === "R") {
                cam.rot = 0; cam.zoom = 1; cam.topView = false;
                var topBtn2 = $("cam-top-view");
                if (topBtn2) topBtn2.classList.remove("toolbar-btn-active");
                var wrap = $("builder-canvas-wrap");
                if (wrap) { cam.x = wrap.clientWidth / 2; cam.y = wrap.clientHeight * 0.38; }
            }
        });

        // Click to select agent
        cvs.addEventListener("click", function(e) {
            if (camDrag.active) return;
            var rect = cvs.getBoundingClientRect();
            var mx = e.clientX - rect.left, my = e.clientY - rect.top;
            var best = null, bestDist = 40;
            Object.keys(cAgents).forEach(function(id) {
                var a = cAgents[id];
                var p = toScr(a.wx + BOT_BW/2, a.wy + BOT_BD/2, BOT_LH + BOT_BH/2);
                var dx = p.x - mx, dy = p.y - my;
                var d = Math.sqrt(dx*dx + dy*dy);
                if (d < bestDist) { best = a; bestDist = d; }
            });
            if (best) {
                _clickedAgent = (_clickedAgent === best) ? null : best;
                _clickedAgentTime = performance.now();
            } else {
                _clickedAgent = null;
            }
        });

        cvs.style.cursor = "grab";
    }

    function layoutAgents() {
        var ids = Object.keys(cAgents);
        var n = ids.length;
        if (n === 0) return;
        // Main agent stays at center, subagents orbit around
        var subIds = ids.filter(function(id) { return !cAgents[id].isMain; });
        var nSub = subIds.length;
        // Place main agent at center
        if (cAgents["main"]) {
            cAgents["main"].homeX = BUILD_CX;
            cAgents["main"].homeY = BUILD_CY;
            if (!cAgents["main"].moveState || cAgents["main"].moveState === "home") {
                cAgents["main"].twx = BUILD_CX;
                cAgents["main"].twy = BUILD_CY;
            }
        }
        // Place subagents in orbit
        subIds.forEach(function(id, i) {
            var angle = -Math.PI / 2 + Math.PI * 2 * i / Math.max(nSub, 1);
            var homeX = BUILD_CX + Math.cos(angle) * AGENT_RADIUS;
            var homeY = BUILD_CY + Math.sin(angle) * AGENT_RADIUS;
            cAgents[id].homeX = homeX;
            cAgents[id].homeY = homeY;
            if (!cAgents[id].moveState || cAgents[id].moveState === "home") {
                cAgents[id].twx = homeX;
                cAgents[id].twy = homeY;
            }
        });
    }

    // -- Main Loop --
    function startCanvas() {
        if (cAnimating) return;
        initCanvas();
        cAnimating = true;
        cLastTime = performance.now();
        requestAnimationFrame(canvasLoop);
    }
    function stopCanvas() { cAnimating = false; }

    // Pause animation when tab is hidden (save CPU)
    document.addEventListener("visibilitychange", function() {
        if (document.hidden) {
            cAnimating = false;
        } else if (state && Object.keys(cAgents).length > 0) {
            if (!cAnimating) {
                cAnimating = true;
                cLastTime = performance.now();
                requestAnimationFrame(canvasLoop);
            }
        }
    });

    function canvasLoop(time) {
        if (!cAnimating) return;
        var frameStart = performance.now();
        var dt = Math.min((time - cLastTime) / 1000, 0.05);
        cLastTime = time;
        if (!cvs) { requestAnimationFrame(canvasLoop); return; }
        var w = cvs.width / dpr, h = cvs.height / dpr;

        // Adaptive quality: track frame times, reduce effects if over budget
        _frameTimes.push(frameStart);
        if (_frameTimes.length > 30) _frameTimes.shift();
        if (_frameTimes.length > 10) {
            var avgFrame = (_frameTimes[_frameTimes.length-1] - _frameTimes[_frameTimes.length-11]) / 10;
            _qualityLevel = avgFrame > 20 ? 0.5 : 1;  // drop quality if >20ms/frame
        }

        // Screen shake
        updateShake(dt);
        ctx.save();
        if (shake.intensity > 0.01) ctx.translate(shake.x, shake.y);

        ctx.clearRect(-2, -2, w + 4, h + 4);
        // Parallax: background drifts slightly opposite to camera pan
        _parallaxX = (cam.x - cam.baseX) * -0.03;
        _parallaxY = (cam.y - cam.baseY) * -0.03;
        drawBackground(w, h, time);
        // Subtle platform bob (whole world breathes)
        platformBobZ = Math.sin(time * 0.0006) * 0.04;
        drawGround(time);

        // Floating code fragments (behind entities, above ground)
        updateCodeFragments(dt);
        drawCodeFragments();
        // Spawn ambient code fragments when building
        if (bldgBlocks.length > 0 && Math.random() < dt * 0.4) spawnCodeFragment();

        // Draw the building structure (back-to-front via painter's algorithm)
        drawBuilding(time);

        // Draw supply pile
        drawSupplyPile(time);

        // Update and sort agents for rendering
        var agentKeys = Object.keys(cAgents);
        var agentList = [];
        for (var ai = 0; ai < agentKeys.length; ai++) {
            var a = cAgents[agentKeys[ai]];
            updateEntity(a, dt, time);
            agentList.push(a);
        }
        agentList.sort(function(a, b) { return (a.wx + a.wy) - (b.wx + b.wy); });
        for (var ri = 0; ri < agentList.length; ri++) {
            drawBot(agentList[ri], time);
        }

        // Holographic app core (floating above build area)
        drawAppCore(time);

        // Screen-space effects
        updateParticles(dt); drawParticles();
        updateArcs(dt); drawArcs();
        updateProjectiles(dt); drawProjectiles();

        // UI overlays
        drawAgentLabels(time);
        drawBuildProgress(w, h);
        if (agentKeys.length === 0) drawEmptyState(w, h);

        // Clicked agent info panel
        if (_clickedAgent && performance.now() - _clickedAgentTime < 15000) {
            drawAgentInfoPanel(_clickedAgent, time);
        } else { _clickedAgent = null; }

        // Day-night tint (subtle color shift over session duration)
        var sessionMins = (Date.now() - _sessionStartMs) / 60000;
        if (sessionMins > 2) {
            var nightPhase = Math.min(1, (sessionMins - 2) / 30);  // ramps over 30 min
            var tintA = nightPhase * 0.06;
            // Warm -> cool shift: starts golden, goes blue-purple
            var cycle = (sessionMins / 20) % 1;
            if (cycle < 0.5) {
                ctx.fillStyle = "rgba(255,180,80," + tintA * (1 - cycle * 2) + ")";
            } else {
                ctx.fillStyle = "rgba(100,80,200," + tintA * ((cycle - 0.5) * 2) + ")";
            }
            ctx.fillRect(0, 0, w, h);
        }

        ctx.restore();  // end screen shake transform

        requestAnimationFrame(canvasLoop);
    }

    // -- Background (deep void with floating data streams) --
    var _bgGradient = null, _bgGradientW = 0;
    function drawBackground(w, h, time) {
        // Cached radial vignette (only recreate on resize)
        if (!_bgGradient || _bgGradientW !== w) {
            _bgGradient = ctx.createRadialGradient(w/2, h*0.4, w*0.15, w/2, h*0.4, w*0.7);
            _bgGradient.addColorStop(0, "rgba(30,33,50,0)");
            _bgGradient.addColorStop(1, "rgba(10,11,18,0.6)");
            _bgGradientW = w;
        }
        ctx.fillStyle = _bgGradient;
        ctx.fillRect(0, 0, w, h);

        // Floating data particles (tiny drifting dots in the void) with parallax
        ctx.save();
        var bgParticleCount = Math.round(60 * _qualityLevel);
        for (var i = 0; i < bgParticleCount; i++) {
            var seed = i * 137.508;
            var plxFactor = 0.3 + (i % 3) * 0.35;  // depth layers for parallax
            var x = ((seed * 7.3 + time * 0.003 * ((i % 3) + 1)) % w + _parallaxX * plxFactor + w) % w;
            var y = ((seed * 11.1 + time * 0.001 * (((i + 2) % 4) + 1)) % h + _parallaxY * plxFactor + h) % h;
            var a = 0.04 + 0.03 * Math.sin(time * 0.0008 + i);
            var sz = 0.5 + (i % 3) * 0.3;
            ctx.fillStyle = i % 5 === 0 ? rgb(COL.blue, a) : i % 7 === 0 ? rgb(COL.cyan, a) : rgb(COL.border, a);
            ctx.beginPath(); ctx.arc(x, y, sz, 0, Math.PI * 2); ctx.fill();
        }

        // Rising data streams (vertical lines of dots at edges)
        var streamCount = Math.round(8 * _qualityLevel);
        for (var s = 0; s < streamCount; s++) {
            var sx = (s * 173.7) % w;
            var baseA = 0.025 + 0.015 * Math.sin(time * 0.001 + s * 2);
            for (var d = 0; d < 6; d++) {
                var dy = (time * 0.02 * (1 + s % 3) + d * 80 + s * 47) % h;
                ctx.fillStyle = rgb(COL.cyan, baseA * (1 - d / 6));
                ctx.fillRect(sx, h - dy, 1, 3 + d);
            }
        }
        // Shooting stars (rare, dramatic streaks across the void)
        for (var si = cShootingStars.length - 1; si >= 0; si--) {
            var ss = cShootingStars[si];
            ss.x += ss.vx * 0.016; ss.y += ss.vy * 0.016;
            ss.life -= 0.016;
            if (ss.life <= 0) { cShootingStars.splice(si, 1); continue; }
            var sa = (ss.life / ss.maxLife) * 0.6;
            var tailLen = 40 + ss.speed * 0.5;
            var norm = Math.sqrt(ss.vx*ss.vx + ss.vy*ss.vy) || 1;
            var tx = ss.x - (ss.vx / norm) * tailLen;
            var ty = ss.y - (ss.vy / norm) * tailLen;
            var sg = ctx.createLinearGradient(tx, ty, ss.x, ss.y);
            sg.addColorStop(0, rgb(COL.blue, 0));
            sg.addColorStop(0.6, rgb(COL.cyan, sa * 0.3));
            sg.addColorStop(1, rgb(COL.white, sa));
            ctx.strokeStyle = sg;
            ctx.lineWidth = 1.5;
            ctx.beginPath(); ctx.moveTo(tx, ty); ctx.lineTo(ss.x, ss.y); ctx.stroke();
            // Bright head
            ctx.fillStyle = rgb(COL.white, sa * 0.8);
            ctx.beginPath(); ctx.arc(ss.x, ss.y, 1.5, 0, Math.PI * 2); ctx.fill();
        }
        // Spawn shooting star (very rare: ~1 every 8 seconds)
        if (Math.random() < 0.002) {
            var ssAngle = -0.3 - Math.random() * 0.5;
            var ssSpeed = 300 + Math.random() * 400;
            var startX = Math.random() * w * 0.7 + w * 0.15;
            cShootingStars.push({
                x: startX, y: -10,
                vx: Math.cos(ssAngle) * ssSpeed, vy: Math.sin(ssAngle) * -ssSpeed,
                life: 0.8 + Math.random() * 0.6, maxLife: 1.2, speed: ssSpeed
            });
        }

        ctx.restore();
    }

    function drawEmptyState(w, h) {
        ctx.fillStyle = rgb(COL.dim, 0.5);
        ctx.font = "14px monospace";
        ctx.textAlign = "center";
        ctx.fillText("Waiting for agents...", w/2, h/2);
    }

    // -- Isometric Ground (floating platform with glowing edges) --
    function drawGround(time) {
        var PR = WORLD_R - 1;  // platform radius
        var bz = platformBobZ;  // subtle breathing offset

        // Platform base (thick slab underneath the surface)
        var baseDepth = 0.4;
        var bc0 = toScr(-PR, -PR, bz);
        var bc1 = toScr(PR, -PR, bz);
        var bc2 = toScr(PR, PR, bz);
        var bc3 = toScr(-PR, PR, bz);
        var bb1 = toScr(PR, -PR, bz - baseDepth);
        var bb2 = toScr(PR, PR, bz - baseDepth);
        var bb3 = toScr(-PR, PR, bz - baseDepth);

        // Platform right side face (earthy tone)
        ctx.fillStyle = "rgba(90,70,45,0.7)";
        ctx.beginPath();
        ctx.moveTo(bc1.x,bc1.y); ctx.lineTo(bc2.x,bc2.y);
        ctx.lineTo(bb2.x,bb2.y); ctx.lineTo(bb1.x,bb1.y);
        ctx.closePath(); ctx.fill();
        // Platform front face (darker earth)
        ctx.fillStyle = "rgba(65,50,32,0.7)";
        ctx.beginPath();
        ctx.moveTo(bc2.x,bc2.y); ctx.lineTo(bc3.x,bc3.y);
        ctx.lineTo(bb3.x,bb3.y); ctx.lineTo(bb2.x,bb2.y);
        ctx.closePath(); ctx.fill();

        // Platform surface — desert sand gradient
        var sandCenter = toScr(0, 0, bz);
        var sandR = Math.max(Math.abs(bc1.x - bc3.x), Math.abs(bc0.y - bc2.y)) * 0.7;
        var sandGrad = ctx.createRadialGradient(sandCenter.x, sandCenter.y, 0, sandCenter.x, sandCenter.y, sandR);
        sandGrad.addColorStop(0, "rgba(210,180,120,0.45)");   // warm sand center
        sandGrad.addColorStop(0.4, "rgba(170,140,90,0.35)");  // mid sand
        sandGrad.addColorStop(0.7, "rgba(120,95,60,0.25)");   // darker sand
        sandGrad.addColorStop(1, "rgba(50,42,30,0.6)");        // dark earth at edges
        ctx.fillStyle = sandGrad;
        ctx.beginPath();
        ctx.moveTo(bc0.x,bc0.y); ctx.lineTo(bc1.x,bc1.y);
        ctx.lineTo(bc2.x,bc2.y); ctx.lineTo(bc3.x,bc3.y);
        ctx.closePath(); ctx.fill();
        // Sand grain noise (scattered dots for desert texture)
        if (_qualityLevel > 0.5) {
            for (var si = 0; si < 80; si++) {
                var sx = sandCenter.x + (Math.sin(si * 137.5 + 0.3) * sandR * 0.85);
                var sy = sandCenter.y + (Math.cos(si * 97.3 + 0.7) * sandR * 0.45);
                var dist = Math.sqrt((sx - sandCenter.x) * (sx - sandCenter.x) + (sy - sandCenter.y) * (sy - sandCenter.y)) / sandR;
                var grainA = 0.12 * (1 - dist);
                ctx.fillStyle = "rgba(220,190,130," + grainA + ")";
                ctx.beginPath(); ctx.arc(sx, sy, 1 + Math.random(), 0, Math.PI * 2); ctx.fill();
            }
        }

        // Surface grid lines
        ctx.strokeStyle = rgb(COL.border, 0.05);
        ctx.lineWidth = 0.5;
        for (var i = -PR; i <= PR; i++) {
            var s1 = toScr(i, -PR, 0), e1 = toScr(i, PR, 0);
            ctx.beginPath(); ctx.moveTo(s1.x, s1.y); ctx.lineTo(e1.x, e1.y); ctx.stroke();
            var s2 = toScr(-PR, i, 0), e2 = toScr(PR, i, 0);
            ctx.beginPath(); ctx.moveTo(s2.x, s2.y); ctx.lineTo(e2.x, e2.y); ctx.stroke();
        }

        // Platform edge glow (neon border)
        var edgeA = 0.25 + 0.12 * Math.sin(time * 0.0015);
        ctx.strokeStyle = rgb(COL.blue, edgeA);
        ctx.lineWidth = 2;
        ctx.shadowColor = rgb(COL.blue, 0.3);
        ctx.shadowBlur = 8;
        ctx.beginPath();
        ctx.moveTo(bc0.x,bc0.y); ctx.lineTo(bc1.x,bc1.y);
        ctx.lineTo(bc2.x,bc2.y); ctx.lineTo(bc3.x,bc3.y);
        ctx.closePath(); ctx.stroke();
        ctx.shadowBlur = 0;

        // Build area floor tiles (elevated look)
        for (var gx = -BUILD_R; gx < BUILD_R; gx++) {
            for (var gy = -BUILD_R; gy < BUILD_R; gy++) {
                drawIsoTile(BUILD_CX + gx, BUILD_CY + gy, COL.surface, 0.55);
            }
        }

        // Build area border (bright glow)
        var ba = 0.3 + 0.12 * Math.sin(time * 0.002);
        ctx.strokeStyle = rgb(COL.cyan, ba);
        ctx.lineWidth = 1.5;
        ctx.shadowColor = rgb(COL.cyan, 0.25);
        ctx.shadowBlur = 6;
        var c0 = toScr(BUILD_CX - BUILD_R, BUILD_CY - BUILD_R, 0);
        var c1 = toScr(BUILD_CX + BUILD_R, BUILD_CY - BUILD_R, 0);
        var c2 = toScr(BUILD_CX + BUILD_R, BUILD_CY + BUILD_R, 0);
        var c3 = toScr(BUILD_CX - BUILD_R, BUILD_CY + BUILD_R, 0);
        ctx.beginPath();
        ctx.moveTo(c0.x,c0.y); ctx.lineTo(c1.x,c1.y);
        ctx.lineTo(c2.x,c2.y); ctx.lineTo(c3.x,c3.y);
        ctx.closePath(); ctx.stroke();
        ctx.shadowBlur = 0;

        // Data flow cables from agents to build area (with pulse dots)
        ctx.lineWidth = 1;
        Object.keys(cAgents).forEach(function(id) {
            var a = cAgents[id];
            if (a.status !== "working" || a.opacity < 0.3) return;
            var ap = toScr(a.wx + BOT_BW/2, a.wy + BOT_BD/2, 0);
            var bp = toScr(BUILD_CX, BUILD_CY, 0);
            // Animated dashed line
            var pulse = 0.08 + 0.06 * Math.sin(time * 0.004 + a.wx);
            ctx.strokeStyle = rgb(a.color, pulse);
            ctx.setLineDash([4, 8]);
            ctx.lineDashOffset = -time * 0.02;
            ctx.beginPath(); ctx.moveTo(ap.x, ap.y); ctx.lineTo(bp.x, bp.y); ctx.stroke();
            ctx.setLineDash([]);
            ctx.lineDashOffset = 0;
            // Glowing pulse dot traveling along the cable
            if (a.moveState === "build" || a.toolCount > 0) {
                var t01 = ((time * 0.001 + a.wx * 0.5) % 1);
                var pdx = ap.x + (bp.x - ap.x) * t01;
                var pdy = ap.y + (bp.y - ap.y) * t01;
                ctx.fillStyle = rgb(a.color, 0.7);
                ctx.beginPath(); ctx.arc(pdx, pdy, 2.5 * cam.zoom, 0, Math.PI * 2); ctx.fill();
                ctx.fillStyle = rgb(a.color, 0.25);
                ctx.beginPath(); ctx.arc(pdx, pdy, 5 * cam.zoom, 0, Math.PI * 2); ctx.fill();
            }
        });

        // Circuit traces between building blocks (ground level connections)
        if (bldgBlocks.length > 1) {
            traceGlow = lerp(traceGlow, 0.3, 0.02);
            ctx.strokeStyle = rgb(COL.cyan, traceGlow * (0.08 + 0.05 * Math.sin(time * 0.003)));
            ctx.lineWidth = 0.6;
            for (var i = 1; i < Math.min(bldgBlocks.length, 20); i++) {
                var b1 = bldgBlocks[i-1], b2 = bldgBlocks[i];
                if (b1.opacity < 0.3 || b2.opacity < 0.3) continue;
                var p1 = toScr(b1.wx + BLDG_BLOCK_SZ/2, b1.wy + BLDG_BLOCK_SZ/2, 0.02);
                var p2 = toScr(b2.wx + BLDG_BLOCK_SZ/2, b2.wy + BLDG_BLOCK_SZ/2, 0.02);
                ctx.beginPath(); ctx.moveTo(p1.x, p1.y); ctx.lineTo(p2.x, p2.y); ctx.stroke();
            }
        }
    }

    // -- Holographic App Core (floating product visualization above build area) --
    function drawAppCore(time) {
        // Only show when we have a project or towers
        var projName = "";
        var evts = state.events || [];
        for (var i = evts.length - 1; i >= 0; i--) {
            if (evts[i].type === "session_start" && evts[i].summary) {
                projName = evts[i].summary.replace(/^Session started:\s*/i, "").replace(/^Project:\s*/i, "");
                break;
            }
        }
        if (!projName && bldgBlocks.length === 0 && Object.keys(cAgents).length === 0) return;
        if (!projName) projName = "Building...";

        var coreZ = 4.5 + 0.3 * Math.sin(time * 0.0008);  // gentle float above everything
        var cx = BUILD_CX, cy = BUILD_CY;
        var p = toScr(cx, cy, coreZ);

        // Holographic beam (energy column from build area to core)
        var beamBase = toScr(cx, cy, 0.1);
        // Wide soft beam
        var beamGrad = ctx.createLinearGradient(beamBase.x, beamBase.y, p.x, p.y);
        beamGrad.addColorStop(0, rgb(COL.cyan, 0.0));
        beamGrad.addColorStop(0.2, rgb(COL.cyan, 0.05));
        beamGrad.addColorStop(0.5, rgb(COL.blue, 0.08));
        beamGrad.addColorStop(0.8, rgb(COL.cyan, 0.05));
        beamGrad.addColorStop(1, rgb(COL.blue, 0.0));
        ctx.strokeStyle = beamGrad;
        ctx.lineWidth = 20 * cam.zoom;
        ctx.beginPath();
        ctx.moveTo(beamBase.x, beamBase.y);
        ctx.lineTo(p.x, p.y);
        ctx.stroke();
        // Bright inner beam
        ctx.strokeStyle = rgb(COL.cyan, 0.06 + 0.03 * Math.sin(time * 0.004));
        ctx.lineWidth = 6 * cam.zoom;
        ctx.beginPath();
        ctx.moveTo(beamBase.x, beamBase.y);
        ctx.lineTo(p.x, p.y);
        ctx.stroke();

        // Rising energy particles in beam
        for (var ep = 0; ep < 8; ep++) {
            var t01 = ((time * 0.0008 + ep * 0.125) % 1);
            var epx = beamBase.x + (p.x - beamBase.x) * t01;
            var epy = beamBase.y + (p.y - beamBase.y) * t01;
            // Slight horizontal wobble
            epx += Math.sin(time * 0.003 + ep * 2.1) * 3 * cam.zoom;
            var epA = Math.sin(t01 * Math.PI) * 0.4;
            var epSz = (1.5 + Math.sin(ep * 1.7) * 0.8) * cam.zoom;
            ctx.fillStyle = ep % 2 === 0 ? rgb(COL.cyan, epA) : rgb(COL.blue, epA);
            ctx.beginPath(); ctx.arc(epx, epy, epSz, 0, Math.PI * 2); ctx.fill();
        }

        // Orbiting ring around the core
        ctx.save();
        var ringPts = 24;
        var ringR = 0.85;
        var ringRot = time * 0.0008;
        ctx.strokeStyle = rgb(COL.cyan, 0.18 + 0.08 * Math.sin(time * 0.003));
        ctx.lineWidth = 1 * cam.zoom;
        ctx.shadowColor = rgb(COL.cyan, 0.3);
        ctx.shadowBlur = 4 * cam.zoom;
        ctx.beginPath();
        for (var ri = 0; ri <= ringPts; ri++) {
            var ang = (ri / ringPts) * Math.PI * 2 + ringRot;
            var rx = cx + Math.cos(ang) * ringR;
            var ry = cy + Math.sin(ang) * ringR * 0.5;  // elliptical in iso
            var rp = toScr(rx, ry, coreZ);
            if (ri === 0) ctx.moveTo(rp.x, rp.y);
            else ctx.lineTo(rp.x, rp.y);
        }
        ctx.stroke();
        // Second ring (opposite direction, vertical tilt)
        ctx.strokeStyle = rgb(COL.blue, 0.12 + 0.06 * Math.sin(time * 0.0025));
        ctx.beginPath();
        for (var ri2 = 0; ri2 <= ringPts; ri2++) {
            var ang2 = (ri2 / ringPts) * Math.PI * 2 - ringRot * 0.7;
            var rx2 = cx + Math.cos(ang2) * ringR * 0.7;
            var rz2 = coreZ + Math.sin(ang2) * ringR * 0.4;
            var rp2 = toScr(rx2, cy, rz2);
            if (ri2 === 0) ctx.moveTo(rp2.x, rp2.y);
            else ctx.lineTo(rp2.x, rp2.y);
        }
        ctx.stroke();
        ctx.shadowBlur = 0;
        ctx.restore();

        // Rotating wireframe cube (hologram effect)
        // Core grows as more files are created (0.7 base + up to 0.5 from files)
        var rot = time * 0.0005;
        var growthFactor = Math.min(1, bldgBlocks.length / 20);
        var sz = 0.7 + growthFactor * 0.5;
        var corners = [];
        for (var ix = -1; ix <= 1; ix += 2) {
            for (var iy = -1; iy <= 1; iy += 2) {
                for (var iz = -1; iz <= 1; iz += 2) {
                    var rx = ix * sz * Math.cos(rot) - iy * sz * Math.sin(rot);
                    var ry = ix * sz * Math.sin(rot) + iy * sz * Math.cos(rot);
                    var rz = iz * sz;
                    corners.push(toScr(cx + rx * 0.5, cy + ry * 0.5, coreZ + rz * 0.5));
                }
            }
        }

        // Draw edges of the wireframe cube
        var edges = [[0,1],[2,3],[4,5],[6,7],[0,2],[1,3],[4,6],[5,7],[0,4],[1,5],[2,6],[3,7]];
        var wa = 0.4 + 0.2 * Math.sin(time * 0.003);
        ctx.strokeStyle = rgb(COL.cyan, wa);
        ctx.lineWidth = 1.6 * cam.zoom;
        ctx.shadowColor = rgb(COL.cyan, 0.6);
        ctx.shadowBlur = 10 * cam.zoom;
        for (var e = 0; e < edges.length; e++) {
            var a = corners[edges[e][0]], b = corners[edges[e][1]];
            ctx.beginPath();
            ctx.moveTo(a.x, a.y);
            ctx.lineTo(b.x, b.y);
            ctx.stroke();
        }

        // Inner diamond (holographic facets)
        var innerA = 0.14 + 0.08 * Math.sin(time * 0.002 + 1);
        var mid0 = toScr(cx, cy, coreZ + sz * 0.4);
        var mid1 = toScr(cx + sz * 0.45, cy, coreZ);
        var mid2 = toScr(cx, cy + sz * 0.45, coreZ);
        var mid3 = toScr(cx - sz * 0.45, cy, coreZ);
        var mid4 = toScr(cx, cy - sz * 0.45, coreZ);

        ctx.fillStyle = rgb(COL.blue, innerA);
        ctx.beginPath();
        ctx.moveTo(mid0.x, mid0.y); ctx.lineTo(mid1.x, mid1.y);
        ctx.lineTo(mid2.x, mid2.y); ctx.closePath(); ctx.fill();
        ctx.beginPath();
        ctx.moveTo(mid0.x, mid0.y); ctx.lineTo(mid2.x, mid2.y);
        ctx.lineTo(mid3.x, mid3.y); ctx.closePath(); ctx.fill();
        ctx.fillStyle = rgb(COL.cyan, innerA * 0.8);
        ctx.beginPath();
        ctx.moveTo(mid0.x, mid0.y); ctx.lineTo(mid3.x, mid3.y);
        ctx.lineTo(mid4.x, mid4.y); ctx.closePath(); ctx.fill();
        ctx.beginPath();
        ctx.moveTo(mid0.x, mid0.y); ctx.lineTo(mid4.x, mid4.y);
        ctx.lineTo(mid1.x, mid1.y); ctx.closePath(); ctx.fill();

        // Horizontal scan line (sweeping through the hologram)
        var scanZ = coreZ - sz * 0.4 + ((time * 0.001) % 1) * sz * 0.8;
        var scanL = toScr(cx - sz * 0.5, cy, scanZ);
        var scanR = toScr(cx + sz * 0.5, cy, scanZ);
        ctx.strokeStyle = rgb(COL.cyan, 0.25);
        ctx.lineWidth = 1 * cam.zoom;
        ctx.beginPath();
        ctx.moveTo(scanL.x, scanL.y);
        ctx.lineTo(scanR.x, scanR.y);
        ctx.stroke();

        // Radial glow around the core
        var glowR = (32 + 10 * Math.sin(time * 0.002)) * cam.zoom;
        var glow = ctx.createRadialGradient(p.x, p.y, 0, p.x, p.y, glowR);
        glow.addColorStop(0, rgb(COL.cyan, 0.18));
        glow.addColorStop(0.4, rgb(COL.blue, 0.08));
        glow.addColorStop(1, rgb(COL.blue, 0));
        ctx.fillStyle = glow;
        ctx.beginPath(); ctx.arc(p.x, p.y, glowR, 0, Math.PI * 2); ctx.fill();

        ctx.shadowBlur = 0;

        // Project name label floating above
        if (cam.zoom > 0.4) {
            var lp = toScr(cx, cy, coreZ + sz + 0.5);
            ctx.save();
            ctx.font = "bold " + Math.round(13 * cam.zoom) + "px 'JetBrains Mono', monospace";
            ctx.textAlign = "center";
            ctx.textBaseline = "bottom";
            ctx.shadowColor = rgb(COL.cyan, 0.5);
            ctx.shadowBlur = 8 * cam.zoom;
            ctx.fillStyle = rgb(COL.cyan, 0.85);
            ctx.fillText(projName, lp.x, lp.y);
            ctx.shadowBlur = 0;
            // File count subtitle
            if (bldgBlocks.length > 0) {
                var sp = toScr(cx, cy, coreZ + sz + 0.15);
                ctx.font = Math.round(8 * cam.zoom) + "px 'JetBrains Mono', monospace";
                ctx.fillStyle = rgb(COL.dim, 0.6);
                ctx.fillText(bldgBlocks.length + " files", sp.x, sp.y);
            }
            ctx.restore();
        }
    }

    // -- File type color mapping --
    function fileTypeColor(name) {
        var ext = (name || "").split(".").pop().toLowerCase();
        if (ext === "py") return COL.blue;
        if (ext === "tsx" || ext === "ts" || ext === "jsx") return COL.yellow;
        if (ext === "js") return COL.yellow;
        if (ext === "json" || ext === "yml" || ext === "yaml" || ext === "toml") return COL.purple;
        if (ext === "md" || ext === "txt") return COL.text;
        if (ext === "css" || ext === "scss") return COL.cyan;
        if (ext === "html") return COL.red;
        if (name.indexOf("Dockerfile") >= 0 || name.indexOf("docker") >= 0) return COL.cyan;
        if (name.indexOf("test") >= 0) return COL.green;
        return COL.blue;
    }

    // -- Building Grid System --
    // Classify file into building layer: 0=foundation, 1=core, 2=shell, 3=roof
    function fileLayer(name) {
        var n = (name || "").toLowerCase();
        var ext = n.split(".").pop();
        // Foundation: config, package, env, docker, yaml, json, toml
        if (ext === "json" || ext === "yaml" || ext === "yml" || ext === "toml" ||
            n.indexOf("dockerfile") >= 0 || n.indexOf("docker-compose") >= 0 ||
            n.indexOf("package") >= 0 || n.indexOf("requirements") >= 0 ||
            n.indexOf(".env") >= 0 || n.indexOf("config") >= 0) return 0;
        // Roof: tests, CI
        if (n.indexOf("test") >= 0 || n.indexOf("spec") >= 0 ||
            n.indexOf("ci.yml") >= 0 || n.indexOf(".github") >= 0) return 3;
        // Shell: frontend (tsx, jsx, css, html)
        if (ext === "tsx" || ext === "jsx" || ext === "css" || ext === "scss" || ext === "html") return 2;
        // Core: backend logic (py, js, ts, go, rs, sql)
        return 1;
    }

    // Initialize building grid (called once when first file arrives)
    function initBuildingGrid() {
        if (bldgGrid) return;
        bldgGrid = [];
        for (var x = 0; x < BLDG_W; x++) {
            bldgGrid[x] = [];
            for (var y = 0; y < BLDG_D; y++) {
                bldgGrid[x][y] = [];
                for (var z = 0; z < BLDG_MAX_H; z++) {
                    // Only allocate slots within pyramid bounds
                    bldgGrid[x][y][z] = isInPyramid(x, y, z) ? null : undefined;
                }
            }
        }
        bldgNextSlot = 0;
    }

    // Allocate a grid slot for a file, return block object
    function allocateBlock(filename, agentId) {
        if (bldgFileMap[filename]) {
            // File already has a block - re-activate it (re-edit)
            var existing = bldgFileMap[filename];
            existing.stateTime = performance.now();
            if (existing.state === "solid" || existing.state === "failed") {
                existing.state = "picked";
                existing.agent = agentId;
            }
            return existing;
        }

        initBuildingGrid();
        var layer = fileLayer(filename);
        var color = fileTypeColor(filename);

        // Bottom-up fill: pack blocks from z:0 upward so the pyramid
        // visibly grows layer by layer (file type only affects color, not placement)
        var slot = null;
        for (var z = 0; z < BLDG_MAX_H && !slot; z++) {
            var pl = PYRAMID[z];
            if (!pl) continue;
            var ox = Math.floor((BLDG_W - pl.w) / 2);
            var oy = Math.floor((BLDG_D - pl.d) / 2);
            for (var xi = ox; xi < ox + pl.w && !slot; xi++) {
                for (var yi = oy; yi < oy + pl.d && !slot; yi++) {
                    if (bldgGrid[xi][yi][z] === null) {
                        slot = { x: xi, y: yi, z: z };
                    }
                }
            }
        }
        if (!slot) return null; // building full

        // World position of this block
        var bOfsX = BUILD_CX - (BLDG_W * BLDG_BLOCK_SZ) / 2;
        var bOfsY = BUILD_CY - (BLDG_D * BLDG_BLOCK_SZ) / 2;

        var block = {
            gx: slot.x, gy: slot.y, gz: slot.z,
            wx: bOfsX + slot.x * BLDG_BLOCK_SZ,
            wy: bOfsY + slot.y * BLDG_BLOCK_SZ,
            wz: slot.z * BLDG_BLOCK_SZ,
            filename: filename,
            color: color,
            state: "ghost",      // ghost|picked|working|returning|placed|testing|solid|failed
            opacity: 0.12,       // current render opacity
            targetOpacity: 0.12, // ghost default
            stateTime: performance.now(),
            agent: agentId || null,
            layer: layer
        };

        bldgGrid[slot.x][slot.y][slot.z] = block;
        bldgBlocks.push(block);
        bldgFileMap[filename] = block;
        return block;
    }

    // Transition a block to a new state
    function blockSetState(block, newState, agentId) {
        if (!block) return;
        block.state = newState;
        block.stateTime = performance.now();
        if (agentId !== undefined) block.agent = agentId;

        if (newState === "ghost") block.targetOpacity = 0.12;
        else if (newState === "picked") block.targetOpacity = 0.0;  // disappears from grid
        else if (newState === "working") block.targetOpacity = 0.0;
        else if (newState === "returning") block.targetOpacity = 0.0;
        else if (newState === "placed") {
            block.targetOpacity = 0.85;
            // Placement particles
            var bp = toScr(block.wx + BLDG_BLOCK_SZ/2, block.wy + BLDG_BLOCK_SZ/2, block.wz + BLDG_BLOCK_SZ/2);
            spawnBurst(bp.x, bp.y, block.color, 8, 30, 0.6);
            triggerShake(2);
        }
        else if (newState === "testing") block.targetOpacity = 0.75;
        else if (newState === "solid") block.targetOpacity = 0.92;
        else if (newState === "failed") {
            block.targetOpacity = 0.9;
            block.color = COL.red;
            var fp = toScr(block.wx + BLDG_BLOCK_SZ/2, block.wy + BLDG_BLOCK_SZ/2, block.wz + BLDG_BLOCK_SZ/2);
            spawnBurst(fp.x, fp.y, COL.red, 6, 25, 0.5);
        }
    }

    // Draw the entire building structure (painter's algorithm: back-to-front, bottom-to-top)
    function drawBuilding(time) {
        if (!bldgGrid || bldgBlocks.length === 0) return;

        var bOfsX = BUILD_CX - (BLDG_W * BLDG_BLOCK_SZ) / 2;
        var bOfsY = BUILD_CY - (BLDG_D * BLDG_BLOCK_SZ) / 2;
        var bs = BLDG_BLOCK_SZ;
        var gap = 0.02;  // small gap between blocks

        // Find max allocated Z for scaffolding
        var maxZ = 0;
        bldgBlocks.forEach(function(b) { if (b.gz > maxZ) maxZ = b.gz; });

        // Foundation plate under the building (subtle ground plane)
        var plateA = 0.08 + 0.02 * Math.sin(time * 0.001);
        var pm = 0.12;  // margin
        var p0 = toScr(bOfsX - pm, bOfsY - pm, -0.02);
        var p1 = toScr(bOfsX + BLDG_W*bs + pm, bOfsY - pm, -0.02);
        var p2 = toScr(bOfsX + BLDG_W*bs + pm, bOfsY + BLDG_D*bs + pm, -0.02);
        var p3 = toScr(bOfsX - pm, bOfsY + BLDG_D*bs + pm, -0.02);
        ctx.fillStyle = rgb(COL.cyan, plateA);
        ctx.beginPath();
        ctx.moveTo(p0.x,p0.y); ctx.lineTo(p1.x,p1.y);
        ctx.lineTo(p2.x,p2.y); ctx.lineTo(p3.x,p3.y);
        ctx.closePath(); ctx.fill();
        // Foundation border glow
        ctx.strokeStyle = rgb(COL.cyan, plateA * 2.5);
        ctx.lineWidth = 1;
        ctx.stroke();

        // Draw ghost wireframe for unoccupied pyramid slots (shows the blueprint)
        var totalSlots = 0, filledSlots = 0;
        for (var z = 0; z <= Math.min(maxZ + 1, BLDG_MAX_H - 1); z++) {
            for (var x = 0; x < BLDG_W; x++) {
                for (var y = 0; y < BLDG_D; y++) {
                    if (!isInPyramid(x, y, z)) continue;
                    totalSlots++;
                    var block = bldgGrid[x][y][z];
                    var wx = bOfsX + x * bs, wy = bOfsY + y * bs, wz = z * bs;

                    if (!block) {
                        // Empty ghost slot — translucent wireframe
                        var ghostA = 0.08 + 0.03 * Math.sin(time * 0.002 + x + y + z);
                        // Only draw wireframe edges (no solid fill for cleaner look)
                        ctx.strokeStyle = rgb(COL.cyan, ghostA * 1.8);
                        ctx.lineWidth = 0.6;
                        // Top face outline
                        var c0 = toScr(wx + gap, wy + gap, wz + bs - gap);
                        var c1 = toScr(wx + bs - gap, wy + gap, wz + bs - gap);
                        var c2 = toScr(wx + bs - gap, wy + bs - gap, wz + bs - gap);
                        var c3 = toScr(wx + gap, wy + bs - gap, wz + bs - gap);
                        ctx.beginPath();
                        ctx.moveTo(c0.x,c0.y); ctx.lineTo(c1.x,c1.y);
                        ctx.lineTo(c2.x,c2.y); ctx.lineTo(c3.x,c3.y);
                        ctx.closePath(); ctx.stroke();
                        // Vertical edges (only front two for depth)
                        var b1 = toScr(wx + bs - gap, wy + gap, wz + gap);
                        var b2 = toScr(wx + bs - gap, wy + bs - gap, wz + gap);
                        var b3 = toScr(wx + gap, wy + bs - gap, wz + gap);
                        ctx.beginPath(); ctx.moveTo(c1.x,c1.y); ctx.lineTo(b1.x,b1.y); ctx.stroke();
                        ctx.beginPath(); ctx.moveTo(c2.x,c2.y); ctx.lineTo(b2.x,b2.y); ctx.stroke();
                        ctx.beginPath(); ctx.moveTo(c3.x,c3.y); ctx.lineTo(b3.x,b3.y); ctx.stroke();
                        continue;
                    }

                    filledSlots++;
                    // Animate opacity toward target
                    block.opacity = lerp(block.opacity, block.targetOpacity, 0.06);

                    if (block.opacity < 0.02) continue;  // invisible (picked up)

                    var age = (performance.now() - block.stateTime) / 1000;
                    var col = block.color;

                    // Draw the block cube
                    drawIsoCube(wx + gap, wy + gap, wz + gap, bs - gap*2, bs - gap*2, bs - gap*2, col, block.opacity);

                    // State-specific effects
                    if (block.state === "placed" && age < 3) {
                        // Bright glow on freshly placed blocks
                        var glowA = (1 - age / 3) * 0.35;
                        var gp = toScr(wx + bs/2, wy + bs/2, wz + bs/2);
                        var gr = ctx.createRadialGradient(gp.x, gp.y, 0, gp.x, gp.y, 8 * cam.zoom);
                        gr.addColorStop(0, rgb(col, glowA));
                        gr.addColorStop(1, rgb(col, 0));
                        ctx.fillStyle = gr;
                        ctx.beginPath(); ctx.arc(gp.x, gp.y, 8 * cam.zoom, 0, Math.PI * 2); ctx.fill();
                        // Auto-solidify after 3 seconds
                        if (age > 2.5 && block.state === "placed") block.state = "solid";
                    }

                    if (block.state === "testing") {
                        // Pulsing yellow outline
                        var testA = 0.3 + 0.2 * Math.sin(time * 0.008);
                        ctx.strokeStyle = rgb(COL.yellow, testA);
                        ctx.lineWidth = 2;
                        var tc0 = toScr(wx, wy, wz + bs);
                        var tc1 = toScr(wx + bs, wy, wz + bs);
                        var tc2 = toScr(wx + bs, wy + bs, wz + bs);
                        var tc3 = toScr(wx, wy + bs, wz + bs);
                        ctx.beginPath();
                        ctx.moveTo(tc0.x,tc0.y); ctx.lineTo(tc1.x,tc1.y);
                        ctx.lineTo(tc2.x,tc2.y); ctx.lineTo(tc3.x,tc3.y);
                        ctx.closePath(); ctx.stroke();
                    }

                    if (block.state === "failed") {
                        // Red pulsing + crack lines
                        var failPulse = 0.15 + 0.1 * Math.sin(time * 0.006);
                        var cfp = toScr(wx + bs/2, wy + bs/2, wz + bs/2);
                        ctx.fillStyle = rgb(COL.red, failPulse);
                        ctx.beginPath(); ctx.arc(cfp.x, cfp.y, 6 * cam.zoom, 0, Math.PI * 2); ctx.fill();
                        // Crack lines
                        ctx.strokeStyle = rgb([40,10,10], 0.6);
                        ctx.lineWidth = 1;
                        var crk = toScr(wx + bs*0.3, wy + gap, wz + bs*0.7);
                        var crk2 = toScr(wx + bs*0.7, wy + gap, wz + bs*0.3);
                        ctx.beginPath(); ctx.moveTo(crk.x, crk.y); ctx.lineTo(crk2.x, crk2.y); ctx.stroke();
                    }

                    // File label on solid/placed blocks
                    if (block.opacity > 0.5 && cam.zoom > 0.7 && (block.state === "solid" || block.state === "placed")) {
                        var lp = toScr(wx + bs/2, wy + bs/2, wz + bs + 0.05);
                        ctx.fillStyle = rgb(COL.text, block.opacity * 0.6);
                        ctx.font = Math.round(6 * cam.zoom) + "px monospace";
                        ctx.textAlign = "center"; ctx.textBaseline = "bottom";
                        var label = block.filename.length > 12 ? block.filename.substring(0, 10) + ".." : block.filename;
                        ctx.fillText(label, lp.x, lp.y);
                    }
                }
            }
        }

        // Scaffolding following pyramid shape per layer
        if (maxZ > 0) {
            var scaffA = 0.2;
            ctx.strokeStyle = rgb(COL.metalLt, scaffA);
            ctx.lineWidth = 0.7;
            for (var sz = 0; sz <= Math.min(maxZ, BLDG_MAX_H - 1); sz++) {
                var pl = PYRAMID[sz];
                if (!pl) continue;
                var ox = Math.floor((BLDG_W - pl.w) / 2);
                var oy = Math.floor((BLDG_D - pl.d) / 2);
                var lx0 = bOfsX + ox * bs, ly0 = bOfsY + oy * bs;
                var lx1 = lx0 + pl.w * bs, ly1 = ly0 + pl.d * bs;
                var hz = (sz + 1) * bs;
                // Horizontal braces at top of this layer
                var h0 = toScr(lx0, ly0, hz);
                var h1 = toScr(lx1, ly0, hz);
                var h2 = toScr(lx1, ly1, hz);
                var h3 = toScr(lx0, ly1, hz);
                ctx.beginPath(); ctx.moveTo(h0.x, h0.y); ctx.lineTo(h1.x, h1.y); ctx.stroke();
                ctx.beginPath(); ctx.moveTo(h1.x, h1.y); ctx.lineTo(h2.x, h2.y); ctx.stroke();
                // Vertical poles at layer corners
                var hzb = sz * bs;
                [[lx0,ly0],[lx1,ly0],[lx0,ly1],[lx1,ly1]].forEach(function(c) {
                    var sb = toScr(c[0], c[1], hzb);
                    var st = toScr(c[0], c[1], hz);
                    ctx.beginPath(); ctx.moveTo(sb.x, sb.y); ctx.lineTo(st.x, st.y); ctx.stroke();
                });
            }
        }
    }

    // Draw supply pile (raw blocks at the edge of platform)
    function drawSupplyPile(time) {
        if (bldgBlocks.length === 0) return;
        var bob = Math.sin(time * 0.002) * 0.03;
        // Stack of 3 raw blocks
        for (var si = 0; si < 3; si++) {
            var sx = SUPPLY_WX + (si % 2) * 0.3;
            var sy = SUPPLY_WY + Math.floor(si / 2) * 0.3;
            var sz = si * 0.35 + bob;
            drawIsoCube(sx, sy, sz, 0.4, 0.4, 0.32, COL.metalLt, 0.4 + 0.1 * Math.sin(time * 0.003 + si));
        }
        // Label
        if (cam.zoom > 0.5) {
            var lp = toScr(SUPPLY_WX + 0.3, SUPPLY_WY + 0.15, 1.3);
            ctx.fillStyle = rgb(COL.dim, 0.5);
            ctx.font = Math.round(7 * cam.zoom) + "px monospace";
            ctx.textAlign = "center"; ctx.textBaseline = "bottom";
            ctx.fillText("supply", lp.x, lp.y);
        }
    }

    // Legacy compatibility: addTower now allocates a building block
    function addTower(filename, agentColor) {
        allocateBlock(filename, null);
    }

    // -- Voxel Bot (isometric robot character) --
    // Detect agent role from name for accessories
    function detectRole(name) {
        var n = (name || "").toLowerCase();
        if (n.indexOf("research") >= 0 || n.indexOf("explor") >= 0) return "researcher";
        if (n.indexOf("frontend") >= 0 || n.indexOf("ui") >= 0 || n.indexOf("design") >= 0) return "designer";
        if (n.indexOf("backend") >= 0 || n.indexOf("coder") >= 0 || (n.indexOf("dev") >= 0 && n.indexOf("devops") < 0)) return "coder";
        if (n.indexOf("test") >= 0 || n.indexOf("qa") >= 0) return "tester";
        if (n.indexOf("architect") >= 0 || n.indexOf("plan") >= 0 || n.indexOf("lead") >= 0) return "architect";
        if (n.indexOf("devops") >= 0 || n.indexOf("infra") >= 0 || n.indexOf("ci") >= 0) return "devops";
        if (n.indexOf("doc") >= 0 || n.indexOf("writ") >= 0) return "writer";
        return "worker";
    }

    // Character dimensions (like reference: big cube body with stubby legs)
    var BOT_BW = 0.95, BOT_BD = 0.72, BOT_BH = 1.20;
    var BOT_LW = 0.28, BOT_LD = 0.25, BOT_LH = 0.34;

    function drawBot(a, time) {
        if (a.opacity < 0.01) return;
        var wx = a.wx, wy = a.wy;
        var bob = a.status === "working" ? Math.sin(time * 0.003) * 0.07 : 0;
        bob += (a.buildBounce || 0);
        bob += (a.hopHeight || 0);  // hopping movement height
        // Main agent is full size, subagents are 70% scale
        var agentScale = a.isMain ? 1.0 : 0.70;
        // Squash/stretch dimensions
        var sy = (a.squashY || 1) * agentScale, sx = (a.squashX || 1) * agentScale;
        var bw = BOT_BW * sx, bd = BOT_BD * sx, bh = BOT_BH * sy;
        var lw = BOT_LW * sx, ld = BOT_LD * sx, lh = BOT_LH * sy;

        ctx.save();
        ctx.globalAlpha = a.opacity;
        var col = a.color;
        var darkCol = shade(col, 0.75);
        var topZ = lh + bh + bob;

        // Ground shadow
        var sp = toScr(wx + bw/2, wy + bd/2, 0);
        ctx.fillStyle = rgb([0,0,0], 0.18);
        ctx.beginPath();
        ctx.ellipse(sp.x, sp.y, TILE_W * 0.38 * cam.zoom, TILE_H * 0.22 * cam.zoom, 0, 0, Math.PI * 2);
        ctx.fill();

        // Working glow aura
        if (a.status === "working" && a.glow > 0.02) {
            var gp = toScr(wx + bw/2, wy + bd/2, lh + bh/2 + bob);
            var glowR = TILE_W * 0.8 * cam.zoom;
            var grd = ctx.createRadialGradient(gp.x, gp.y, 0, gp.x, gp.y, glowR);
            grd.addColorStop(0, rgb(col, 0.10 * a.glow));
            grd.addColorStop(1, rgb(col, 0));
            ctx.fillStyle = grd;
            ctx.beginPath(); ctx.arc(gp.x, gp.y, glowR, 0, Math.PI * 2); ctx.fill();
        }

        // --- Character body (one big block with legs, like reference image) ---

        // Legs (two stubby cubes, slightly apart, darker shade)
        var legGap = 0.15;
        var legY = wy + (bd - ld) / 2;
        // Leg walk animation
        var legBob = a.status === "working" ? Math.sin(time * 0.006) * 0.04 : 0;
        drawIsoCube(wx + legGap, legY, bob + legBob, lw, ld, lh, darkCol, a.opacity);
        drawIsoCube(wx + bw - lw - legGap, legY, bob - legBob, lw, ld, lh, darkCol, a.opacity);

        // Main body block (head+torso as ONE piece like the reference)
        drawIsoCube(wx, wy, lh + bob, bw, bd, bh, col, a.opacity);

        // Belly highlight (lighter stripe on front)
        drawIsoCube(wx + 0.15, wy - 0.01, lh + bh * 0.25 + bob, bw - 0.30, 0.04, bh * 0.22, shade(col, 1.25), a.opacity * 0.5);

        // --- Eyes (on the "front" face = y-min face = right side of screen) ---
        var eyeH = lh + bh * 0.68 + bob;
        var eyeSpX = bw * 0.22;
        var eyeOfs = 0.03;  // slightly forward
        var eL = toScr(wx + bw/2 - eyeSpX, wy - eyeOfs, eyeH);
        var eR = toScr(wx + bw/2 + eyeSpX, wy - eyeOfs, eyeH);

        // Eye blink timer (random blinks every 3-7 seconds)
        if (!a._blinkTimer) a._blinkTimer = 3 + Math.random() * 4;
        if (!a._blinkPhase) a._blinkPhase = 0;
        a._blinkTimer -= 0.016;
        if (a._blinkTimer <= 0) {
            a._blinkPhase = 1;
            a._blinkTimer = 3 + Math.random() * 4;
        }
        if (a._blinkPhase > 0) a._blinkPhase = Math.max(0, a._blinkPhase - 0.12);
        var blinkSqueeze = a._blinkPhase > 0.5 ? 1 - (a._blinkPhase - 0.5) * 2 : a._blinkPhase * 2;
        var eyeScaleY = 1 - blinkSqueeze * 0.85;

        // White part — scale with zoom
        var eyeR_sz = 4.5 * cam.zoom;
        ctx.fillStyle = rgb(COL.white, a.opacity * 0.95);
        if (eyeScaleY > 0.1) {
            ctx.save();
            ctx.beginPath(); ctx.ellipse(eL.x, eL.y, eyeR_sz, eyeR_sz * eyeScaleY, 0, 0, Math.PI * 2); ctx.fill();
            ctx.beginPath(); ctx.ellipse(eR.x, eR.y, eyeR_sz, eyeR_sz * eyeScaleY, 0, 0, Math.PI * 2); ctx.fill();
            ctx.restore();
        } else {
            // Fully closed — thin line
            ctx.strokeStyle = rgb(COL.white, a.opacity * 0.5);
            ctx.lineWidth = 1.5 * cam.zoom;
            ctx.beginPath(); ctx.moveTo(eL.x - eyeR_sz, eL.y); ctx.lineTo(eL.x + eyeR_sz, eL.y); ctx.stroke();
            ctx.beginPath(); ctx.moveTo(eR.x - eyeR_sz, eR.y); ctx.lineTo(eR.x + eyeR_sz, eR.y); ctx.stroke();
        }
        // Pupils (look slightly down-right when working) — only visible when eyes open
        if (eyeScaleY > 0.3) {
            var pupOfsX = a.status === "working" ? 0.8 * cam.zoom : 0;
            var pupOfsY = a.status === "working" ? 0.5 * cam.zoom : 0;
            ctx.fillStyle = rgb(COL.bg, a.opacity);
            var pupR = 2.2 * cam.zoom;
            ctx.beginPath(); ctx.arc(eL.x + pupOfsX, eL.y + pupOfsY, pupR, 0, Math.PI * 2); ctx.fill();
            ctx.beginPath(); ctx.arc(eR.x + pupOfsX, eR.y + pupOfsY, pupR, 0, Math.PI * 2); ctx.fill();
            // Eye shine
            ctx.fillStyle = rgb(COL.white, a.opacity * 0.8);
            var shR = 1.2 * cam.zoom;
            ctx.beginPath(); ctx.arc(eL.x - 1 * cam.zoom, eL.y - 1.5 * cam.zoom, shR, 0, Math.PI * 2); ctx.fill();
            ctx.beginPath(); ctx.arc(eR.x - 1 * cam.zoom, eR.y - 1.5 * cam.zoom, shR, 0, Math.PI * 2); ctx.fill();
        }

        // Mouth (small line, happy when completed)
        var mouthP = toScr(wx + bw/2, wy - eyeOfs, lh + bh * 0.44 + bob);
        ctx.strokeStyle = rgb(shade(col, 0.35), a.opacity * 0.7);
        ctx.lineWidth = 1.5 * cam.zoom;
        ctx.lineCap = "round";
        ctx.beginPath();
        if (a.status === "completed") {
            ctx.arc(mouthP.x, mouthP.y - 1.5 * cam.zoom, 4 * cam.zoom, 0.1 * Math.PI, 0.9 * Math.PI);
        } else {
            ctx.moveTo(mouthP.x - 3 * cam.zoom, mouthP.y); ctx.lineTo(mouthP.x + 3 * cam.zoom, mouthP.y);
        }
        ctx.stroke();

        // --- Role-specific accessories ---
        var role = detectRole(a.name);

        if (role === "coder") {
            // Glasses (two rectangles over eyes + bridge)
            ctx.strokeStyle = rgb(COL.white, a.opacity * 0.9);
            ctx.lineWidth = 2;
            ctx.strokeRect(eL.x - 8, eL.y - 6, 16, 12);
            ctx.strokeRect(eR.x - 8, eR.y - 6, 16, 12);
            ctx.beginPath(); ctx.moveTo(eL.x + 8, eL.y); ctx.lineTo(eR.x - 8, eR.y); ctx.stroke();
            // Floating terminal screen when working
            if (a.status === "working") {
                var scP = toScr(wx + bw + 0.6, wy + bd * 0.3, lh + bh * 0.6 + bob);
                ctx.fillStyle = rgb(COL.surface, 0.9);
                ctx.fillRect(scP.x - 18, scP.y - 14, 36, 28);
                ctx.strokeStyle = rgb(a.color, 0.5);
                ctx.lineWidth = 1.5;
                ctx.strokeRect(scP.x - 18, scP.y - 14, 36, 28);
                ctx.fillStyle = rgb(COL.green, 0.8);
                for (var li = 0; li < 4; li++) {
                    ctx.fillRect(scP.x - 13, scP.y - 9 + li * 6, 10 + Math.sin(time * 0.008 + li) * 8, 2.5);
                }
            }
        }

        else if (role === "researcher") {
            // Magnifying glass held to the side
            var mgP = toScr(wx + bw + 0.4, wy + bd * 0.3, lh + bh * 0.35 + bob);
            ctx.strokeStyle = rgb(COL.cyan, a.opacity * 0.9);
            ctx.lineWidth = 2.5;
            ctx.beginPath(); ctx.arc(mgP.x, mgP.y, 11, 0, Math.PI * 2); ctx.stroke();
            ctx.beginPath(); ctx.moveTo(mgP.x + 7, mgP.y + 7); ctx.lineTo(mgP.x + 16, mgP.y + 16); ctx.stroke();
            // Glint on lens
            ctx.fillStyle = rgb(COL.cyan, 0.25 + 0.2 * Math.sin(time * 0.004));
            ctx.beginPath(); ctx.arc(mgP.x, mgP.y, 10, 0, Math.PI * 2); ctx.fill();
            // Antenna on top
            drawIsoCube(wx + bw * 0.45, wy + bd * 0.35, topZ, 0.08, 0.08, 0.45, COL.metalLt, a.opacity);
            var tipP = toScr(wx + bw * 0.48, wy + bd * 0.38, topZ + 0.45);
            ctx.fillStyle = rgb(COL.cyan, (0.5 + 0.4 * Math.sin(time * 0.005)) * a.opacity);
            ctx.beginPath(); ctx.arc(tipP.x, tipP.y, 4, 0, Math.PI * 2); ctx.fill();
        }

        else if (role === "designer") {
            // Beret (tilted flat cube on top)
            drawIsoCube(wx - 0.15, wy + 0.08, topZ, bw * 0.8, bd * 0.7, 0.22, shade(col, 1.3), a.opacity);
            drawIsoCube(wx + bw * 0.3, wy + bd * 0.3, topZ + 0.22, 0.18, 0.18, 0.15, shade(col, 1.4), a.opacity);
            // Paintbrush when working
            if (a.status === "working") {
                var brP = toScr(wx + bw + 0.45, wy + bd * 0.5, lh + bh * 0.55 + bob);
                ctx.strokeStyle = rgb(COL.yellow, 0.8);
                ctx.lineWidth = 3;
                ctx.beginPath(); ctx.moveTo(brP.x, brP.y); ctx.lineTo(brP.x + 6, brP.y - 20); ctx.stroke();
                ctx.fillStyle = rgb(COL.red, 0.9);
                ctx.beginPath(); ctx.arc(brP.x + 7, brP.y - 22, 4.5, 0, Math.PI * 2); ctx.fill();
                // Paint splat particles
                if (Math.random() < 0.04) {
                    cParticles.push({ x: brP.x + 7, y: brP.y - 22,
                        vx: (Math.random()-0.5)*50, vy: -Math.random()*35,
                        color: [COL.red, COL.yellow, COL.blue][Math.floor(Math.random()*3)],
                        life: 0.6, maxLife: 0.6, size: 2.5 });
                }
            }
        }

        else if (role === "tester") {
            // Hard hat (wider flat cube, yellow with stripe)
            drawIsoCube(wx - 0.12, wy - 0.08, topZ, bw + 0.24, bd + 0.16, 0.24, COL.yellow, a.opacity);
            drawIsoCube(wx + bw * 0.18, wy - 0.09, topZ + 0.24, bw * 0.65, bd * 0.35, 0.10, shade(COL.yellow, 0.8), a.opacity);
            // Clipboard when working
            if (a.status === "working") {
                var cbP = toScr(wx - 0.55, wy + bd * 0.5, lh + bh * 0.45 + bob);
                ctx.fillStyle = rgb(COL.surface, 0.85);
                ctx.fillRect(cbP.x - 12, cbP.y - 15, 24, 30);
                ctx.strokeStyle = rgb(COL.white, 0.4);
                ctx.lineWidth = 1.5;
                ctx.strokeRect(cbP.x - 12, cbP.y - 15, 24, 30);
                ctx.strokeStyle = rgb(COL.green, 0.8);
                ctx.lineWidth = 2;
                for (var ci = 0; ci < 3; ci++) {
                    ctx.beginPath();
                    ctx.moveTo(cbP.x - 6, cbP.y - 8 + ci * 9);
                    ctx.lineTo(cbP.x - 3, cbP.y - 5 + ci * 9);
                    ctx.lineTo(cbP.x + 4, cbP.y - 10 + ci * 9);
                    ctx.stroke();
                }
            }
        }

        else if (role === "architect") {
            // Crown (3 pointed cubes on top)
            drawIsoCube(wx + bw * 0.10, wy + bd * 0.22, topZ, 0.22, 0.22, 0.42, COL.yellow, a.opacity);
            drawIsoCube(wx + bw * 0.40, wy + bd * 0.22, topZ, 0.22, 0.22, 0.60, COL.yellow, a.opacity);
            drawIsoCube(wx + bw * 0.70, wy + bd * 0.22, topZ, 0.22, 0.22, 0.42, COL.yellow, a.opacity);
            // Crown base band
            drawIsoCube(wx + bw * 0.06, wy + bd * 0.18, topZ - 0.06, bw * 0.80, bd * 0.45, 0.14, shade(COL.yellow, 0.8), a.opacity);
        }

        else if (role === "devops") {
            // Wrench held to side
            var wrP = toScr(wx + bw + 0.4, wy + bd * 0.4, lh + bh * 0.4 + bob);
            ctx.strokeStyle = rgb(COL.metalLt, a.opacity * 0.9);
            ctx.lineWidth = 3;
            ctx.beginPath(); ctx.moveTo(wrP.x, wrP.y); ctx.lineTo(wrP.x + 4, wrP.y - 18); ctx.stroke();
            ctx.lineWidth = 2.5;
            ctx.beginPath(); ctx.arc(wrP.x + 4, wrP.y - 22, 6, 0, Math.PI * 2); ctx.stroke();
            // Utility belt
            drawIsoCube(wx - 0.03, wy - 0.03, lh + bh * 0.20 + bob, bw + 0.06, bd + 0.06, 0.14, COL.metal, a.opacity * 0.75);
            // Gear icon on belt
            var gP = toScr(wx + bw/2, wy - 0.04, lh + bh * 0.27 + bob);
            ctx.strokeStyle = rgb(COL.metalLt, a.opacity * 0.7);
            ctx.lineWidth = 1.5;
            ctx.beginPath(); ctx.arc(gP.x, gP.y, 4.5, 0, Math.PI * 2); ctx.stroke();
            // Gear teeth
            for (var gt = 0; gt < 6; gt++) {
                var ga = gt * Math.PI / 3 + time * 0.002;
                ctx.beginPath();
                ctx.moveTo(gP.x + Math.cos(ga) * 4, gP.y + Math.sin(ga) * 4);
                ctx.lineTo(gP.x + Math.cos(ga) * 6.5, gP.y + Math.sin(ga) * 6.5);
                ctx.stroke();
            }
        }

        else if (role === "worker") {
            // Small antenna on top (with wobble during fidget)
            var antWobble = (a._fidgetPhase || 0) * 3;
            var antBase = toScr(wx + bw * 0.5, wy + bd * 0.3, topZ);
            var antTip = toScr(wx + bw * 0.5, wy + bd * 0.3, topZ + 0.55);
            ctx.strokeStyle = rgb(COL.metalLt, a.opacity * 0.8);
            ctx.lineWidth = 1.5;
            ctx.beginPath();
            ctx.moveTo(antBase.x, antBase.y);
            ctx.lineTo(antTip.x + Math.sin(time * 0.006 + antWobble) * 2, antTip.y);
            ctx.stroke();
            // Antenna ball
            ctx.fillStyle = rgb(a.color, a.opacity * 0.9);
            ctx.beginPath();
            ctx.arc(antTip.x + Math.sin(time * 0.006 + antWobble) * 2, antTip.y, 3 * cam.zoom, 0, Math.PI * 2);
            ctx.fill();
        }

        else if (role === "writer") {
            // Round glasses (circles instead of rectangles)
            ctx.strokeStyle = rgb(COL.white, a.opacity * 0.9);
            ctx.lineWidth = 2;
            ctx.beginPath(); ctx.arc(eL.x, eL.y, 8, 0, Math.PI * 2); ctx.stroke();
            ctx.beginPath(); ctx.arc(eR.x, eR.y, 8, 0, Math.PI * 2); ctx.stroke();
            ctx.beginPath(); ctx.moveTo(eL.x + 8, eL.y); ctx.lineTo(eR.x - 8, eR.y); ctx.stroke();
            // Pencil behind ear
            var pcP = toScr(wx + bw + 0.1, wy + bd * 0.2, lh + bh * 0.85 + bob);
            ctx.strokeStyle = rgb(COL.yellow, 0.85);
            ctx.lineWidth = 2.5;
            ctx.beginPath(); ctx.moveTo(pcP.x, pcP.y); ctx.lineTo(pcP.x + 4, pcP.y - 16); ctx.stroke();
            ctx.fillStyle = rgb(COL.red, 0.7);
            ctx.beginPath(); ctx.arc(pcP.x, pcP.y + 2, 2.5, 0, Math.PI * 2); ctx.fill();
            // Pencil tip
            ctx.fillStyle = rgb(COL.yellow, 0.5);
            ctx.beginPath(); ctx.arc(pcP.x + 4, pcP.y - 17, 1.5, 0, Math.PI * 2); ctx.fill();
        }

        // Main agent distinction — golden star above head + glow ring
        if (a.isMain) {
            // Persistent golden glow ring under main agent
            var mgp = toScr(wx + bw/2, wy + bd/2, 0);
            var mgr = TILE_W * 0.55 * cam.zoom;
            var mgg = ctx.createRadialGradient(mgp.x, mgp.y, mgr * 0.3, mgp.x, mgp.y, mgr);
            mgg.addColorStop(0, rgb([255,215,0], 0.12));
            mgg.addColorStop(1, rgb([255,215,0], 0));
            ctx.fillStyle = mgg;
            ctx.beginPath(); ctx.arc(mgp.x, mgp.y, mgr, 0, Math.PI * 2); ctx.fill();
            // Floating golden star above head
            var starP = toScr(wx + bw/2, wy + bd * 0.3, topZ + 0.7);
            var starSz = 5 * cam.zoom;
            var starFloat = Math.sin(time * 0.003) * 2;
            ctx.fillStyle = rgb([255, 215, 0], a.opacity * (0.7 + 0.2 * Math.sin(time * 0.004)));
            ctx.beginPath();
            for (var si = 0; si < 5; si++) {
                var sa = -Math.PI/2 + si * Math.PI * 2 / 5;
                var sia = sa + Math.PI / 5;
                ctx.lineTo(starP.x + Math.cos(sa) * starSz, starP.y + starFloat + Math.sin(sa) * starSz);
                ctx.lineTo(starP.x + Math.cos(sia) * starSz * 0.4, starP.y + starFloat + Math.sin(sia) * starSz * 0.4);
            }
            ctx.closePath(); ctx.fill();
        }

        // Idle fidget — slight body wobble
        if (a._fidgetPhase > 0 && a.moveState === "home") {
            var fidgetAmt = Math.sin(a._fidgetPhase * Math.PI) * 2 * cam.zoom;
            ctx.translate(fidgetAmt, 0);
        }

        // Carry block (small block above head when carrying/installing)
        if (a._carryBlock && (a.moveState === "carry_home" || a.moveState === "install" || a.moveState === "build")) {
            var carryBob = Math.sin(time * 0.008) * 0.06;
            var carryOp = a.moveState === "carry_home" ? 0.5 : 0.85;  // translucent when raw
            drawIsoCube(wx + bw * 0.3, wy + bd * 0.2, topZ + 0.3 + carryBob, 0.35, 0.28, 0.28, a._carryColor || a.color, a.opacity * carryOp);
        }

        // Error flash overlay (red tint when tool failed)
        if (a.errorFlash > 0) {
            var efp = toScr(wx + bw/2, wy + bd/2, lh + bh/2 + bob);
            var efR = TILE_W * 0.6 * cam.zoom;
            ctx.fillStyle = rgb(COL.red, a.errorFlash * 0.3);
            ctx.beginPath(); ctx.arc(efp.x, efp.y, efR, 0, Math.PI * 2); ctx.fill();
            // "!" icon above head
            if (a.errorFlash > 0.3) {
                var eip = toScr(wx + bw/2, wy, topZ + 0.6);
                ctx.fillStyle = rgb(COL.red, a.errorFlash);
                ctx.font = "bold " + Math.round(14 * cam.zoom) + "px sans-serif";
                ctx.textAlign = "center"; ctx.textBaseline = "middle";
                ctx.fillText("!", eip.x, eip.y);
            }
        }

        // Completed checkmark badge
        if (a.status === "completed") {
            var bp = toScr(wx + bw + 0.2, wy - 0.15, topZ + 0.3);
            ctx.fillStyle = rgb(COL.green, 0.9);
            ctx.beginPath(); ctx.arc(bp.x, bp.y, 12, 0, Math.PI * 2); ctx.fill();
            ctx.fillStyle = rgb(COL.bg, 1);
            ctx.font = "bold 13px sans-serif";
            ctx.textAlign = "center"; ctx.textBaseline = "middle";
            ctx.fillText("\u2713", bp.x, bp.y);
        }

        ctx.restore();
    }

    // -- Agent Labels (screen-space overlays) --
    function drawAgentLabels(time) {
        Object.keys(cAgents).forEach(function(id) {
            var a = cAgents[id];
            if (a.opacity < 0.1) return;

            // Name plate below agent (with background pill for readability)
            var np = toScr(a.wx + BOT_BW/2, a.wy + BOT_BD + 0.1, 0);
            ctx.font = "bold 11px 'JetBrains Mono', monospace";
            ctx.textAlign = "center"; ctx.textBaseline = "top";
            var nameTxt = a.name;
            var nw = ctx.measureText(nameTxt).width + 12;
            // Background pill
            ctx.fillStyle = rgb(COL.bg, a.opacity * 0.7);
            ctx.beginPath(); ctx.roundRect(np.x - nw/2, np.y, nw, 28, 4); ctx.fill();
            // Name
            ctx.fillStyle = rgb(COL.text, a.opacity * 0.95);
            ctx.fillText(nameTxt, np.x, np.y + 2);

            // Status + tool count (compact)
            var statusTxt = a.status;
            if (a.toolCount > 0) statusTxt += " \u00b7 " + a.toolCount + " tools";
            ctx.fillStyle = rgb(COL.dim, a.opacity * 0.7);
            ctx.font = "9px monospace";
            ctx.fillText(statusTxt, np.x, np.y + 16);

            // Speech bubble above head (tool or message)
            var bubbleText = "";
            var bubbleColor = COL.blue;
            var bubbleAlpha = 1;
            if (a.speechText && a.speechTime && performance.now() - a.speechTime < 6000) {
                // Recent message to another agent
                bubbleText = a.speechText;
                bubbleColor = COL.purple;
                bubbleAlpha = Math.max(0, 1 - (performance.now() - a.speechTime) / 6000);
            } else if (a.status === "completed") {
                bubbleText = "Done";
                bubbleColor = COL.green;
            } else if (a.speech && a.status === "working") {
                bubbleText = a.tool || a.speech.substring(0, 18);
            }
            if (bubbleText && cam.zoom > 0.5) {
                var bp = toScr(a.wx + BOT_BW/2, a.wy + BOT_BD * 0.3, BOT_LH + BOT_BH + 0.8);
                var txt = bubbleText.substring(0, 28);
                ctx.font = "bold " + Math.round(9 * cam.zoom) + "px monospace";
                var tw = ctx.measureText(txt).width + 14;
                var bx = bp.x - tw / 2, by = bp.y - 11, bh = 18 * cam.zoom;
                ctx.globalAlpha = a.opacity * bubbleAlpha;
                ctx.fillStyle = rgb(COL.surface, 0.92);
                ctx.beginPath(); ctx.roundRect(bx, by, tw, bh, 4); ctx.fill();
                ctx.fillStyle = rgb(bubbleColor, 0.7);
                ctx.fillRect(bx, by + 2, 2, bh - 4);
                // Pointer triangle
                ctx.fillStyle = rgb(COL.surface, 0.92);
                ctx.beginPath();
                ctx.moveTo(bp.x - 3, by + bh); ctx.lineTo(bp.x + 3, by + bh);
                ctx.lineTo(bp.x, by + bh + 4); ctx.fill();
                ctx.fillStyle = rgb(bubbleColor, 0.95);
                ctx.textAlign = "left"; ctx.textBaseline = "middle";
                ctx.fillText(txt, bx + 6, by + bh / 2);
                ctx.globalAlpha = a.opacity;
            }

            // Typing bubbles (bouncing dots when actively writing/editing)
            if (a.tool && (a.tool === "Write" || a.tool === "Edit") && a.status === "working" && !bubbleText) {
                var tbp = toScr(a.wx + BOT_BW/2, a.wy + BOT_BD * 0.3, BOT_LH + BOT_BH + 0.75);
                // Background pill
                ctx.fillStyle = rgb(COL.surface, 0.85);
                var tbw = 28 * cam.zoom, tbh = 14 * cam.zoom;
                ctx.beginPath(); ctx.roundRect(tbp.x - tbw/2, tbp.y - tbh/2, tbw, tbh, 4); ctx.fill();
                // Three bouncing dots
                for (var tdi = 0; tdi < 3; tdi++) {
                    var tdBounce = Math.sin(time * 0.006 + tdi * 0.8) * 2.5 * cam.zoom;
                    var tdx = tbp.x + (tdi - 1) * 7 * cam.zoom;
                    var tdy = tbp.y + tdBounce;
                    ctx.fillStyle = rgb(a.color || COL.cyan, 0.7);
                    ctx.beginPath(); ctx.arc(tdx, tdy, 2 * cam.zoom, 0, Math.PI * 2); ctx.fill();
                }
            }

            // Thinking indicator (spinning dots when idle at home for a while)
            if (a.thinkTimer > 2 && a.moveState === "home" && a.status === "working") {
                var tp = toScr(a.wx + BOT_BW/2, a.wy + BOT_BD * 0.3, BOT_LH + BOT_BH + 0.6);
                for (var di = 0; di < 3; di++) {
                    var da = time * 0.006 + di * (Math.PI * 2 / 3);
                    var ddx = Math.cos(da) * 7 * cam.zoom;
                    var ddy = Math.sin(da) * 3 * cam.zoom;
                    var dotA = 0.4 + 0.3 * Math.sin(da + time * 0.005);
                    ctx.fillStyle = rgb(COL.cyan, dotA);
                    ctx.beginPath();
                    ctx.arc(tp.x + ddx, tp.y + ddy - 4 * cam.zoom, 2 * cam.zoom, 0, Math.PI * 2);
                    ctx.fill();
                }
            }

            // File tags
            if (a.files && a.files.length > 0) {
                var ftxt = a.files.join(" \u00b7 ");
                if (ftxt.length > 28) ftxt = ftxt.substring(0, 28) + "...";
                ctx.fillStyle = rgb(COL.dim, 0.4);
                ctx.font = "8px monospace";
                ctx.textAlign = "center";
                ctx.fillText(ftxt, np.x, np.y + 28);
            }
        });
    }

    // -- Entity Update (with hopping movement and squash/stretch) --
    function updateEntity(a, dt, time) {
        // Initialize movement state
        if (!a.moveState) a.moveState = "home";
        if (!a.moveTimer) a.moveTimer = 2 + Math.random() * 4;
        if (!a.homeX) { a.homeX = a.twx; a.homeY = a.twy; }
        if (!a.bobPhase) a.bobPhase = Math.random() * Math.PI * 2;
        if (!a.hopPhase) a.hopPhase = 0;
        if (!a.squashY) a.squashY = 1;
        if (!a.squashX) a.squashX = 1;
        if (!a.hopHeight) a.hopHeight = 0;
        if (!a.thinkTimer) a.thinkTimer = 0;

        // Movement speed (varies by state)
        var moveSpeed = 3;
        if (a.moveState === "build" || a.moveState === "install") moveSpeed = 4;
        else if (a.moveState === "talk") moveSpeed = 5;
        else if (a.moveState === "fetch") moveSpeed = 3.5;
        else if (a.moveState === "carry_home") moveSpeed = 2.5;  // slower when carrying

        // Distance to target (are we moving?)
        var dx = a.twx - a.wx, dy = a.twy - a.wy;
        var dist = Math.sqrt(dx * dx + dy * dy);
        var isMoving = dist > 0.08;

        // Hopping movement (hop when traversing, not just sliding)
        if (isMoving) {
            a.hopPhase += dt * 8;
            a.hopHeight = Math.abs(Math.sin(a.hopPhase)) * 0.25;
            // Squash on landing (phase crosses zero)
            var phase01 = (a.hopPhase % Math.PI) / Math.PI;
            if (phase01 < 0.15) {
                a.squashY = 0.85; a.squashX = 1.12;  // squash on land
                // Footstep dust puff on landing
                if (!a._lastDust || a.hopPhase - a._lastDust > Math.PI * 0.8) {
                    a._lastDust = a.hopPhase;
                    if (cParticles.length < MAX_PARTICLES) {
                        var fp = toScr(a.wx + BOT_BW/2, a.wy + BOT_BD/2, 0.05);
                        for (var di = 0; di < 3; di++) {
                            var da = Math.random() * Math.PI * 2;
                            cParticles.push({
                                x: fp.x, y: fp.y,
                                vx: Math.cos(da) * 12, vy: Math.sin(da) * 5 - 3,
                                color: COL.dim, life: 0.4, maxLife: 0.4, size: 2 + Math.random()
                            });
                        }
                    }
                }
            } else if (phase01 > 0.4 && phase01 < 0.6) {
                a.squashY = 1.1; a.squashX = 0.92;   // stretch at peak
            } else {
                a.squashY = lerp(a.squashY, 1, dt * 12);
                a.squashX = lerp(a.squashX, 1, dt * 12);
            }
        } else {
            a.hopHeight = lerp(a.hopHeight, 0, dt * 10);
            a.squashY = lerp(a.squashY, 1, dt * 8);
            a.squashX = lerp(a.squashX, 1, dt * 8);
            a.hopPhase = 0;
        }

        a.wx = lerp(a.wx, a.twx, dt * moveSpeed);
        a.wy = lerp(a.wy, a.twy, dt * moveSpeed);

        // Agent avoidance (radial repulsion to prevent overlap)
        var aKeys = Object.keys(cAgents);
        for (var oi = 0; oi < aKeys.length; oi++) {
            var other = cAgents[aKeys[oi]];
            if (other === a) continue;
            var odx = a.wx - other.wx, ody = a.wy - other.wy;
            var oDist = Math.sqrt(odx * odx + ody * ody);
            if (oDist < 1.8 && oDist > 0.01) {
                var push = (1.8 - oDist) * 0.3 * dt;
                a.wx += (odx / oDist) * push;
                a.wy += (ody / oDist) * push;
            }
        }

        // Idle bob at home (gentle sway)
        if (a.moveState === "home") {
            a.bobPhase += dt * 1.5;
            a.twx = a.homeX + Math.sin(a.bobPhase) * 0.15;
            a.twy = a.homeY + Math.cos(a.bobPhase * 0.7) * 0.1;
        }

        a.opacity = lerp(a.opacity, a.status === "completed" ? 0.75 : 1, dt * 3);

        // Glow effect
        if (a.status === "working") {
            a.glow = 0.4 + 0.4 * Math.sin(time * 0.003);
        } else {
            a.glow = lerp(a.glow, 0, dt * 4);
        }

        // Error flash decay
        if (a.errorFlash > 0) {
            a.errorFlash = Math.max(0, a.errorFlash - dt * 2);
        }

        // Thinking indicator timer (shows when no tool_use for a while)
        if (a.status === "working" && a.moveState === "home") {
            a.thinkTimer += dt;
        } else {
            a.thinkTimer = 0;
        }

        // Idle fidgets (subtle head tilt when idle at home)
        if (!a._fidgetTimer) a._fidgetTimer = 4 + Math.random() * 6;
        if (!a._fidgetPhase) a._fidgetPhase = 0;
        a._fidgetTimer -= dt;
        if (a._fidgetTimer <= 0 && a.moveState === "home") {
            a._fidgetPhase = 1;
            a._fidgetTimer = 4 + Math.random() * 6;
        }
        if (a._fidgetPhase > 0) a._fidgetPhase = Math.max(0, a._fidgetPhase - dt * 1.2);

        // Carry block state (agent carries a block when heading to build area)
        if (a.moveState === "build" && !a._carryBlock) {
            a._carryBlock = true;
            a._carryColor = a.color;
        } else if (a.moveState !== "build") {
            a._carryBlock = false;
        }

        // Movement behavior timer
        a.moveTimer -= dt;
        if (a.moveTimer <= 0 && a.status === "working") {
            if (a.moveState === "home") {
                var buildAngle = Math.random() * Math.PI * 2;
                var buildDist = 0.8 + Math.random() * 1.0;
                a.twx = BUILD_CX + Math.cos(buildAngle) * buildDist;
                a.twy = BUILD_CY + Math.sin(buildAngle) * buildDist;
                a.moveState = "build";
                a.moveTimer = 3 + Math.random() * 4;
            } else if (a.moveState === "build") {
                var others = Object.keys(cAgents).filter(function(oid) {
                    return oid !== a.id && cAgents[oid].status === "working";
                });
                if (others.length > 0 && Math.random() < 0.35) {
                    var peer = cAgents[others[Math.floor(Math.random() * others.length)]];
                    a.twx = (a.homeX + peer.homeX) / 2;
                    a.twy = (a.homeY + peer.homeY) / 2;
                    a.moveState = "talk";
                    a.moveTimer = 1.5 + Math.random() * 2;
                } else {
                    a.twx = a.homeX;
                    a.twy = a.homeY;
                    a.moveState = "home";
                    a.moveTimer = 2 + Math.random() * 3;
                }
            } else {
                a.twx = a.homeX;
                a.twy = a.homeY;
                a.moveState = "home";
                a.moveTimer = 2 + Math.random() * 3;
            }
        } else if (a.moveTimer <= 0 && a.status !== "working") {
            a.twx = a.homeX;
            a.twy = a.homeY;
            a.moveState = "home";
            a.moveTimer = 5;
        }

        // Working particles (welding sparks when at build area)
        if (a.status === "working" && a.moveState === "build") {
            // Welding sparks (orange/white, fast, small)
            if (Math.random() < dt * 4 && cParticles.length < MAX_PARTICLES) {
                var pp = toScr(a.wx + BOT_BW/2, a.wy + BOT_BD/2, BOT_LH + BOT_BH * 0.3);
                var sparkA = Math.random() * Math.PI * 2;
                cParticles.push({
                    x: pp.x, y: pp.y,
                    vx: Math.cos(sparkA) * 45 + (Math.random()-0.5)*20,
                    vy: Math.sin(sparkA) * 30 - 25,
                    color: Math.random() > 0.3 ? COL.yellow : COL.white,
                    life: 0.3 + Math.random() * 0.2, maxLife: 0.5, size: 1 + Math.random()
                });
            }
        } else if (a.status === "working" && Math.random() < dt * 0.8 && cParticles.length < MAX_PARTICLES) {
            var pp = toScr(a.wx + BOT_BW/2, a.wy + BOT_BD/2, BOT_LH + BOT_BH * 0.6);
            var angle = Math.random() * Math.PI * 2;
            cParticles.push({
                x: pp.x + Math.cos(angle) * 10,
                y: pp.y + Math.sin(angle) * 10 - 5,
                vx: Math.cos(angle) * 15, vy: Math.sin(angle) * 15 - 12,
                color: a.color, life: 0.7, maxLife: 0.7, size: 1.5
            });
        }

        // Hammering bounce when at build area
        if (a.moveState === "build") {
            a.buildBounce = Math.abs(Math.sin(time * 0.008)) * 0.08;
        } else {
            a.buildBounce = 0;
        }
    }

    // -- Particles (screen-space) --
    function spawnBurst(x, y, color, count, speed, life) {
        var room = MAX_PARTICLES - cParticles.length;
        var n = Math.min(count, room);
        for (var i = 0; i < n; i++) {
            var angle = Math.random() * Math.PI * 2;
            var spd = speed * (0.3 + Math.random() * 0.7);
            cParticles.push({
                x: x, y: y,
                vx: Math.cos(angle) * spd, vy: Math.sin(angle) * spd,
                color: color, life: life * (0.5 + Math.random() * 0.5),
                maxLife: life, size: 1.5 + Math.random() * 3
            });
        }
    }

    // Swap-and-pop particle removal (O(N) instead of O(N^2) splice)
    function updateParticles(dt) {
        var n = cParticles.length;
        for (var i = 0; i < n; i++) {
            var p = cParticles[i];
            p.life -= dt;
            if (p.life <= 0) {
                cParticles[i] = cParticles[n - 1];
                cParticles.pop();
                n--; i--;
                continue;
            }
            p.x += p.vx * dt; p.y += p.vy * dt;
            p.vx *= 0.97; p.vy *= 0.97;
        }
    }

    function drawParticles() {
        cParticles.forEach(function(p) {
            var a = Math.max(0, p.life / p.maxLife);
            ctx.fillStyle = rgb(p.color, a * 0.8);
            ctx.beginPath(); ctx.arc(p.x, p.y, p.size * a, 0, Math.PI * 2); ctx.fill();
        });
    }

    // -- Message Arcs (computed from world positions) --
    function addArc(fromId, toId) {
        var f = cAgents[fromId], t = cAgents[toId];
        if (!f || !t) return;
        cArcs.push({ from: f, to: t, color: COL.purple, progress: 0, life: 2.5, maxLife: 2.5 });
        var tp = toScr(t.twx + 0.42, t.twy + 0.3, 1.2);
        spawnBurst(tp.x, tp.y, COL.purple, 12, 40, 0.8);
    }

    function updateArcs(dt) {
        for (var i = cArcs.length - 1; i >= 0; i--) {
            cArcs[i].progress = Math.min(cArcs[i].progress + dt * 0.6, 1);
            cArcs[i].life -= dt;
            if (cArcs[i].life <= 0) cArcs.splice(i, 1);
        }
    }

    function drawArcs() {
        cArcs.forEach(function(arc) {
            var fP = toScr(arc.from.wx + 0.42, arc.from.wy + 0.3, 1.5);
            var tP = toScr(arc.to.wx + 0.42, arc.to.wy + 0.3, 1.5);
            var mx = (fP.x + tP.x) / 2;
            var my = Math.min(fP.y, tP.y) - 50;
            var alpha = Math.min(arc.life / arc.maxLife * 2, 1);

            ctx.save();
            ctx.strokeStyle = rgb(arc.color, alpha * 0.4);
            ctx.lineWidth = 2;
            ctx.setLineDash([6, 4]);
            ctx.beginPath();
            ctx.moveTo(fP.x, fP.y);
            ctx.quadraticCurveTo(mx, my, tP.x, tP.y);
            ctx.stroke();
            ctx.setLineDash([]);

            // Leading packet (main glow ball)
            if (arc.progress < 1) {
                var t = arc.progress;
                var px = (1-t)*(1-t)*fP.x + 2*(1-t)*t*mx + t*t*tP.x;
                var py = (1-t)*(1-t)*fP.y + 2*(1-t)*t*my + t*t*tP.y;
                var g = ctx.createRadialGradient(px, py, 0, px, py, 10);
                g.addColorStop(0, rgb(arc.color, alpha * 0.6));
                g.addColorStop(1, rgb(arc.color, 0));
                ctx.fillStyle = g;
                ctx.beginPath(); ctx.arc(px, py, 10, 0, Math.PI * 2); ctx.fill();
                ctx.fillStyle = rgb(arc.color, alpha);
                ctx.beginPath(); ctx.arc(px, py, 3.5, 0, Math.PI * 2); ctx.fill();
                if (Math.random() < 0.35) {
                    cParticles.push({
                        x: px, y: py,
                        vx: (Math.random()-0.5)*25, vy: (Math.random()-0.5)*25,
                        color: arc.color, life: 0.35, maxLife: 0.35, size: 1.8
                    });
                }
            }
            // Trailing packet dots (small dots following the lead)
            for (var pi = 0; pi < 3; pi++) {
                var pt = arc.progress - (pi + 1) * 0.12;
                if (pt > 0 && pt < 1) {
                    var ppx = (1-pt)*(1-pt)*fP.x + 2*(1-pt)*pt*mx + pt*pt*tP.x;
                    var ppy = (1-pt)*(1-pt)*fP.y + 2*(1-pt)*pt*my + pt*pt*tP.y;
                    var pda = alpha * (0.5 - pi * 0.12);
                    ctx.fillStyle = rgb(arc.color, pda);
                    ctx.beginPath(); ctx.arc(ppx, ppy, 2 - pi * 0.4, 0, Math.PI * 2); ctx.fill();
                }
            }
            ctx.restore();
        });
    }

    // -- Tool Projectiles (colored blocks flying from agent to core on file writes) --
    function spawnProjectile(agentId, color) {
        var a = cAgents[agentId];
        if (!a) return;
        var start = toScr(a.wx + BOT_BW/2, a.wy + BOT_BD/2, BOT_LH + BOT_BH);
        var end = toScr(BUILD_CX, BUILD_CY, 4.5);
        cProjectiles.push({
            sx: start.x, sy: start.y, ex: end.x, ey: end.y,
            t: 0, color: color || a.color, size: 5
        });
    }

    function updateProjectiles(dt) {
        var n = cProjectiles.length;
        for (var i = 0; i < n; i++) {
            cProjectiles[i].t += dt * 1.2;
            if (cProjectiles[i].t >= 1) {
                // Impact: burst at core
                spawnBurst(cProjectiles[i].ex, cProjectiles[i].ey, cProjectiles[i].color, 8, 30, 0.5);
                cProjectiles[i] = cProjectiles[n - 1];
                cProjectiles.pop();
                n--; i--;
            }
        }
    }

    function drawProjectiles() {
        cProjectiles.forEach(function(p) {
            var t = p.t;
            var x = p.sx + (p.ex - p.sx) * t;
            var y = p.sy + (p.ey - p.sy) * t - Math.sin(t * Math.PI) * 60;  // arc upward
            var sz = p.size * cam.zoom * (0.6 + 0.4 * Math.sin(t * Math.PI));
            // Glowing block
            ctx.fillStyle = rgb(p.color, 0.9);
            ctx.fillRect(x - sz/2, y - sz/2, sz, sz);
            ctx.shadowColor = rgb(p.color, 0.6);
            ctx.shadowBlur = 6 * cam.zoom;
            ctx.fillRect(x - sz/2, y - sz/2, sz, sz);
            ctx.shadowBlur = 0;
            // Trail
            if (Math.random() < 0.6) {
                cParticles.push({
                    x: x, y: y, vx: (Math.random()-0.5)*8, vy: (Math.random()-0.5)*8,
                    color: p.color, life: 0.25, maxLife: 0.25, size: 1.5
                });
            }
        });
    }

    // -- Floating Code Fragments (ambient text rising from build area) --
    var _codeKeywords = ["async", "return", "const", "fn()", "import", "class", "if()", "for", ".map", "=>", "pub", "self", "def", "try", "await"];
    function spawnCodeFragment() {
        if (cCodeFrags.length > 6) return;
        var bx = BUILD_CX - BUILD_R + Math.random() * BUILD_R * 2;
        var by = BUILD_CY - BUILD_R + Math.random() * BUILD_R * 2;
        var p = toScr(bx, by, 0.5);
        cCodeFrags.push({
            x: p.x + (Math.random()-0.5) * 20, y: p.y,
            text: _codeKeywords[Math.floor(Math.random() * _codeKeywords.length)],
            life: 4 + Math.random() * 3, maxLife: 7,
            speed: 8 + Math.random() * 6
        });
    }

    function updateCodeFragments(dt) {
        var n = cCodeFrags.length;
        for (var i = 0; i < n; i++) {
            var f = cCodeFrags[i];
            f.y -= f.speed * dt;
            f.x += Math.sin(f.life * 0.8) * 0.3;
            f.life -= dt;
            if (f.life <= 0) {
                cCodeFrags[i] = cCodeFrags[n - 1];
                cCodeFrags.pop();
                n--; i--;
            }
        }
    }

    function drawCodeFragments() {
        cCodeFrags.forEach(function(f) {
            var a = Math.min(1, f.life / 2) * 0.25;  // very subtle
            ctx.fillStyle = rgb(COL.cyan, a);
            ctx.font = Math.round(8 * cam.zoom) + "px 'JetBrains Mono', monospace";
            ctx.textAlign = "center";
            ctx.fillText(f.text, f.x, f.y);
        });
    }

    // -- Agent Info Panel (click-to-inspect) --
    function drawAgentInfoPanel(a, time) {
        if (!a) return;
        var p = toScr(a.wx + BOT_BW/2, a.wy - 0.5, BOT_LH + BOT_BH + 1.8);
        var panelW = 180, panelH = 95;
        var px = p.x - panelW / 2, py = p.y - panelH;
        // Clamp to screen
        if (px < 5) px = 5;
        if (px + panelW > cvs.width / dpr - 5) px = cvs.width / dpr - panelW - 5;

        // Background
        ctx.fillStyle = rgb(COL.surface, 0.95);
        ctx.beginPath(); ctx.roundRect(px, py, panelW, panelH, 6); ctx.fill();
        ctx.strokeStyle = rgb(a.color, 0.5);
        ctx.lineWidth = 1.5;
        ctx.beginPath(); ctx.roundRect(px, py, panelW, panelH, 6); ctx.stroke();
        // Accent bar
        ctx.fillStyle = rgb(a.color, 0.8);
        ctx.fillRect(px, py, 3, panelH);

        // Content
        var tx = px + 12, ty = py + 16;
        ctx.textAlign = "left"; ctx.textBaseline = "middle";
        ctx.fillStyle = rgb(a.color, 1);
        ctx.font = "bold 12px 'JetBrains Mono', monospace";
        ctx.fillText(a.name, tx, ty);
        ctx.fillStyle = rgb(COL.text, 0.7);
        ctx.font = "10px 'JetBrains Mono', monospace";
        ty += 16;
        ctx.fillText("Role: " + detectRole(a.name), tx, ty);
        ty += 14;
        ctx.fillText("Status: " + (a.status || "unknown"), tx, ty);
        ty += 14;
        ctx.fillText("Tools used: " + (a.toolCount || 0), tx, ty);
        ty += 14;
        var fileList = (a.files || []).slice(0, 3).join(", ");
        if (fileList.length > 24) fileList = fileList.substring(0, 22) + "..";
        ctx.fillStyle = rgb(COL.dim, 0.7);
        ctx.font = "9px monospace";
        ctx.fillText(fileList || "no files", tx, ty);
        // Pointer triangle
        ctx.fillStyle = rgb(COL.surface, 0.95);
        ctx.beginPath();
        ctx.moveTo(p.x - 5, py + panelH); ctx.lineTo(p.x + 5, py + panelH);
        ctx.lineTo(p.x, py + panelH + 6); ctx.fill();
    }

    // -- Screen Shake Update --
    function updateShake(dt) {
        if (shake.intensity > 0.01) {
            shake.x = (Math.random() - 0.5) * shake.intensity;
            shake.y = (Math.random() - 0.5) * shake.intensity;
            shake.intensity *= Math.max(0, 1 - shake.decay * dt);
        } else {
            shake.x = 0; shake.y = 0; shake.intensity = 0;
        }
    }

    function triggerShake(intensity) {
        shake.intensity = Math.min(shake.intensity + intensity, 12);
    }

    // -- Build Progress Bar --
    function drawBuildProgress(w, h) {
        if (!state) return;
        var tasks = state.tasks || [];
        var total = tasks.length;
        if (total === 0 && bldgBlocks.length === 0) return;
        var completed = tasks.filter(function(t){return t.status==="completed";}).length;
        var pct = total > 0 ? completed / total : 0;

        var barY = 8, barH = 4, barX = 20, barW = w - 40;
        ctx.fillStyle = rgb(COL.surface, 0.8);
        ctx.beginPath(); ctx.roundRect(barX, barY, barW, barH, 2); ctx.fill();
        if (pct > 0) {
            var grd = ctx.createLinearGradient(barX, 0, barX + barW * pct, 0);
            if (pct >= 1) { grd.addColorStop(0, rgb(COL.green)); grd.addColorStop(1, rgb(COL.green)); }
            else { grd.addColorStop(0, rgb(COL.blue)); grd.addColorStop(1, rgb(COL.green)); }
            ctx.fillStyle = grd;
            ctx.beginPath(); ctx.roundRect(barX, barY, barW * pct, barH, 2); ctx.fill();
            // Gleam animation (shimmering highlight sliding across the bar)
            if (pct < 1) {
                var gleamPos = ((performance.now() * 0.0003) % 1) * barW * pct;
                var gleamW = 30;
                var gleamGrad = ctx.createLinearGradient(barX + gleamPos - gleamW/2, 0, barX + gleamPos + gleamW/2, 0);
                gleamGrad.addColorStop(0, "rgba(255,255,255,0)");
                gleamGrad.addColorStop(0.5, "rgba(255,255,255,0.25)");
                gleamGrad.addColorStop(1, "rgba(255,255,255,0)");
                ctx.fillStyle = gleamGrad;
                ctx.beginPath(); ctx.roundRect(barX, barY, barW * pct, barH, 2); ctx.fill();
            }
        }
        ctx.font = "10px monospace"; ctx.textAlign = "right";
        ctx.fillStyle = pct >= 1 ? rgb(COL.green) : rgb(COL.dim);
        ctx.fillText(pct >= 1 ? "BUILD COMPLETE" : completed + " / " + total + " tasks", w - 20, barY + barH + 14);
    }

    // -- Sync state -> canvas entities --
    function syncCanvas() {
        if (!state || !state.agents) return;
        var agents = state.agents;
        var ids = Object.keys(agents).filter(function(id) {
            return agents[id].status !== "spawning";
        });

        ids.forEach(function(id, i) {
            var a = agents[id];
            if (!cAgents[id]) {
                // Main agent gets gold color; subagents get palette colors
                var isMain = (id === "main");
                var agentColor = isMain ? [255, 215, 0] : PALETTE[(a.desk_index || i) % PALETTE.length];
                var ca = {
                    id: id, name: isMain ? "Claude" : (a.name || id),
                    color: agentColor,
                    isMain: isMain,
                    wx: BUILD_CX, wy: BUILD_CY,
                    twx: BUILD_CX, twy: BUILD_CY,
                    status: a.status || "spawning",
                    tool: a.current_tool || "", speech: a.last_summary || a.current_tool || "",
                    toolCount: a.tool_count || 0,
                    files: (agentFiles[id] || []).slice(),
                    opacity: 0, glow: 0
                };
                cAgents[id] = ca;
                layoutAgents();
                setTimeout(function() {
                    if (cAgents[id]) {
                        var p = toScr(cAgents[id].twx + 0.42, cAgents[id].twy + 0.3, 1.0);
                        spawnBurst(p.x, p.y, cAgents[id].color, 25, 80, 1);
                    }
                }, 100);
            } else {
                var ca = cAgents[id];
                var wasCompleted = ca.status === "completed";
                ca.status = a.status || ca.status;
                ca.tool = a.current_tool || "";
                ca.speech = a.last_summary || a.current_tool || "";
                ca.toolCount = a.tool_count || 0;
                ca.files = (agentFiles[id] || []).slice();
                if (!wasCompleted && ca.status === "completed") {
                    var p = toScr(ca.wx + 0.42, ca.wy + 0.3, 1.5);
                    spawnBurst(p.x, p.y, COL.green, 35, 110, 1.2);
                }
            }
        });

        Object.keys(cAgents).forEach(function(id) {
            if (ids.indexOf(id) === -1) delete cAgents[id];
        });
        layoutAgents();

        Object.keys(buildArtifacts).forEach(function(f) {
            var art = buildArtifacts[f];
            var agentColor = COL.blue;
            if (art.agent && cAgents[art.agent]) agentColor = cAgents[art.agent].color;
            addTower(f, agentColor);
        });
    }

    // -- HUD Panel Rendering --
    function renderHUD() {
        if (!state) return;
        var agents = state.agents || {};
        var agentIds = Object.keys(agents).filter(function(id) {
            return agents[id].status !== "spawning";
        });

        // Mission prompt — find user_prompt events (data is in summary field as "User: ...")
        var promptEl = $("hud-prompt");
        if (promptEl) {
            var lastPrompt = "";
            (state.events || []).forEach(function(e) {
                if (e.type === "user_prompt") {
                    var s = e.summary || "";
                    lastPrompt = s.replace(/^User:\s*/, "") || lastPrompt;
                }
            });
            promptEl.textContent = lastPrompt || "Building " + (state.project || "project") + "...";
        }

        // Team roster
        var agentEl = $("hud-agents");
        if (agentEl) {
            agentEl.innerHTML = "";
            agentIds.forEach(function(id) {
                var a = agents[id];
                var row = document.createElement("div");
                row.className = "hud-agent-row";
                var dot = document.createElement("span");
                dot.className = "hud-agent-dot";
                var ca = cAgents[id];
                dot.style.background = ca ? "rgb(" + ca.color.join(",") + ")" : "var(--text-dim)";
                var nameSpan = document.createElement("span");
                nameSpan.className = "hud-agent-name";
                nameSpan.textContent = a.name || id;
                var statusSpan = document.createElement("span");
                statusSpan.className = "hud-agent-status " + (a.status || "");
                statusSpan.textContent = a.status || "idle";
                row.appendChild(dot);
                row.appendChild(nameSpan);
                row.appendChild(statusSpan);
                // Pulse animation on recent tool use
                if (ca && ca.tool && ca.status === "working") {
                    row.style.animation = "agentPulse 1.5s ease-in-out";
                }
                agentEl.appendChild(row);
            });
            if (agentIds.length === 0) agentEl.innerHTML = '<span style="color:var(--text-dim)">No agents yet</span>';
        }

        // Tasks
        var taskEl = $("hud-tasks");
        if (taskEl) {
            taskEl.innerHTML = "";
            var tasks = state.tasks || [];
            tasks.forEach(function(t) {
                var row = document.createElement("div");
                row.style.cssText = "padding:2px 0;font-size:0.95em;display:flex;gap:4px;align-items:center;";
                var icon = t.status === "completed" ? "[x]" : t.status === "in_progress" ? "[>]" : "[ ]";
                var color = t.status === "completed" ? "var(--green)" : t.status === "in_progress" ? "var(--yellow)" : "var(--text-dim)";
                var iconSpan = document.createElement("span");
                iconSpan.style.cssText = "color:" + color + ";font-family:monospace";
                iconSpan.textContent = icon;
                var subjSpan = document.createElement("span");
                subjSpan.style.cssText = "color:var(--text);flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap";
                subjSpan.textContent = t.subject || t.id;
                row.appendChild(iconSpan);
                row.appendChild(subjSpan);
                if (t.owner) {
                    var ownerSpan = document.createElement("span");
                    ownerSpan.style.cssText = "color:var(--purple);font-size:0.85em";
                    ownerSpan.textContent = "@" + t.owner;
                    row.appendChild(ownerSpan);
                }
                taskEl.appendChild(row);
            });
            if (tasks.length === 0) taskEl.innerHTML = '<span style="color:var(--text-dim)">No tasks yet</span>';
        }

        // Stats
        var statsEl = $("hud-stats");
        if (statsEl) {
            var working = agentIds.filter(function(id) { return agents[id].status === "working"; }).length;
            var tasks = state.tasks || [];
            var tasksDone = tasks.filter(function(t) { return t.status === "completed"; }).length;
            var fileCount = Object.keys(buildArtifacts).length;
            var eventCount = (state.events || []).length;
            statsEl.innerHTML = "";
            var statData = [
                ["Agents", working + " working", "var(--yellow)"],
                ["Tasks", tasksDone + "/" + tasks.length, "var(--green)"],
                ["Files", "" + fileCount, "var(--blue)"],
                ["Events", "" + eventCount, "var(--text)"]
            ];
            statData.forEach(function(s) {
                var row = document.createElement("div"); row.className = "hud-stat-row";
                var label = document.createElement("span"); label.className = "hud-stat-label"; label.textContent = s[0];
                var val = document.createElement("span"); val.className = "hud-stat-value"; val.style.color = s[2]; val.textContent = s[1];
                row.appendChild(label); row.appendChild(val); statsEl.appendChild(row);
            });
        }

        // Files
        var filesEl = $("hud-files");
        if (filesEl) {
            filesEl.innerHTML = "";
            var files = Object.keys(buildArtifacts);
            files.forEach(function(f) {
                var row = document.createElement("div");
                row.className = "hud-file-row";
                var ext = f.split(".").pop() || "";
                var iconColor = ext === "py" ? "var(--blue)" : ext === "tsx" || ext === "ts" || ext === "js" ? "var(--yellow)" : ext === "md" ? "var(--text-dim)" : "var(--cyan)";
                var fIcon = document.createElement("span"); fIcon.className = "hud-file-icon"; fIcon.style.color = iconColor; fIcon.textContent = "\u2022";
                var fName = document.createElement("span"); fName.className = "hud-file-name"; fName.textContent = f;
                row.appendChild(fIcon); row.appendChild(fName);
                filesEl.appendChild(row);
            });
            if (files.length === 0) filesEl.innerHTML = '<span style="color:var(--text-dim)">No files yet</span>';
        }

        // Activity feed (last 30 events)
        var eventsEl = $("hud-events");
        if (eventsEl) {
            var events = (state.events || []).slice(-30);
            var shouldScroll = eventsEl.scrollHeight - eventsEl.scrollTop <= eventsEl.clientHeight + 30;
            eventsEl.innerHTML = "";
            events.forEach(function(evt) {
                var row = document.createElement("div");
                row.className = "hud-event-row";
                var ts = "";
                if (evt.timestamp) {
                    var d = new Date(evt.timestamp);
                    ts = ("0" + d.getHours()).slice(-2) + ":" + ("0" + d.getMinutes()).slice(-2);
                }
                var tsSpan = document.createElement("span"); tsSpan.className = "hud-event-time"; tsSpan.textContent = ts + " ";
                row.appendChild(tsSpan);
                var summary = (evt.summary || "").substring(0, 60);
                var detSpan = document.createElement("span");
                if (evt.type === "agent_spawn") {
                    detSpan.style.color = "var(--green)"; detSpan.textContent = "+ " + summary;
                } else if (evt.type === "agent_stop") {
                    detSpan.style.color = "var(--blue)"; detSpan.textContent = summary;
                } else if (evt.type === "agent_message") {
                    detSpan.style.color = "var(--purple)"; detSpan.textContent = summary;
                } else if (evt.type === "user_prompt") {
                    detSpan.style.color = "var(--blue)"; detSpan.textContent = summary;
                } else {
                    detSpan.className = "hud-event-detail"; detSpan.textContent = summary;
                }
                row.appendChild(detSpan);
                eventsEl.appendChild(row);
            });
            if (shouldScroll) eventsEl.scrollTop = eventsEl.scrollHeight;
        }
    }

    // -- HUD Tab Switching --
    (function() {
        document.addEventListener("click", function(e) {
            if (!e.target.classList.contains("hud-tab")) return;
            var panel = e.target.closest(".hud-panel");
            if (!panel) return;
            panel.querySelectorAll(".hud-tab").forEach(function(t) { t.classList.remove("active"); });
            panel.querySelectorAll(".hud-tab-content").forEach(function(c) { c.classList.remove("active"); });
            e.target.classList.add("active");
            var tabId = "hud-tab-" + e.target.getAttribute("data-tab");
            var content = document.getElementById(tabId);
            if (content) content.classList.add("active");
        });
    })();

    // -- Full Log Renderer (text mode view inside builder right panel) --
    function renderFullLog() {
        var logEl = $("hud-full-log");
        if (!logEl || !state) return;
        var shouldScroll = logEl.scrollHeight - logEl.scrollTop - logEl.clientHeight < 60;
        logEl.innerHTML = "";
        var evts = state.events || [];
        var recent = evts.slice(-80);  // last 80 events
        recent.forEach(function(evt) {
            var row = document.createElement("div");
            row.className = "hud-log-entry log-" + (evt.type || "");
            var ts = "";
            if (evt.timestamp) {
                var d = new Date(evt.timestamp);
                ts = ("0" + d.getHours()).slice(-2) + ":" + ("0" + d.getMinutes()).slice(-2);
            }
            var tsSpan = document.createElement("span");
            tsSpan.className = "log-time";
            tsSpan.textContent = ts;
            row.appendChild(tsSpan);
            row.appendChild(document.createTextNode(" " + (evt.summary || evt.type || "")));
            logEl.appendChild(row);
        });
        if (shouldScroll) logEl.scrollTop = logEl.scrollHeight;
    }

    function renderBuilder() {
        if (!state) return;
        $("builder-project").textContent = state.project || state.id || "No session";
        var agents = state.agents || {};
        var agentIds = Object.keys(agents).filter(function(id) {
            return agents[id].status !== "spawning";
        });
        var working = agentIds.filter(function(id){return agents[id].status==="working";}).length;
        var total = agentIds.length;
        var pct = total > 0 ? (working / total * 360) : 0;
        document.querySelector(".activity-ring").style.setProperty("--active-pct", pct + "deg");
        $("builder-agent-count").textContent = total + " agent" + (total !== 1 ? "s" : "");
        $("builder-event-count").textContent = (state.events || []).length + " events";

        if (!sessionStartTime && state.events && state.events.length > 0) {
            sessionStartTime = new Date(state.events[0].timestamp);
        }
        startClock();
        syncCanvas();
        renderHUD();
        renderFullLog();
        if (!cAnimating) startCanvas();
        renderBuilderTasks();
    }

    function renderBuilderTasks() {
        var taskBar = $("builder-tasks");
        while (taskBar.firstChild) taskBar.removeChild(taskBar.firstChild);
        (state.tasks || []).forEach(function(t) {
            var tag = document.createElement("span");
            var status = t.status || "pending";
            var wasStatus = prevTaskStatuses[t.id];
            tag.className = "builder-task " + status;
            if (wasStatus && wasStatus !== "completed" && status === "completed") {
                tag.classList.add("just-completed");
            }
            prevTaskStatuses[t.id] = status;
            var icon = status === "completed" ? "x" : status === "in_progress" ? ">" : " ";
            tag.textContent = "[" + icon + "] " + (t.subject || t.id);
            if (t.owner) tag.textContent += " @" + t.owner;
            taskBar.appendChild(tag);
        });
    }

    function startClock() {
        if (clockInterval) return;
        clockInterval = setInterval(function() {
            if (!sessionStartTime) return;
            var now = Date.now(), start = sessionStartTime.getTime();
            var end = now;
            if (state && state.events && state.events.length > 0) {
                var last = new Date(state.events[state.events.length - 1].timestamp).getTime();
                if (last < now - 60000) end = last;
            }
            var elapsed = Math.max(0, Math.floor((end - start) / 1000));
            $("builder-clock").textContent = Math.floor(elapsed/60) + "m " + ("0" + (elapsed%60)).slice(-2) + "s";
        }, 1000);
    }

    // Override applyEvent to trigger canvas effects
    var _origApplyEvent = applyEvent;
    applyEvent = function(evt) {
        _origApplyEvent(evt);
        extractArtifacts(evt);

        if (!state) return;
        var etype = evt.type;
        var aid = evt.agent_id;

        // Agent communication: show arc and send agent to talk
        if (etype === "agent_message") {
            var parts = (evt.summary || "").match(/^(.+?) -> (.+?):/);
            if (parts) {
                var sender = parts[1].trim(), recipient = parts[2].trim();
                var senderId = null, recipientId = null;
                var agents = state.agents || {};
                Object.keys(agents).forEach(function(id) {
                    if (agents[id].name === sender) senderId = id;
                    if (agents[id].name === recipient) recipientId = id;
                });
                if (senderId && recipientId) {
                    setTimeout(function() { addArc(senderId, recipientId); }, 100);
                    // Move sender toward recipient briefly
                    if (cAgents[senderId] && cAgents[recipientId]) {
                        var s = cAgents[senderId], r = cAgents[recipientId];
                        s.twx = (s.homeX + r.homeX) / 2;
                        s.twy = (s.homeY + r.homeY) / 2;
                        s.moveState = "talk";
                        s.moveTimer = 3;
                        // Show speech bubble
                        var msgText = (evt.summary || "").split(":").slice(1).join(":").trim();
                        s.speechText = msgText.substring(0, 30);
                        s.speechTime = performance.now();
                    }
                }
            }
        }

        // Any tool_use resets think timer for agent
        if (etype === "tool_use" && cAgents[aid]) {
            cAgents[aid].thinkTimer = 0;
            // Error visualization: tool failure = red flash + smoke
            var failSummary = (evt.summary || "");
            if (failSummary.indexOf("failed") >= 0) {
                var ea = cAgents[aid];
                ea.errorFlash = 1;  // will decay in updateEntity
                var ep = toScr(ea.wx + BOT_BW/2, ea.wy + BOT_BD/2, BOT_LH + BOT_BH);
                // Smoke particles (dark, slow, rising)
                for (var si = 0; si < 8; si++) {
                    cParticles.push({
                        x: ep.x + (Math.random()-0.5)*12, y: ep.y,
                        vx: (Math.random()-0.5)*8, vy: -15 - Math.random()*10,
                        color: [80,80,90], life: 1.2, maxLife: 1.2, size: 3 + Math.random()*2
                    });
                }
                // Red flash particles
                spawnBurst(ep.x, ep.y, COL.red, 10, 35, 0.6);
                triggerShake(4);
            }
        }

        // File write: agent picks up block from supply, works on it, carries to building
        if (etype === "tool_use" && cAgents[aid]) {
            var summary = (evt.summary || "");
            var isWrite = summary.indexOf("Write ") >= 0;
            var isEdit = summary.indexOf("Edit ") >= 0;
            if (isWrite || isEdit) {
                var ca = cAgents[aid];
                // Extract filename from summary (e.g. "Write main.py" or "Edit models.py")
                var fname = summary.replace(/^.*?(Write|Edit)\s+/, "").trim();
                if (fname) {
                    // Allocate or get block for this file
                    var block = allocateBlock(fname, aid);
                    if (block) {
                        ca._activeBlock = block;
                        ca._activeBlockColor = block.color;

                        if (isWrite && block.state === "ghost") {
                            // New file: agent goes to supply pile to pick up raw block
                            blockSetState(block, "picked", aid);
                            ca.twx = SUPPLY_WX + 0.3;
                            ca.twy = SUPPLY_WY + 0.15;
                            ca.moveState = "fetch";
                            ca.moveTimer = 2;
                            ca._carryBlock = false;
                            // After reaching supply pile, carry to workstation, then to building
                            setTimeout(function() {
                                if (cAgents[aid]) {
                                    cAgents[aid]._carryBlock = true;
                                    cAgents[aid]._carryColor = block.color;
                                    cAgents[aid].twx = cAgents[aid].homeX;
                                    cAgents[aid].twy = cAgents[aid].homeY;
                                    cAgents[aid].moveState = "carry_home";
                                    cAgents[aid].moveTimer = 3;
                                    blockSetState(block, "working", aid);
                                }
                            }, 1500);
                            // After working, carry to building site
                            setTimeout(function() {
                                if (cAgents[aid]) {
                                    cAgents[aid].twx = block.wx + BLDG_BLOCK_SZ/2;
                                    cAgents[aid].twy = block.wy + BLDG_BLOCK_SZ/2;
                                    cAgents[aid].moveState = "install";
                                    cAgents[aid].moveTimer = 3;
                                    blockSetState(block, "returning", aid);
                                }
                            }, 4000);
                            // Place block
                            setTimeout(function() {
                                blockSetState(block, "placed", aid);
                                if (cAgents[aid]) {
                                    cAgents[aid]._carryBlock = false;
                                    cAgents[aid].twx = cAgents[aid].homeX;
                                    cAgents[aid].twy = cAgents[aid].homeY;
                                    cAgents[aid].moveState = "home";
                                    cAgents[aid].moveTimer = 2;
                                }
                                spawnProjectile(aid, block.color);
                            }, 5500);
                        } else {
                            // Edit existing file: agent goes to building, works in place
                            ca.twx = block.wx + BLDG_BLOCK_SZ/2;
                            ca.twy = block.wy + BLDG_BLOCK_SZ/2;
                            ca.moveState = "build";
                            ca.moveTimer = 3;
                            blockSetState(block, "placed", aid);
                            setTimeout(function() { spawnProjectile(aid, block.color); }, 300);
                        }
                    }
                }
            }
        }

        // Test events: mark blocks as testing/failed
        if (etype === "tool_use" && cAgents[aid]) {
            var tSummary = (evt.summary || "");
            if (tSummary.indexOf("Bash") >= 0 && tSummary.indexOf("test") >= 0 && tSummary.indexOf("failed") < 0) {
                // Test starting: mark recent blocks as testing
                bldgBlocks.forEach(function(b) {
                    if (b.state === "placed" || b.state === "solid") {
                        var age = (performance.now() - b.stateTime) / 1000;
                        if (age < 15) blockSetState(b, "testing");
                    }
                });
            }
            if (tSummary.indexOf("failed") >= 0) {
                // Test failed: mark testing blocks as failed
                bldgBlocks.forEach(function(b) {
                    if (b.state === "testing") blockSetState(b, "failed");
                });
            }
            if (tSummary.indexOf("done") >= 0 && tSummary.indexOf("Bash") >= 0) {
                // Test passed: solidify testing blocks
                bldgBlocks.forEach(function(b) {
                    if (b.state === "testing") {
                        blockSetState(b, "solid");
                        var gp = toScr(b.wx + BLDG_BLOCK_SZ/2, b.wy + BLDG_BLOCK_SZ/2, b.wz + BLDG_BLOCK_SZ/2);
                        spawnBurst(gp.x, gp.y, COL.green, 4, 20, 0.4);
                    }
                });
            }
        }

        // Task completed: screen shake + celebration
        if (etype === "task_update" && evt.summary && evt.summary.indexOf("completed") !== -1) {
            triggerShake(6);
            setTimeout(renderBuilderTasks, 50);
            // Green burst at core
            var coreP = toScr(BUILD_CX, BUILD_CY, 4.5);
            spawnBurst(coreP.x, coreP.y, COL.green, 20, 50, 1);

            // Check if ALL tasks are now completed -> fireworks!
            setTimeout(function() {
                if (!state || !state.tasks || state.tasks.length === 0) return;
                var allDone = state.tasks.every(function(t) { return t.status === "completed"; });
                if (allDone) {
                    triggerShake(10);
                    SFX.celebration();
                    // Wave 1: Immediate burst ring around building
                    var colors = [COL.green, COL.cyan, COL.yellow, COL.purple, COL.blue, COL.orange, COL.red];
                    for (var fw = 0; fw < 7; fw++) {
                        (function(i) {
                            setTimeout(function() {
                                var angle = (i / 7) * Math.PI * 2;
                                var fp = toScr(
                                    BUILD_CX + Math.cos(angle) * 2.5,
                                    BUILD_CY + Math.sin(angle) * 2.5,
                                    4 + Math.random() * 2
                                );
                                spawnBurst(fp.x, fp.y, colors[i], 35, 120, 1.8);
                            }, i * 200);
                        })(fw);
                    }
                    // Wave 2: Delayed rising bursts
                    for (var fw2 = 0; fw2 < 5; fw2++) {
                        (function(i) {
                            setTimeout(function() {
                                var fp = toScr(
                                    BUILD_CX + (Math.random()-0.5) * 5,
                                    BUILD_CY + (Math.random()-0.5) * 5,
                                    5 + Math.random() * 3
                                );
                                spawnBurst(fp.x, fp.y, colors[(i+2)%7], 40, 90, 2.0);
                                triggerShake(4);
                            }, 1800 + i * 400);
                        })(fw2);
                    }
                    // Wave 3: Grand finale
                    setTimeout(function() {
                        triggerShake(12);
                        var ctr = toScr(BUILD_CX, BUILD_CY, 7);
                        spawnBurst(ctr.x, ctr.y, COL.green, 60, 150, 2.5);
                        spawnBurst(ctr.x, ctr.y, COL.cyan, 40, 100, 2.0);
                        spawnBurst(ctr.x, ctr.y, [255,255,255], 20, 60, 1.5);
                    }, 4000);
                }
            }, 200);
        }

        // Agent spawn: small shake
        if (etype === "agent_spawn" || etype === "agent_start") {
            triggerShake(3);
        }
    };

    // Toolbar buttons
    var rotL = $("cam-rotate-left"), rotR = $("cam-rotate-right");
    if (rotL) rotL.addEventListener("click", function() {
        cam.rot = (cam.rot + 3) % 4;
        SFX.keystroke();
    });
    if (rotR) rotR.addEventListener("click", function() {
        cam.rot = (cam.rot + 1) % 4;
        SFX.keystroke();
    });
    var topBtn = $("cam-top-view");
    if (topBtn) topBtn.addEventListener("click", function() {
        cam.topView = !cam.topView;
        topBtn.classList.toggle("toolbar-btn-active", cam.topView);
        SFX.keystroke();
    });
    var resetBtn = $("cam-reset");
    if (resetBtn) resetBtn.addEventListener("click", function() {
        cam.rot = 0; cam.zoom = 1; cam.topView = false;
        if (topBtn) topBtn.classList.remove("toolbar-btn-active");
        var wrap = $("builder-canvas-wrap");
        if (wrap) { cam.x = wrap.clientWidth / 2; cam.y = wrap.clientHeight * 0.38; }
        SFX.keystroke();
    });
    var panelToggle = $("toggle-right-panel");
    if (panelToggle) panelToggle.addEventListener("click", function() {
        var rp = $("hud-right");
        if (rp) {
            rp.classList.toggle("collapsed");
            // Resize canvas to fill the space
            setTimeout(function() { if (typeof initCanvas === "function") initCanvas(); }, 100);
        }
    });

    // Auto-detect mobile -> text mode
    if (window.innerWidth < 768) setMode("text");

    connect();
})();
</script>
</body>
</html>"""


# ─── Server Startup ───────────────────────────────────────────────────────────

async def main():
    print(f"Ziggy starting on http://{HOST}:{PORT}", file=sys.stderr)

    stop = asyncio.get_running_loop().create_future()

    def handle_signal():
        if not stop.done():
            stop.set_result(True)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, handle_signal)

    # WebSocket + GET HTTP server on main port
    ws_server = await websockets.serve(
        ws_handler, HOST, PORT,
        process_request=process_http_request,
    )

    # POST event receiver on event port
    event_server = await asyncio.start_server(
        handle_event_connection, HOST, EVENT_PORT,
    )

    print(f"Ziggy ready: http://{HOST}:{PORT}", file=sys.stderr)
    print(f"Event receiver ready: http://{HOST}:{EVENT_PORT}/api/event", file=sys.stderr)
    await stop

    event_server.close()
    await event_server.wait_closed()
    ws_server.close()
    await ws_server.wait_closed()
    print("Ziggy shut down.", file=sys.stderr)


if __name__ == "__main__":
    asyncio.run(main())
