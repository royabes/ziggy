#!/usr/bin/env python3
"""Agent Office hook — captures Claude Code events and POSTs to the dashboard server."""

import os
import sys

# Fast exit if disabled — costs <1ms (no imports, no I/O)
_ENABLED_FILE = os.path.expanduser("~/.local/share/agent-office/enabled")
if not os.path.exists(_ENABLED_FILE):
    sys.exit(0)

import json
import socket
from datetime import datetime, timezone

# Sequence counter file for monotonic ordering within a session
_SEQ_DIR = os.path.expanduser("~/.local/share/agent-office")
_SEQ_FILE = os.path.join(_SEQ_DIR, "seq")

SERVER_URL = "http://127.0.0.1:37780/api/event"


def _next_seq() -> int:
    """Return and increment a persistent sequence number."""
    try:
        os.makedirs(_SEQ_DIR, exist_ok=True)
        try:
            with open(_SEQ_FILE, "r") as f:
                seq = int(f.read().strip())
        except (FileNotFoundError, ValueError):
            seq = 0
        with open(_SEQ_FILE, "w") as f:
            f.write(str(seq + 1))
        return seq
    except OSError:
        return 0


def _truncate(s, n=100):
    """Truncate string to n chars."""
    if not s:
        return ""
    s = str(s)
    return s[:n] + ("..." if len(s) > n else "")


def _summarize_input(tool_input):
    """Create a short summary of tool_input for the event data."""
    if not isinstance(tool_input, dict):
        return _truncate(str(tool_input))
    # Pick the most informative field
    for key in ("command", "file_path", "pattern", "query", "url", "prompt", "content"):
        if key in tool_input:
            return _truncate(str(tool_input[key]))
    return _truncate(json.dumps(tool_input, separators=(",", ":")))


def _project_from_cwd(cwd):
    """Extract project name from cwd path."""
    if not cwd:
        return "unknown"
    return os.path.basename(cwd.rstrip("/")) or "unknown"


def build_event(raw):
    """Map raw Claude Code hook input to normalized event schema."""
    hook = raw.get("hook_event_name", "")
    session_id = raw.get("session_id", "unknown")
    timestamp = datetime.now(timezone.utc).isoformat()
    seq = _next_seq()
    tool_name = raw.get("tool_name", "")
    tool_input = raw.get("tool_input") or {}
    tool_use_id = raw.get("tool_use_id", "")

    base = {
        "session_id": session_id,
        "timestamp": timestamp,
        "seq": seq,
        "agent_id": "main",
        "parent_agent_id": None,
        "data": {},
    }

    if hook == "PreToolUse":
        # Special: Task tool -> agent_spawn
        if tool_name == "Task":
            base["type"] = "agent_spawn"
            base["data"] = {
                "tool_name": tool_name,
                "name": tool_input.get("name", ""),
                "description": _truncate(tool_input.get("description", "")),
                "tool_input_summary": _summarize_input(tool_input),
            }
            return base

        # Special: SendMessage -> agent_message
        if tool_name == "SendMessage":
            base["type"] = "agent_message"
            base["data"] = {
                "tool_name": tool_name,
                "sender": str(tool_input.get("sender", "")),
                "recipient": str(tool_input.get("recipient", "")),
                "message_summary": _truncate(tool_input.get("summary", tool_input.get("content", ""))),
            }
            return base

        # Special: TaskUpdate -> task_update
        if tool_name == "TaskUpdate":
            base["type"] = "task_update"
            base["data"] = {
                "tool_name": tool_name,
                "task_id": str(tool_input.get("taskId", "")),
                "task_status": str(tool_input.get("status", "")),
                "task_owner": str(tool_input.get("owner", "")),
            }
            return base

        # Generic pre-tool-use
        base["type"] = "tool_use"
        base["data"] = {
            "tool_name": tool_name,
            "tool_input_summary": _summarize_input(tool_input),
            "phase": "pre",
            "tool_use_id": tool_use_id,
        }
        return base

    if hook == "PostToolUse":
        resp = raw.get("tool_response") or {}
        base["type"] = "tool_use"
        base["data"] = {
            "tool_name": tool_name,
            "tool_use_id": tool_use_id,
            "success": bool(resp.get("success", True)) if isinstance(resp, dict) else True,
            "phase": "post",
        }
        return base

    if hook == "SubagentStart":
        base["type"] = "agent_start"
        base["agent_id"] = raw.get("agent_id", "unknown")
        base["data"] = {
            "agent_type": raw.get("agent_type", ""),
            "description": _truncate(raw.get("agent_type", "")),
        }
        return base

    if hook == "SubagentStop":
        base["type"] = "agent_stop"
        base["agent_id"] = raw.get("agent_id", "unknown")
        base["data"] = {}
        return base

    if hook == "SessionStart":
        base["type"] = "session_start"
        base["data"] = {
            "project": _project_from_cwd(raw.get("cwd", "")),
        }
        # Reset sequence on new session
        try:
            with open(_SEQ_FILE, "w") as f:
                f.write("1")
        except OSError:
            pass
        base["seq"] = 0
        return base

    if hook == "Stop":
        base["type"] = "session_stop"
        base["data"] = {}
        return base

    if hook == "UserPromptSubmit":
        base["type"] = "user_prompt"
        base["data"] = {
            "prompt": _truncate(raw.get("prompt", "")),
        }
        return base

    # Fallback for unknown hook types
    base["type"] = hook.lower() if hook else "unknown"
    base["data"] = {"raw_event": hook}
    return base


def post_event(event):
    """POST event JSON to the server. Split timeouts: 0.1s connect, 0.5s read."""
    try:
        body = json.dumps(event).encode("utf-8")
        # Use raw socket for split connect/read timeouts
        sock = socket.create_connection(("127.0.0.1", 37780), timeout=0.1)
        sock.settimeout(0.5)
        payload = (
            b"POST /api/event HTTP/1.0\r\n"
            b"Host: 127.0.0.1:37780\r\n"
            b"Content-Type: application/json\r\n"
            b"Content-Length: " + str(len(body)).encode() + b"\r\n"
            b"\r\n" + body
        )
        sock.sendall(payload)
        sock.recv(128)  # read enough to get status line
        sock.close()
    except ConnectionRefusedError:
        pass
    except (OSError, ValueError):
        pass


def main():
    # Suppress all stdout/stderr to avoid injecting into Claude's context
    devnull = os.open(os.devnull, os.O_WRONLY)
    os.dup2(devnull, 1)
    os.dup2(devnull, 2)
    os.close(devnull)

    try:
        raw = json.load(sys.stdin)
    except (json.JSONDecodeError, ValueError):
        return

    event = build_event(raw)
    post_event(event)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        pass
    # Always exit 0
    sys.exit(0)
