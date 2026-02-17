#!/usr/bin/env bash
# Agent Office — One-command install
# Creates venv, installs hooks into Claude Code settings, sets up systemd service
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SETTINGS="$HOME/.claude/settings.json"
SERVICE_DIR="$HOME/.config/systemd/user"
SERVICE_FILE="$SERVICE_DIR/agent-office.service"
VENV_DIR="$SCRIPT_DIR/.venv"
HOOK_CMD="python3 $SCRIPT_DIR/hook.py"
ENABLED_FILE="$HOME/.local/share/agent-office/enabled"

echo "=== Agent Office Installer ==="

# 0. Create enabled flag
mkdir -p "$(dirname "$ENABLED_FILE")"
touch "$ENABLED_FILE"

# 1. Create venv if missing
if [ ! -d "$VENV_DIR" ]; then
    echo "[1/3] Creating venv..."
    python3 -m venv "$VENV_DIR"
    "$VENV_DIR/bin/pip" install -q websockets
else
    echo "[1/3] Venv exists, checking websockets..."
    "$VENV_DIR/bin/pip" show websockets >/dev/null 2>&1 || "$VENV_DIR/bin/pip" install -q websockets
fi

# 2. Install hooks into settings.json (with flock)
echo "[2/3] Installing hooks..."
if [ ! -f "$SETTINGS" ]; then
    echo "ERROR: $SETTINGS not found. Is Claude Code installed?"
    exit 1
fi

# Use flock to prevent concurrent writes
(
    flock -w 5 200 || { echo "ERROR: Could not acquire lock on settings.json"; exit 1; }

    # Read current settings and add hooks via Python (safe JSON manipulation)
    python3 << 'PYEOF'
import json, sys, os

settings_path = os.path.expanduser("~/.claude/settings.json")
hook_cmd = sys.argv[1] if len(sys.argv) > 1 else "python3 ~/second-brain/agent-office/hook.py"

with open(settings_path, "r") as f:
    settings = json.load(f)

hooks = settings.setdefault("hooks", {})

# Hook types we need to register
hook_types = [
    "PreToolUse",
    "PostToolUse",
    "SubagentStart",
    "SubagentStop",
    "SessionStart",
    "Stop",
    "UserPromptSubmit",
]

added = []
for ht in hook_types:
    entries = hooks.setdefault(ht, [])
    # Check if agent-office hook already exists
    already = any("agent-office" in (h.get("command", "") for h in e.get("hooks", [])) for e in entries)
    if not already:
        entries.append({
            "matcher": "",
            "hooks": [{"type": "command", "command": hook_cmd}]
        })
        added.append(ht)

if added:
    # Atomic write: write to temp, then rename
    tmp = settings_path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(settings, f, indent=2)
        f.write("\n")
    os.rename(tmp, settings_path)
    print(f"  Added hooks: {', '.join(added)}")
else:
    print("  Hooks already installed")
PYEOF

) 200>"$SETTINGS.lock"
rm -f "$SETTINGS.lock"

# 3. Install systemd service
echo "[3/3] Setting up systemd service..."
mkdir -p "$SERVICE_DIR"
cat > "$SERVICE_FILE" << EOF
[Unit]
Description=Agent Office Dashboard
After=network.target

[Service]
Type=simple
ExecStart=$VENV_DIR/bin/python3 $SCRIPT_DIR/agent-office.py
Restart=on-failure
RestartSec=10
MemoryMax=128M
CPUQuota=10%

[Install]
WantedBy=default.target
EOF

systemctl --user daemon-reload
systemctl --user enable agent-office.service
systemctl --user restart agent-office.service

# Wait for startup
sleep 2
if systemctl --user is-active --quiet agent-office.service; then
    echo ""
    echo "=== Agent Office installed ==="
    echo "  Dashboard: http://127.0.0.1:37779"
    echo "  Events:    http://127.0.0.1:37780/api/event"
    echo "  Service:   systemctl --user status agent-office"
    echo ""
    echo "IMPORTANT: Restart Claude Code for hooks to take effect."
    echo ""
    echo "Toggle on/off (no Claude Code restart needed):"
    echo "  Disable: rm ~/.local/share/agent-office/enabled"
    echo "  Enable:  touch ~/.local/share/agent-office/enabled"
else
    echo ""
    echo "WARNING: Service failed to start. Check:"
    echo "  systemctl --user status agent-office"
    echo "  journalctl --user -u agent-office -n 20"
fi
