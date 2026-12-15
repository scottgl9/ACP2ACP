"""Deterministic ACP harness used by the credential-free four-process demo."""
import json
import subprocess
import sys

role, next_peer = sys.argv[1:]
mcp = None

def out(message):
    print(json.dumps(dict(message, jsonrpc="2.0")), flush=True)

def delegate(server):
    p = subprocess.Popen(
        [server["command"], *server["args"]],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        text=True,
    )

    def send(method, params, ident=None):
        message = {"jsonrpc": "2.0", "method": method, "params": params}
        if ident is not None:
            message["id"] = ident
        p.stdin.write(json.dumps(message) + "\n")
        p.stdin.flush()
        if ident is not None:
            while True:
                line = p.stdout.readline()
                if not line:
                    raise RuntimeError("team server closed before receipt")
                response = json.loads(line)
                if response.get("id") == ident:
                    assert "error" not in response, response
                    return response["result"]

    try:
        send("initialize", {
            "protocolVersion": "2025-06-18", "capabilities": {},
            "clientInfo": {"name": "deterministic-harness", "version": "1"},
        }, 1)
        send("notifications/initialized", {})
        listed = send("tools/call", {"name": "list_peers", "arguments": {}}, 2)
        peers = json.loads(listed["content"][0]["text"])
        assert next_peer in [p["id"] if isinstance(p, dict) else p for p in peers]
        queued = send("tools/call", {"name": "send_peer", "arguments": {
            "recipient": next_peer,
            "message_id": "from-" + role,
            "text": "Check the synthetic handoff note after " + role,
        }}, 3)
        assert json.loads(queued["content"][0]["text"])["state"] == "queued"
    finally:
        p.stdin.close()
        p.wait(timeout=5)

for line in sys.stdin:
    rpc = json.loads(line)
    method = rpc.get("method")
    if method == "initialize":
        out({"id": rpc["id"], "result": {"protocolVersion": 1, "agentCapabilities": {}}})
    elif method == "session/new":
        mcp, = rpc["params"]["mcpServers"]
        assert mcp["type"] == "stdio" and mcp["name"] == "acp2acp_team"
        out({"id": rpc["id"], "result": {"sessionId": role}})
    elif method == "session/prompt":
        assert mcp
        if next_peer:
            delegate(mcp)
        out({"method": "session/update", "params": {
            "sessionId": role,
            "update": {"sessionUpdate": "agent_message_chunk", "content": {
                "type": "text", "text": role + " checked the note.",
            }},
        }})
        out({"id": rpc["id"], "result": {"stopReason": "end_turn"}})
