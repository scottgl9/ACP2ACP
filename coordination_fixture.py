"""Deterministic stdio ACP harness for a role-switching workflow smoke test."""
import json
import subprocess
import sys

owner, teammate = sys.argv[1:]
mcp = None

def out(message):
    print(json.dumps(dict(message, jsonrpc="2.0")), flush=True)

def with_tools(server, work):
    p = subprocess.Popen(
        [server["command"], *server["args"]], stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, text=True,
    )
    identifier = 0
    def wire(method, params, response=True):
        nonlocal identifier
        identifier += 1
        msg = dict(jsonrpc="2.0", method=method, params=params)
        if response:
            msg["id"] = identifier
        p.stdin.write(json.dumps(msg) + "\n")
        p.stdin.flush()
        if response:
            while line := p.stdout.readline():
                r = json.loads(line)
                if r.get("id") == identifier:
                    assert "error" not in r, r
                    assert not r["result"].get("isError"), r
                    return r["result"]
            raise RuntimeError("MCP closed before reply")
    try:
        wire("initialize", dict(protocolVersion="2025-06-18", capabilities={},
                                clientInfo=dict(name="coord-fixture", version="1")))
        wire("notifications/initialized", {}, response=False)
        return work(lambda name, arguments: wire("tools/call", dict(name=name, arguments=arguments)))
    finally:
        p.stdin.close()
        p.wait(timeout=4)

def respond(prompt):
    if "asked_by" in prompt and "delegated_task" in prompt:
        assert "PRIMARY" in prompt and "DETAIL" in prompt
        if "clarification" in prompt and "WHICH PLATFORM" in prompt:
            return "CLARIFICATION: Use Linux."
        assert "feedback" in prompt and "DRAFT TABLE" in prompt
        return "FEEDBACK: Keep the short table."
    if "peer_results" in prompt and "missing_results" in prompt:
        payload = json.loads(prompt.rsplit("\n", 1)[1])
        assert not payload["missing_results"], payload
        if payload["original_task"].startswith("PRIMARY"):
            assert any("HELPER_RESULT" in x["text"] for x in payload["peer_results"]), payload
            return f"FINAL_{owner}: coordinated Linux guidance with a short table"
        assert payload["original_task"].startswith("DETAIL"), payload
        assert any("Use Linux" in x["text"] for x in payload["peer_results"]), payload
        assert any("Keep the short table" in x["text"] for x in payload["peer_results"]), payload
        return f"HELPER_RESULT_{owner}: Linux with a table"

    def dispatch(tool):
        if "PRIMARY" in prompt:
            listed = tool("list_peers", {})
            cards = json.loads(listed["content"][0]["text"])
            assert any(c["id"] == teammate and "examples" in c["description"] for c in cards)
            tool("send_peer", dict(recipient=teammate, message_id=f"subtask_{owner}",
                                   text="DETAIL: Review the documentation example."))
            ids = [f"subtask_{owner}"]
        else:
            assert "DETAIL" in prompt
            tool("ask_assigner", dict(message_id=f"clarify_{owner}", kind="clarification",
                                       text="WHICH PLATFORM should the example cover?"))
            tool("ask_assigner", dict(message_id=f"feedback_{owner}", kind="feedback",
                                       text="DRAFT TABLE: would it make setup clearer?"))
            ids = [f"clarify_{owner}", f"feedback_{owner}"]
        tool("wait_for_peers", dict(request_ids=ids, timeout_seconds=20))
        return "Interim note: waiting for teammate input"
    return with_tools(mcp, dispatch)

for line in sys.stdin:
    request = json.loads(line)
    method = request.get("method")
    if method == "initialize":
        out(dict(id=request["id"], result=dict(protocolVersion=1, agentCapabilities={})))
    elif method == "session/new":
        mcp, = request["params"]["mcpServers"]
        assert mcp["name"] == "acp2acp_team"
        out(dict(id=request["id"], result=dict(sessionId=owner)))
    elif method == "session/prompt":
        answer = respond(request["params"]["prompt"][0]["text"])
        out(dict(method="session/update", params=dict(sessionId=owner,
            update=dict(sessionUpdate="agent_message_chunk", content=dict(type="text", text=answer)))))
        out(dict(id=request["id"], result=dict(stopReason="end_turn")))
