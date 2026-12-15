"""Optional native Codex ACP compatibility smoke using only a loopback model."""
import json
import os
from pathlib import Path
import selectors
import subprocess
import sys
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import time

requests = []

class FixtureModel(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"data":[]}')

    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
        if not self.path.endswith("/responses"):
            self.send_error(404)
            return
        names = []
        for definition in req.get("tools", []):
            for t in definition.get("tools", [definition]):
                names.append((t.get("name", ""), definition.get("name", "") if definition.get("type")=="namespace" else ""))
        tool, namespace = next(((n, ns) for n, ns in names if "list_peers" in n), (None, ""))
        print("loopback request", self.path, "tools", names, file=sys.stderr, flush=True)
        called = "FIXTURE_PEER" in json.dumps(req.get("input", []))
        requests.append((tool, called))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        task = len(requests)
        sequence = 0

        def event(kind, **data):
            nonlocal sequence
            sequence += 1
            self.wfile.write((f"event: {kind}\ndata: " + json.dumps(dict(
                type=kind, sequence_number=sequence, **data
            )) + "\n\n").encode())
            self.wfile.flush()

        base = dict(id=f"resp_{task}", object="response", created_at=int(time.time()),
                    model=req.get("model", "fixture"), error=None, incomplete_details=None)
        event("response.created", response=dict(base, status="in_progress", output=[]))
        if tool and not called:
            item = dict(type="function_call", id=f"fc_{task}", call_id=f"call_{task}",
                        name=tool, arguments="{}", status="completed")
            if namespace:
                item["namespace"] = namespace
            event("response.output_item.added", output_index=0, item=dict(item, arguments="", status="in_progress"))
            event("response.function_call_arguments.delta", item_id=item["id"], output_index=0, delta="{}")
            event("response.function_call_arguments.done", item_id=item["id"], output_index=0, arguments="{}")
        else:
            part = dict(type="output_text", text="NATIVE_CODEX_FIXTURE_REPLY", annotations=[])
            item = dict(type="message", id=f"msg_{task}", role="assistant", status="completed", content=[part])
            event("response.output_item.added", output_index=0, item=dict(item, status="in_progress", content=[]))
            event("response.content_part.added", output_index=0, content_index=0, item_id=item["id"],
                  part=dict(part, text=""))
            event("response.output_text.delta", output_index=0, content_index=0, item_id=item["id"],
                  delta=part["text"])
            event("response.output_text.done", output_index=0, content_index=0, item_id=item["id"],
                  text=part["text"])
            event("response.content_part.done", output_index=0, content_index=0, item_id=item["id"], part=part)
        event("response.output_item.done", output_index=0, item=item)
        event("response.completed", response=dict(base, status="completed", output=[item],
              usage=dict(input_tokens=1, output_tokens=1, total_tokens=2)))

MCP = r"""
import json,sys
from pathlib import Path
log=Path(sys.argv[1])
for line in sys.stdin:
    q=json.loads(line)
    method=q.get("method")
    with log.open("a") as f: f.write(method+"\n")
    if "id" not in q: continue
    if method=="initialize":
        result=dict(protocolVersion=q["params"]["protocolVersion"],capabilities={"tools":{}},
                    serverInfo=dict(name="acp2acp-native-test",version="1"))
    elif method=="tools/list":
        result=dict(tools=[dict(name="list_peers",description="List the fixture peers",
                                  inputSchema=dict(type="object",properties={}))])
    elif method=="tools/call":
        assert q["params"]["name"]=="list_peers"
        result=dict(content=[dict(type="text",text="FIXTURE_PEER")])
    else: result={}
    print(json.dumps(dict(jsonrpc="2.0",id=q["id"],result=result)),flush=True)
"""

def run(adapter):
    model = ThreadingHTTPServer(("127.0.0.1", 0), FixtureModel)
    threading.Thread(target=model.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{model.server_port}/v1"
    with tempfile.TemporaryDirectory(prefix="acp2acp-codex-") as temp:
        home = Path(temp).resolve()
        scratch = home / "tmp"
        scratch.mkdir(mode=0o700)
        (home / "auth.json").write_text('{"OPENAI_API_KEY":"fixture-only"}')
        (home / "config.toml").write_text(
            f'model = "gpt-5.4"\nmodel_provider = "fixture"\napproval_policy = "on-request"\n'
            f'[model_providers.fixture]\nname = "Loopback fixture"\nbase_url = "{url}"\nenv_key = "OPENAI_API_KEY"\n'
            'wire_api = "responses"\nrequires_openai_auth = false\nsupports_websockets = false\n'
        )
        fixture = home / "mcp.py"
        fixture.write_text(MCP)
        audit = home / "mcp-audit"
        err = home / "stderr"
        env = {"HOME": str(home), "CODEX_HOME": str(home), "TMPDIR": str(scratch),
               "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
               "OPENAI_API_KEY": "fixture-only", "OPENAI_BASE_URL": url}
        with err.open("wb") as stderr:
            p = subprocess.Popen([adapter], cwd=home, env=env, stdin=subprocess.PIPE,
                                 stdout=subprocess.PIPE, stderr=stderr)
            selector = selectors.DefaultSelector()
            selector.register(p.stdout, selectors.EVENT_READ)
            pending = b""
            updates = []

            def send(v):
                p.stdin.write((json.dumps(dict(v, jsonrpc="2.0")) + "\n").encode())
                p.stdin.flush()

            def rpc(i, method, params):
                nonlocal pending
                send(dict(id=i, method=method, params=params))
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    while b"\n" in pending:
                        line, pending = pending.split(b"\n", 1)
                        message = json.loads(line)
                        if message.get("method") == "session/request_permission":
                            # The mock model may only ask for the fixture directory.
                            # Never approve filesystem, shell, or arbitrary native permissions.
                            call = message["params"]["toolCall"]
                            once = next((option["optionId"] for option in message["params"]["options"]
                                         if option.get("kind") == "allow_once"), None)
                            approved = call.get("title") == "mcp__acp2acp_team__list_peers" and once
                            outcome = dict(outcome="selected", optionId=once) if approved else dict(outcome="cancelled")
                            send(dict(id=message["id"], result=dict(outcome=outcome)))
                        if message.get("method") == "session/update":
                            updates.append(message["params"].get("update", {}))
                        if message.get("id") == i:
                            assert "error" not in message, message["error"]
                            return message["result"]
                    assert selector.select(max(0, deadline-time.monotonic())), f"{method} timed out"
                    data = os.read(p.stdout.fileno(), 65536)
                    assert data, f"{method}: ACP closed"
                    pending += data
                raise RuntimeError(f"{method} timed out")

            try:
                assert rpc(1, "initialize", dict(protocolVersion=1, clientCapabilities={}))["protocolVersion"] == 1
                session = rpc(2, "session/new", dict(cwd=str(home), mcpServers=[
                    dict(type="stdio", name="acp2acp_team", command=sys.executable,
                         args=[str(fixture), str(audit)], env=[])
                ]))["sessionId"]
                result = rpc(3, "session/prompt", dict(sessionId=session, prompt=[
                    dict(type="text", text="Find the peer in the fixture directory using only list_peers.")
                ]))
                assert result["stopReason"] == "end_turn", result
                assert "tools/call" in audit.read_text().splitlines(), (audit.read_text(), requests, updates[-4:])
                assert any(called for _, called in requests), requests
                assert "NATIVE_CODEX_FIXTURE_REPLY" in json.dumps(updates)
                print("PASS: native Codex ACP session invoked the fixture MCP directory in a loopback model turn.")
            finally:
                p.stdin.close()
                try:
                    p.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
                if not any(called for _, called in requests):
                    print(err.read_text(errors="replace")[-1800:], file=sys.stderr)
        model.shutdown()

if __name__ == "__main__":
    run(sys.argv[1])
