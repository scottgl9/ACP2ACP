"""Deterministic ACP harness for the real Git patch workflow regression."""
import json
import sys
from coordination_fixture import out, with_tools

actor = sys.argv[1]
peers = {
    "codex": ["pi", "opencode", "claude-code"],
    "pi": ["opencode", "claude-code", "codex"],
}
mcp = None

def respond(prompt):
    def work(call):
        def tool(name, args=None):
            return json.loads(call(name, args or {})["content"][0]["text"])
        if "ACTION_JSON " in prompt:
            action=json.loads(prompt.split("ACTION_JSON ",1)[1].splitlines()[0])
            if action["kind"]=="edit":
                before=tool("read_proposal_file",{"file":"app.py"})["source"]
                assert action["old"] in before
                tool("edit_proposal",{"file":"app.py","old":action["old"],"new":action["new"]})
                return "EDIT VERIFIED"
            patch=tool("inspect_proposal")
            assert action["new"] in patch["diff"] and patch["digest"]==action["digest"]
            if action["kind"]=="test":
                assert tool("test_proposal",{"digest":patch["digest"]})["passed"]
                return "TESTS VERIFIED"
            assert patch["tests_passed"]
            assert tool("review_proposal",dict(digest=patch["digest"],approve=True,
                  note="Read the exact diff and verified the scoped behavior change."))["approved"]
            return "REVIEW VERIFIED"
        stage=0
        if "previous_stages" in prompt:
            data=json.loads(prompt.rsplit("\n",1)[1])
            stage=3-data["remaining_waits"]
            assert not data["missing_results"]
            assert ["EDIT VERIFIED","TESTS VERIFIED","REVIEW VERIFIED"][stage-1] in data["peer_results"][0]["text"]
        if stage==3:
            patch=tool("inspect_proposal")
            assert patch["ready_for_human"]
            return f"PATCH READY {patch['digest']}"
        old,new=('"hello"','"Hello"') if "PATCH_WORKFLOW_GREET" in prompt else ('"bye"','"Bye"')
        kind=["edit","test","review"][stage]
        action=dict(kind=kind,old=old,new=new)
        if stage:
            action["digest"]=tool("inspect_proposal")["digest"]
        teammate=peers[actor][stage]
        ident=f"phase-{stage}"
        call("send_peer",dict(recipient=teammate,message_id=ident,text="ACTION_JSON "+json.dumps(action)))
        call("wait_for_peers",dict(request_ids=[ident],timeout_seconds=30))
        return f"Waiting for {kind} evidence"
    return with_tools(mcp,work)

for line in sys.stdin:
    q=json.loads(line)
    method=q.get("method")
    if method=="initialize":
        out(dict(id=q["id"],result=dict(protocolVersion=1,agentCapabilities={})))
    elif method=="session/new":
        mcp,=q["params"]["mcpServers"]
        out(dict(id=q["id"],result=dict(sessionId=actor)))
    elif method=="session/prompt":
        answer=respond(q["params"]["prompt"][0]["text"])
        out(dict(method="session/update",params=dict(sessionId=actor,
          update=dict(sessionUpdate="agent_message_chunk",content=dict(type="text",text=answer)))))
        out(dict(id=q["id"],result=dict(stopReason="end_turn")))
