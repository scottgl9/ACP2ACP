"""Deterministic ACP harness for the real Git patch workflow regression."""
import json
import sys
from coordination_fixture import out, with_tools

actor, *team = sys.argv[1:]
mcp = None
kinds = ("edit", "test", "review")
evidence = ("EDIT VERIFIED", "TESTS VERIFIED", "REVIEW VERIFIED")


def check_lead_prompt(prompt):
    # Assert on the request received from the actual launcher. A fixture that
    # silently makes up missing roles would leave the two-peer bug untested.
    assert "Do not edit the proposal yourself" in prompt
    assert "The editor must not review their own diff" in prompt
    if len(team) == 2:
        assert "Ask your only teammate to edit" in prompt
        assert "must test the resulting digest and independently review that same tested digest" in prompt
    elif len(team) == 3:
        assert "must test the resulting digest, then ask the other teammate" in prompt
    else:
        assert "another to test the resulting digest, and a third teammate" in prompt


def respond(prompt):
    def work(call):
        def tool(name, args=None):
            return json.loads(call(name, args or {})["content"][0]["text"])

        def act(action):
            kind = action["kind"]
            if kind == "edit":
                before = tool("read_proposal_file", {"file": "app.py"})["source"]
                assert action["old"] in before
                tool("edit_proposal", {"file": "app.py", "old": action["old"], "new": action["new"]})
                return evidence[0]
            patch = tool("inspect_proposal")
            assert action["new"] in patch["diff"] and patch["digest"] == action["digest"]
            if kind == "test":
                tested = tool("test_proposal", {"digest": patch["digest"]})
                assert tested["passed"] and tested["digest"] == patch["digest"]
                return evidence[1]
            assert kind == "review" and patch["tests_passed"]
            reviewed = tool("review_proposal", dict(digest=patch["digest"], approve=True,
                note="Read the exact diff and verified the scoped behavior change."))
            assert reviewed["approved"] and reviewed["digest"] == patch["digest"]
            return evidence[2]

        if "ACTION_JSON " in prompt:
            action = json.loads(prompt.split("ACTION_JSON ", 1)[1].splitlines()[0])
            return act(action)

        others = [name for name in team if name != actor]
        participants = {
            2: lambda: (others[0], actor, actor),
            3: lambda: (others[0], actor, others[1]),
            4: lambda: tuple(others),
        }[len(team)]()
        delegated = [n for n, name in enumerate(participants) if name != actor]
        stage = 0
        if "previous_stages" in prompt:
            data = json.loads(prompt.rsplit("\n", 1)[1])
            previous = delegated[3 - data["remaining_waits"] - 1]
            assert not data["missing_results"]
            assert evidence[previous] in data["peer_results"][0]["text"]
            stage = previous + 1
        else:
            check_lead_prompt(prompt)

        old, new = ('"hello"', '"Hello"') if "PATCH_WORKFLOW_GREET" in prompt else ('"bye"', '"Bye"')
        while stage < len(kinds):
            kind, teammate = kinds[stage], participants[stage]
            action = dict(kind=kind, old=old, new=new)
            if stage:
                action["digest"] = tool("inspect_proposal")["digest"]
            if teammate == actor:
                assert stage > 0  # The lead must never perform the edit.
                act(action)
                stage += 1
                continue
            ident = f"phase-{stage}"
            call("send_peer", dict(recipient=teammate, message_id=ident,
                text="ACTION_JSON " + json.dumps(action)))
            call("wait_for_peers", dict(request_ids=[ident], timeout_seconds=30))
            return f"Waiting for {kind} evidence"

        patch = tool("inspect_proposal")
        assert patch["ready_for_human"]
        return f"PATCH READY {patch['digest']}"
    return with_tools(mcp, work)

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
