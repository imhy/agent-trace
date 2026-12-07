"""Qualify the three optional public query profiles separately from tool replay."""
import json
from scoped_stack import post, rejects, scoped_stack


def smoke():
    with scoped_stack() as stack:
        scope = stack.scopes[0]
        enabled = stack.api("capabilities", {"scope": scope})
        assert enabled["scope"] == scope
        rejects(stack.api, "capabilities", {"scope": stack.scopes[2]})
        flags = {"Q11": "external_sharing", "Q14": "ai_search", "Q16": "mcp_investigation"}
        disabled = {}
        for family, flag in flags.items():
            assert enabled[flag] is False, (family, enabled)
            disabled[family] = dict(status="disabled", profile=flag, scope=scope,
                                    fixture="query_profiles.py", expected=False, actual=enabled[flag])
        rpc = dict(jsonrpc="2.0", id=1, method="tools/list")
        tools = post("http://" + stack.http + "/mcp", rpc)["result"]["tools"]
        names = sorted(tool["name"] for tool in tools)
        assert enabled["mcp_tool_replay"] is True
        assert names == ["mcp_spawn_replay_sandbox", "replay_tool_call"], names
        disabled["Q16"]["available_replay_tools"] = names
        return dict(disabled=disabled, capabilities=enabled)


if __name__ == "__main__":
    print(json.dumps(smoke(), sort_keys=True))
