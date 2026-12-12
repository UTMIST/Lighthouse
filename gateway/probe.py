"""Make a read-only MCP request through the pinned stdio server. Python standard library."""
import argparse
import asyncio
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ["docker", "compose", "-f", str(ROOT / "compose.yaml")]
if os.getenv("LIGHTHOUSE_HOST_FILE"):
    COMPOSE.extend(["-f", str(ROOT / os.environ["LIGHTHOUSE_HOST_FILE"])])
COMPOSE.extend(["-f", str(ROOT / "compose.gateway.yaml"), "run", "--rm", "-T", "mcp-stdio"])
READ_TOOLS = {"query_sql", "query_influxql", "list_tables", "describe_table", "investigate_database",
              "health_check", "list_databases", "load_database_context", "get_help"}


async def run_probe(command, tool, arguments):
    proc = await asyncio.create_subprocess_exec(*command, stdin=asyncio.subprocess.PIPE,
                                                stdout=asyncio.subprocess.PIPE, limit=32 * 1024 * 1024)

    async def send(method, params, request_id=None):
        request = {"jsonrpc": "2.0", "method": method, "params": params}
        if request_id is not None:
            request["id"] = request_id
        proc.stdin.write((json.dumps(request) + "\n").encode())
        await proc.stdin.drain()
        if request_id is None:
            return
        while line := await proc.stdout.readline():
            msg = json.loads(line)
            if msg.get("id") == request_id:
                if "error" in msg:
                    raise ValueError(str(msg["error"]))
                return msg["result"]
        raise ValueError("MCP process exited before replying")

    try:
        info = await send("initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                         "clientInfo": {"name": "lighthouse-probe", "version": "1"}}, 1)
        if info.get("serverInfo", {}).get("version") != "2.1.0":
            raise ValueError("Unexpected InfluxData MCP version")
        await send("notifications/initialized", {})
        listing = await send("tools/list", {}, 2)
        if {entry["name"] for entry in listing["tools"]} != READ_TOOLS:
            raise ValueError("Expected the pinned readonly tool set")
        if tool == "tools/list":
            return listing, True
        result = await send("tools/call", {"name": tool, "arguments": arguments}, 3)
        content = result["content"][0]["text"]
        try:
            content = json.loads(content)
        except ValueError:
            pass
        return content, not result.get("isError", False)
    finally:
        proc.stdin.close()
        try:
            await asyncio.wait_for(proc.wait(), 3)
        except TimeoutError:
            proc.kill()
            await proc.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("db", nargs="?")
    parser.add_argument("sql", nargs="?")
    parser.add_argument("--tool", choices=sorted(READ_TOOLS | {"tools/list"}))
    parser.add_argument("--args", default="{}", help="JSON object for --tool")
    parser.add_argument("--command", nargs=argparse.REMAINDER, help="external local stdio command and arguments")
    opts = parser.parse_args()
    if not opts.tool and not (opts.db and opts.sql):
        parser.error("pass DB SQL or --tool NAME")
    tool = opts.tool or "query_sql"
    args = json.loads(opts.args) if opts.tool else {"db": opts.db, "q": opts.sql}
    try:
        result, ok = asyncio.run(asyncio.wait_for(run_probe(opts.command or COMPOSE, tool, args), timeout=120))
    except (OSError, ValueError, TimeoutError, KeyError) as error:
        sys.exit(f"MCP request failed: {error}")
    print(json.dumps(result, ensure_ascii=False))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
