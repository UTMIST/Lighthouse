"""Authenticated HTTP transport for the official InfluxData stdio server."""
from contextlib import asynccontextmanager
import os
from pathlib import Path
from urllib.parse import urlsplit

import uvicorn
from fastmcp import FastMCP
from fastmcp.client.transports import StdioTransport
from email_auth import EmailProvider

ROOT = Path(__file__).resolve().parent


def https_setting(name):
    value = os.environ.get(name, "")
    url = urlsplit(value)
    if url.scheme != "https" or not url.hostname or url.username or url.password or url.query or url.fragment:
        raise ValueError(f"{name} must be an absolute HTTPS URL")
    return value


def create_app():
    origin = https_setting("MCP_PUBLIC_ORIGIN").rstrip("/")
    if urlsplit(origin).path:
        raise ValueError("MCP_PUBLIC_ORIGIN must contain only scheme and authority")
    key_path = Path(os.environ.get("MCP_MISTY_KEY_FILE", "/run/secrets/misty_gateway_key"))
    auth = EmailProvider(origin, key_path.read_text().strip(),
                         Path(os.getenv("MCP_ALLOWLIST", "/run/lighthouse-access/allowed-emails")),
                         os.getenv("MCP_CLIENT_REDIRECT_URIS", "").split())
    return app_for(auth)


def app_for(auth):
    transport = StdioTransport(
        command=os.environ.get("MCP_BINARY", str(ROOT / "node_modules/.bin/influxdb-mcp-server")),
        args=[], cwd=str(ROOT), keep_alive=False,
        env={
            "INFLUX_DB_INSTANCE_URL": os.environ.get("MCP_QUERY_ORIGIN", "http://mcp-read-private:8182"),
            "INFLUX_DB_PRODUCT_TYPE": "core",
            "INFLUX_DB_TOKEN": "read-proxy",
            "INFLUX_MCP_TOOL_PROFILE": "readonly",
            "MCP_LOG_TOOL_CALLS": "false",
        },
    )
    server = FastMCP.as_proxy(transport, name="Lighthouse", auth=auth)
    app = server.http_app(path="/mcp", stateless_http=True, json_response=True)
    original_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(app):
        if not await auth.misty("issuer"):
            raise RuntimeError("Misty email login unavailable or issuer mismatch")
        async with original_lifespan(app) as state:
            yield state

    app.router.lifespan_context = lifespan
    return app


if __name__ == "__main__":
    uvicorn.run(create_app(), host="0.0.0.0", port=8080, access_log=False, proxy_headers=False)
