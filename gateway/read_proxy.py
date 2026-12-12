"""Restrict the Core capability to the vendor's read endpoints on a dedicated instance."""
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response, StreamingResponse
from starlette.routing import Route

DATABASES = frozenset({"lighthouse_raw", "lighthouse_timeline", "lighthouse_hourly", "lighthouse_daily"})
QUERY_PATHS = ("/api/v3/query_sql", "/api/v3/query_influxql")
LIST_PATH = "/api/v3/configure/database"
MAX_BODY = 65536
SAFE_HEADERS = {"content-type", "x-influxdb-version", "x-influxdb-build", "cluster-uuid"}


async def forward(request: Request):
    path = request.url.path
    params, payload = {}, None
    if path == LIST_PATH:
        if request.scope["query_string"] != b"format=json":
            return PlainTextResponse("Unsupported database listing", 403)
        params = {"format": "json"}
    elif request.scope["query_string"]:
        return PlainTextResponse("Unexpected query parameters", 403)
    if path in QUERY_PATHS:
        body = bytearray()
        async for chunk in request.stream():
            if len(body) + len(chunk) > MAX_BODY:
                return PlainTextResponse("Query too large", 413)
            body.extend(chunk)
        try:
            payload = json.loads(body)
        except (ValueError, UnicodeError):
            return PlainTextResponse("Invalid JSON", 400)
        if not isinstance(payload, dict) or not isinstance(payload.get("db"), str) or payload["db"] not in DATABASES:
            return PlainTextResponse("Database unavailable", 403)
        if payload.keys() - {"db", "q", "format", "params"} or not isinstance(payload.get("q"), str):
            return PlainTextResponse("Invalid query parameters", 400)
    client = request.app.state.client
    message = client.build_request(request.method, path, params=params, json=payload,
                                   headers={"accept": request.headers.get("accept", "*/*")})
    try:
        response = await client.send(message, stream=True)
    except httpx.RequestError:
        return PlainTextResponse("Core unavailable", 502)
    if path == LIST_PATH and response.is_success:
        try:
            entries = json.loads(await response.aread())
            if isinstance(entries, dict):
                entries = entries["databases"]
            names = [item.get("iox::database", item.get("name")) if isinstance(item, dict) else item for item in entries]
            return Response(json.dumps([name for name in names if name in DATABASES]), media_type="application/json")
        except (ValueError, KeyError, TypeError, httpx.RequestError):
            return PlainTextResponse("Unexpected database listing", 502)
        finally:
            await response.aclose()
    if response.is_redirect:
        await response.aclose()
        return PlainTextResponse("Unexpected Core redirect", 502)

    async def chunks():
        try:
            async for chunk in response.aiter_bytes():
                yield chunk
        finally:
            await response.aclose()

    headers = {k: v for k, v in response.headers.items() if k in SAFE_HEADERS}
    return StreamingResponse(chunks(), status_code=response.status_code, headers=headers)


def create_app(token, core="http://influxdb:8181", transport=None):
    if not token or any(c.isspace() for c in token):
        raise ValueError("Expected a Core token")

    @asynccontextmanager
    async def lifespan(app):
        async with httpx.AsyncClient(base_url=core, headers={"Authorization": "Bearer " + token},
                                     timeout=30, follow_redirects=False, trust_env=False, transport=transport) as client:
            app.state.client = client
            yield

    return Starlette(lifespan=lifespan, routes=[
        *(Route(path, forward, methods=["POST"]) for path in QUERY_PATHS),
        *(Route(path, forward, methods=["GET"]) for path in (LIST_PATH, "/health", "/ping")),
    ])


if __name__ == "__main__":
    token = Path(os.environ.get("MCP_CORE_TOKEN_FILE", "/run/secrets/mcp_core_token")).read_text().strip()
    app = create_app(token, os.environ.get("MCP_CORE_ORIGIN", "http://influxdb:8181"))
    # This alias resolves only on the private MCP network. The Core-facing NIC stays closed.
    uvicorn.run(app, host=os.environ.get("MCP_READ_BIND", "mcp-read-private"), port=8182,
                access_log=False, proxy_headers=False)
