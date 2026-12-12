"""MCP SDK authorization-code flow with verified mailbox ownership from Misty."""
import html
import re
import secrets
import time
from dataclasses import dataclass
from ipaddress import ip_address
from pathlib import Path
from uuid import UUID
from urllib.parse import urlsplit

import httpx
from cachetools import TTLCache
from fastmcp.server.auth.auth import AccessToken, OAuthProvider, TokenHandler
from mcp.server.auth.middleware.client_auth import ClientAuthenticator
from mcp.server.auth.provider import (
    AuthorizationCode, AuthorizationParams, AuthorizeError, RefreshToken, RegistrationError,
    TokenError, construct_redirect_uri,
)
from mcp.server.auth.routes import cors_middleware
from mcp.server.auth.settings import ClientRegistrationOptions, RevocationOptions
from mcp.shared.auth import OAuthToken
from starlette.responses import HTMLResponse, JSONResponse, PlainTextResponse, RedirectResponse
from starlette.routing import Route

MISTY_ORIGIN = "https://api.utmist.ca"
MISTY_ISSUER = "misty:production"
SCOPE = "lighthouse:read"
COOKIE = "__Host-lighthouse-login"
SAFE_HEADERS = {"Cache-Control": "no-store", "Referrer-Policy": "no-referrer", "X-Content-Type-Options": "nosniff",
                "Content-Security-Policy": "default-src 'none'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'"}


def secret():
    return secrets.token_urlsafe(32)


def permitted_redirect(uri):
    parsed = urlsplit(uri)
    return (parsed.scheme == "http" and parsed.hostname in {"127.0.0.1", "localhost", "::1"} and
            parsed.port is not None and not parsed.username and not parsed.password and not parsed.fragment and
            not parsed.query and bool(parsed.path.strip("/")))


@dataclass
class Login:
    client_id: str
    params: AuthorizationParams
    challenge: str = ""
    browser: str = ""
    email: str = ""


class Grant(AuthorizationCode):
    email: str


class Refresh(RefreshToken):
    email: str
    previous_access: str


class EmailProvider(OAuthProvider):
    def __init__(self, origin, service_key, allowlist: Path, callbacks, transport=None, expected_issuer=MISTY_ISSUER):
        super().__init__(base_url=origin, required_scopes=[SCOPE],
                         client_registration_options=ClientRegistrationOptions(enabled=True, valid_scopes=[SCOPE],
                                                                               default_scopes=[SCOPE]),
                         revocation_options=RevocationOptions(enabled=True))
        self.origin = origin
        self.resource = origin + "/mcp"
        self.expected_issuer = expected_issuer
        self.service_key = service_key
        self.transport = transport
        self.allowlist = allowlist
        self.callbacks = set(callbacks)
        if not self.callbacks or not all(permitted_redirect(uri) for uri in self.callbacks):
            raise ValueError("Configure exact laptop loopback callback URLs including ports and paths")
        if not re.fullmatch(r"gw_[A-Za-z0-9-]{8}_[A-Za-z0-9_-]+", service_key):
            raise ValueError("Expected a scoped Misty gateway consumer key")
        self.allowlist.read_text(encoding="utf-8")
        # Single worker. Each synchronous consume/replace is atomic across async requests.
        self.clients = TTLCache(1024, 30 * 86400)
        self.logins = TTLCache(1024, 600)
        self.codes = TTLCache(1024, 60)
        self.access = TTLCache(2048, 300)
        self.refresh = TTLCache(2048, 8 * 3600)
        self.pairs = TTLCache(2048, 300)

    def allowed(self, email):
        try:
            lines = self.allowlist.read_text(encoding="utf-8").splitlines()
        except (OSError, UnicodeError):
            return False
        return bool(email) and email in {line.strip().lower() for line in lines if line.strip() and not line.startswith("#")}

    async def get_client(self, client_id):
        return self.clients.get(client_id)

    async def register_client(self, client_info):
        if not client_info.redirect_uris or any(str(u) not in self.callbacks for u in client_info.redirect_uris):
            raise RegistrationError("invalid_redirect_uri", "Register an approved laptop callback")
        self.clients[client_info.client_id] = client_info

    async def authorize(self, client, params):
        if params.resource != self.resource or (params.scopes or [SCOPE]) != [SCOPE]:
            raise AuthorizeError("invalid_request", "Request the Lighthouse resource and read scope")
        if not re.fullmatch(r"[A-Za-z0-9_-]{43}", params.code_challenge):
            raise AuthorizeError("invalid_request", "Expected an S256 challenge")
        transaction = secret()
        self.logins[transaction] = Login(client.client_id, params)
        return f"{self.origin}/sign-in/{transaction}"

    async def misty(self, path, payload=None, expected=200):
        try:
            async with httpx.AsyncClient(base_url=MISTY_ORIGIN, headers={"X-API-Key": self.service_key},
                                         transport=self.transport, trust_env=False, timeout=8, follow_redirects=False) as client:
                response = await client.request("GET" if payload is None else "POST", "/v1/auth/" + path, json=payload)
            if response.status_code != expected:
                return None
            data = response.json()
            if isinstance(data, dict) and data.get("issuer") == self.expected_issuer:
                return data
        except (httpx.HTTPError, ValueError):
            pass
        return None

    async def active(self, person):
        status = await self.misty(f"people/{person}/status")
        return status is not None and status.get("active") is True

    def form(self, login):
        callback = html.escape(str(login.params.redirect_uri))
        redirect = urlsplit(str(login.params.redirect_uri))
        headers = dict(SAFE_HEADERS)
        # Chromium applies form-action to the final OAuth redirect after this form.
        headers["Content-Security-Policy"] = headers["Content-Security-Policy"].replace(
            "form-action 'self'", f"form-action 'self' {redirect.scheme}://{redirect.netloc}")
        field = ('<label>Email address <input name="email" type="email" required autocomplete="email"></label>'
                 '<button>Send email code</button>')
        if login.email:
            field = ('<label>Six-digit code <input name="code" inputmode="numeric" pattern="[0-9]{6}" '
                     'required autocomplete="one-time-code"></label><button>Allow read access</button>')
        return HTMLResponse(f'<!doctype html><html lang="en"><meta charset="utf-8"><title>Lighthouse sign-in</title>'
                            f'<h1>Sign in to Lighthouse</h1><p>Allow the laptop client at <code>{callback}</code> '
                            f'to read Lighthouse telemetry.</p><form method="post">{field}</form></html>',
                            headers=headers)

    async def sign_in(self, request):
        transaction = request.path_params["transaction"]
        login = self.logins.get(transaction)
        denied = PlainTextResponse("Sign-in unavailable. Restart from your laptop client.", 403, headers=SAFE_HEADERS)
        if login is None:
            return denied
        if request.method == "GET" and not login.browser:
            login.browser = secret()
            response = self.form(login)
            response.set_cookie(COOKIE, login.browser, secure=True, httponly=True, samesite="strict", max_age=600)
            return response
        if not secrets.compare_digest(request.cookies.get(COOKIE, ""), login.browser) or not login.browser:
            return denied
        if request.method == "GET":
            return self.form(login)
        if request.headers.get("origin") != self.origin:
            return denied
        # The socket peer is authoritative. Uvicorn proxy-header processing is disabled.
        try:
            peer = str(ip_address(request.client.host)) if request.client else None
        except ValueError:
            return denied
        if not peer:
            return denied
        form = await request.form()
        if not login.email:
            email = str(form.get("email", "")).strip().lower()
            if not self.allowed(email):
                return denied
            login.email = email
            data = await self.misty("email/start", {"email": email, "client_ip": peer}, expected=202)
            try:
                login.challenge = str(UUID(data["challenge_id"])) if data else ""
            except (KeyError, ValueError, TypeError, AttributeError):
                login.challenge = ""
            if not login.challenge:
                self.logins.pop(transaction, None)
                return denied
            return self.form(login)
        code = form.get("code", "")
        if not isinstance(code, str) or not re.fullmatch(r"[0-9]{6}", code) or not self.allowed(login.email) or not login.challenge:
            return denied
        identity = await self.misty("email/confirm", {"challenge_id": login.challenge, "code": code, "client_ip": peer})
        if not identity or identity.get("email") != login.email:
            return denied
        try:
            person = str(UUID(identity["person_id"]))
        except (KeyError, ValueError, TypeError, AttributeError):
            return denied
        if not self.allowed(login.email) or self.logins.pop(transaction, None) is None:
            return denied
        value = secret()
        params = login.params
        self.codes[value] = Grant(code=value, client_id=login.client_id, code_challenge=params.code_challenge,
                                              redirect_uri=params.redirect_uri, scopes=[SCOPE], resource=self.resource,
                                              redirect_uri_provided_explicitly=params.redirect_uri_provided_explicitly,
                                              subject=person, email=login.email, expires_at=time.time() + 60)
        target = construct_redirect_uri(str(params.redirect_uri), code=value, state=params.state)
        result = RedirectResponse(target, 303, headers=SAFE_HEADERS)
        result.delete_cookie(COOKIE, secure=True, httponly=True, samesite="strict")
        return result

    async def load_authorization_code(self, client, authorization_code):
        code = self.codes.get(authorization_code)
        return code if code and code.client_id == client.client_id else None

    async def issue(self, client, person, email, refresh_deadline):
        if not self.allowed(email) or refresh_deadline <= time.time() or not await self.active(person):
            raise TokenError("invalid_grant", "Sign in again")
        access, refresh = secret(), secret()
        common = dict(client_id=client.client_id, scopes=[SCOPE], resource=self.resource, subject=person)
        self.access[access] = AccessToken(token=access, expires_at=int(time.time()) + 300,
                                          claims={"iss": self.origin, "email": email, "misty_issuer": self.expected_issuer}, **common)
        self.refresh[refresh] = Refresh(token=refresh, previous_access=access, email=email, expires_at=refresh_deadline, **common)
        self.pairs[access] = refresh
        return OAuthToken(access_token=access, refresh_token=refresh, token_type="Bearer", expires_in=300, scope=SCOPE)

    async def exchange_authorization_code(self, client, authorization_code):
        if self.codes.pop(authorization_code.code, None) is None:
            raise TokenError("invalid_grant", "Sign in again")
        return await self.issue(client, authorization_code.subject, authorization_code.email, int(time.time()) + 8 * 3600)

    async def load_refresh_token(self, client, refresh_token):
        token = self.refresh.get(refresh_token)
        return token if token and token.client_id == client.client_id else None

    async def exchange_refresh_token(self, client, refresh_token, scopes):
        if self.refresh.pop(refresh_token.token, None) is None or scopes != [SCOPE]:
            raise TokenError("invalid_grant", "Sign in again")
        self.access.pop(refresh_token.previous_access, None)
        self.pairs.pop(refresh_token.previous_access, None)
        return await self.issue(client, refresh_token.subject, refresh_token.email, refresh_token.expires_at)

    async def load_access_token(self, token):
        access = self.access.get(token)
        if (access and access.expires_at > time.time() and access.resource == self.resource and
                access.claims["iss"] == self.origin and access.scopes == [SCOPE] and self.allowed(access.claims["email"]) and
                await self.active(access.subject)):
            return access
        return None

    async def revoke_token(self, token):
        refresh = token.token if isinstance(token, Refresh) else self.pairs.get(token.token)
        pair = self.refresh.pop(refresh, None)
        if pair:
            self.pairs.pop(pair.previous_access, None)
            self.access.pop(pair.previous_access, None)

    async def token_endpoint(self, request):
        form = await request.form()
        if form.getlist("resource") != [self.resource]:
            return JSONResponse({"error": "invalid_target"}, status_code=400, headers={"Cache-Control": "no-store"})
        return await TokenHandler(self, ClientAuthenticator(self)).handle(request)

    def get_routes(self, mcp_path=None):
        routes = super().get_routes(mcp_path)
        return [Route("/token", cors_middleware(self.token_endpoint, ["POST", "OPTIONS"]), methods=["POST", "OPTIONS"]),
                Route("/sign-in/{transaction}", self.sign_in, methods=["GET", "POST"]),
                *(route for route in routes if route.path != "/token")]
