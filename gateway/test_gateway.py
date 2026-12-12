"""Gateway protocol tests with isolated identity and data services."""
import base64
import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import httpx
from starlette.testclient import TestClient

from access import app_for, create_app
from email_auth import EmailProvider, MISTY_ISSUER, MISTY_ORIGIN, SCOPE
from read_proxy import create_app as read_app

ORIGIN = "https://lighthouse.example"
CALLBACK = "http://127.0.0.1:4747/callback"
RESOURCE = ORIGIN + "/mcp"
EMAIL = "pilot@example.invalid"
PERSON = "6848f504-cf72-4c16-80d4-5b75df0fdd7d"
CHALLENGE = "cada77d0-79c1-47a5-b260-d02a211c07ff"
READ_HEADERS = {"Accept": "application/json, text/event-stream"}


class GatewayTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.file = Path(directory.name) / "allowed-emails"
        self.file.write_text(EMAIL + "\n")
        self.sent = []
        self.confirm_as = EMAIL

        self.identity_active = True
        self.upstream_issuer = MISTY_ISSUER
        self.status_code = 200

        def mailbox(request):
            self.assertEqual(request.headers["x-api-key"], "gw_pilotkey_synthetic-test-only")
            self.assertEqual(str(request.url).split("/v1/auth/")[0], MISTY_ORIGIN)
            issuer = {"issuer": self.upstream_issuer}
            route = request.url.path
            if route == "/v1/auth/issuer":
                return httpx.Response(200, json=issuer)
            if route == f"/v1/auth/people/{PERSON}/status":
                return httpx.Response(self.status_code, json={**issuer, "active": self.identity_active})
            data = json.loads(request.content)
            self.assertEqual(data["client_ip"], "127.0.0.1")
            if route == "/v1/auth/email/start":
                self.sent.append(data)
                return httpx.Response(202, json={**issuer, "challenge_id": CHALLENGE, "expires_in": 600})
            self.assertEqual(route, "/v1/auth/email/confirm")
            if not self.sent or data["code"] != "135790":
                return httpx.Response(400)
            self.assertEqual(data["challenge_id"], CHALLENGE)
            return httpx.Response(200, json={**issuer, "person_id": PERSON, "email": self.confirm_as})

        self.provider = EmailProvider(ORIGIN, "gw_pilotkey_synthetic-test-only",
                                      self.file, [CALLBACK], httpx.MockTransport(mailbox))
        self.http = self.enterContext(TestClient(app_for(self.provider), base_url=ORIGIN, follow_redirects=False,
                                                 client=("127.0.0.1", 4747)))
        self.metadata = {"redirect_uris": [CALLBACK], "token_endpoint_auth_method": "none",
                         "grant_types": ["authorization_code", "refresh_token"], "response_types": ["code"], "scope": SCOPE}
        registration = self.http.post("/register", json=self.metadata)
        self.assertEqual(registration.status_code, 201, registration.text)
        self.client_id = registration.json()["client_id"]
        self.verifier = "a" * 64
        self.params = {"client_id": self.client_id, "response_type": "code", "redirect_uri": CALLBACK,
                       "resource": RESOURCE, "scope": SCOPE, "code_challenge_method": "S256", "state": "laptop-state",
                       "code_challenge": base64.urlsafe_b64encode(hashlib.sha256(self.verifier.encode()).digest()).decode().rstrip("=")}

    def begin(self):
        start = self.http.get("/authorize", params=self.params)
        self.assertIn(start.status_code, (302, 303, 307), start.text)
        page = start.headers["location"]
        self.assertEqual(self.http.get(page).status_code, 200)
        return page

    def sign_in(self):
        page = self.begin()
        self.assertEqual(self.http.post(page, data={"email": EMAIL}, headers={"Origin": ORIGIN, "X-Forwarded-For": "192.0.2.1"}).status_code, 200)
        result = self.http.post(page, data={"code": "135790"}, headers={"Origin": ORIGIN})
        self.assertEqual(result.status_code, 303, result.text)
        target = urlsplit(result.headers["location"])
        self.assertEqual(target.geturl().split("?")[0], CALLBACK)
        params = parse_qs(target.query)
        self.assertEqual(params["state"], ["laptop-state"])
        self.assertEqual(self.http.post(page, data={"code": "135790"}, headers={"Origin": ORIGIN}).status_code, 403)
        return {"client_id": self.client_id, "code_verifier": self.verifier, "redirect_uri": CALLBACK,
                "resource": RESOURCE, "grant_type": "authorization_code", "code": params["code"][0]}

    def rpc(self, token, method, params=None):
        headers = dict(READ_HEADERS)
        if token:
            headers["Authorization"] = "Bearer " + token
        return self.http.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}},
                              headers=headers)

    def test_metadata_and_bindings(self):
        self.assertEqual(self.rpc(None, "tools/list").status_code, 401)
        self.assertEqual(self.http.get("/.well-known/oauth-protected-resource/mcp").json()["resource"], RESOURCE)
        self.assertEqual(self.http.get("/.well-known/oauth-authorization-server").json()["issuer"].rstrip("/"), ORIGIN)
        self.assertEqual(self.http.post("/register", json={**self.metadata, "redirect_uris": ["https://other.example"]}).status_code, 400)
        denial = self.http.get("/authorize", params={**self.params, "resource": "https://other.example"})
        self.assertNotIn("/sign-in/", denial.headers.get("location", ""))
        exchange = self.sign_in()
        for change in ({"resource": ORIGIN}, {"code_verifier": "wrong"}, {"redirect_uri": "http://127.0.0.1:12/other"}):
            self.assertEqual(self.http.post("/token", data={**exchange, **change}).status_code, 400)
        response = self.http.post("/token", data=exchange)
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["expires_in"], 300)
        self.assertEqual(self.http.post("/token", data=exchange).status_code, 400)
        refresh = {"grant_type": "refresh_token", "client_id": self.client_id,
                   "refresh_token": response.json()["refresh_token"], "resource": RESOURCE}
        renewed = self.http.post("/token", data=refresh)
        self.assertEqual(renewed.status_code, 200, renewed.text)
        self.assertEqual(self.http.post("/token", data=refresh).status_code, 400)
        self.assertEqual(self.rpc(response.json()["access_token"], "tools/list").status_code, 401)
        self.file.unlink()
        self.assertEqual(self.rpc(renewed.json()["access_token"], "tools/list").status_code, 401)
        self.assertEqual(self.http.post("/token", data={**refresh, "refresh_token": renewed.json()["refresh_token"]}).status_code, 400)

    def test_mailbox_and_browser(self):
        page = self.begin()
        self.assertEqual(self.http.post(page, data={"email": EMAIL}, headers={"Origin": "https://other.example"}).status_code, 403)
        self.assertEqual(self.http.post(page, data={"email": "unknown@example.invalid"}, headers={"Origin": ORIGIN}).status_code, 403)
        self.assertEqual(self.sent, [])
        self.assertEqual(self.http.post(page, data={"email": EMAIL}, headers={"Origin": ORIGIN, "X-Forwarded-For": "192.0.2.1"}).status_code, 200)
        self.assertEqual(self.http.post(page, data={"code": "111111"}, headers={"Origin": ORIGIN}).status_code, 403)
        self.confirm_as = "other@example.invalid"
        self.assertEqual(self.http.post(page, data={"code": "135790"}, headers={"Origin": ORIGIN}).status_code, 403)
        self.http.cookies.clear()
        self.assertEqual(self.http.post(page, data={"code": "135790"}, headers={"Origin": ORIGIN}).status_code, 403)

    def test_status_and_pinned_issuer(self):
        token = self.http.post("/token", data=self.sign_in()).json()["access_token"]
        for code in (429, 503):
            self.status_code = code
            self.assertEqual(self.rpc(token, "tools/list").status_code, 401)
        self.status_code = 200
        self.identity_active = False
        self.assertEqual(self.rpc(token, "tools/list").status_code, 401)
        self.identity_active = True
        self.upstream_issuer = "misty:staging"
        self.assertEqual(self.rpc(token, "tools/list").status_code, 401)
        with self.assertRaisesRegex(RuntimeError, "issuer mismatch"), TestClient(app_for(self.provider)):
            pass

    @unittest.skipUnless(os.environ.get("MISTY_ROUTER_CHECK"), "run gateway/check_misty.py with Misty's dependencies")
    def test_sign_in_with_misty_gateway(self):
        # The runner adds the exact public gateway release to an isolated Python path.
        import secrets
        from src.api import deps
        from src.api.app import create_app as misty_app
        from src.api.hashing import generate_key
        from src.storage.in_memory import InMemoryStorageAdapter

        class Directory:
            person = {"id": PERSON, "active": True, "primary_email": EMAIL}

            def get_person_by_email(self, email):
                return self.person if self.person["primary_email"] == email else None

            def get_person(self, person_id):
                return self.person if person_id == PERSON else None

        class Mailbox:
            sent = {}

            def request_code(self, subject, email):
                self.sent[subject] = (email, f"{secrets.randbelow(1000000):06d}")

            def confirm_code(self, subject, code):
                email, expected = self.sent.get(subject, (None, None))
                return email if code == expected else None

        app, store, directory, mail = misty_app(), InMemoryStorageAdapter(), Directory(), Mailbox()
        app.dependency_overrides[deps.get_storage] = lambda: store
        app.dependency_overrides[deps.get_directory] = lambda: directory
        app.dependency_overrides[deps.get_verification] = lambda: mail
        self.provider.transport = httpx.ASGITransport(app=app)
        self.provider.expected_issuer = "misty:local"

        def consumer(name, scopes):
            token, prefix, digest = generate_key()
            store.create_api_key(name=name, prefix=prefix, key_hash=digest, scopes=scopes, actor="test")
            return token

        self.provider.service_key = consumer("wrong-scope", ["auth:status"])
        headers = {"Origin": ORIGIN, "X-Forwarded-For": "198.51.100.87"}
        page = self.begin()
        self.assertEqual(self.http.post(page, data={"email": EMAIL}, headers=headers).status_code, 403)
        self.assertEqual(mail.sent, {})
        self.provider.service_key = consumer("lighthouse-test", ["auth:email", "auth:status"])
        # Startup now checks /v1/auth/issuer on the actual pinned Misty router.
        self.http = self.enterContext(TestClient(app_for(self.provider), base_url=ORIGIN, follow_redirects=False,
                                                 client=("127.0.0.1", 4747)))
        page = self.begin()
        self.assertEqual(self.http.post(page, data={"email": EMAIL}, headers=headers).status_code, 200)
        self.assertEqual(len(mail.sent), 1)
        email, otp = next(iter(mail.sent.values()))
        self.assertEqual(email, EMAIL)
        self.assertEqual(self.http.post(page, data={"code": "000001" if otp == "000000" else "000000"},
                                       headers=headers).status_code, 403)
        result = self.http.post(page, data={"code": otp}, headers=headers)
        self.assertEqual(result.status_code, 303)
        code = parse_qs(urlsplit(result.headers["location"]).query)["code"][0]
        tokens = self.http.post("/token", data={"grant_type": "authorization_code", "code": code,
                                "code_verifier": self.verifier, "client_id": self.client_id,
                                "redirect_uri": CALLBACK, "resource": RESOURCE})
        self.assertEqual(tokens.status_code, 200, tokens.text)
        access = tokens.json()["access_token"]
        initialized = self.rpc(access, "initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                                      "clientInfo": {"name": "synthetic-laptop", "version": "1"}})
        self.assertEqual(initialized.status_code, 200, initialized.text)
        self.assertIn("serverInfo", initialized.json()["result"])
        directory.person["active"] = False
        self.assertEqual(self.rpc(access, "tools/list").status_code, 401)

    def test_missing_settings_stop_startup(self):
        with patch.dict(os.environ, {}, clear=True), self.assertRaises(ValueError):
            create_app()

    @unittest.skipUnless(os.environ.get("MCP_BINARY"), "set MCP_BINARY to run the genuine upstream server")
    def test_approved_upstream_context(self):
        token = self.http.post("/token", data=self.sign_in()).json()["access_token"]
        result = self.rpc(token, "tools/call", {"name": "load_database_context", "arguments": {}})
        self.assertEqual(result.status_code, 200, result.text)
        self.assertIn("lighthouse_timeline", result.json()["result"]["content"][0]["text"])

    @unittest.skipUnless(os.environ.get("MCP_QUERY_CHECK") == "1", "requires the local Core read proxy")
    def test_approved_reads_real_core(self):
        token = self.http.post("/token", data=self.sign_in()).json()["access_token"]
        tools = self.rpc(token, "tools/list").json()["result"]["tools"]
        self.assertEqual(len(tools), 9)
        self.assertIn("query_sql", [entry["name"] for entry in tools])
        result = self.rpc(token, "tools/call", {"name": "query_sql", "arguments": {
            "db": "lighthouse_raw", "q": "SELECT 1 AS remote_probe"}}).json()["result"]
        self.assertFalse(result.get("isError"))
        payload = json.loads(result["content"][0]["text"])
        self.assertEqual(payload["rows"], [{"remote_probe": 1}])
        self.assertEqual(payload["metadata"]["completeness"], "complete")
        self.assertIn("limit_added", [warning["code"] for warning in payload["warnings"]])


class DatabaseBoundaryTests(unittest.TestCase):
    def test_path_method_database_and_credentials(self):
        seen = []

        def core(request):
            self.assertEqual(request.headers["authorization"], "Bearer private-core-key")
            seen.append((request.method, request.url.path))
            if request.url.path.endswith("/database"):
                return httpx.Response(200, json=[{"iox::database": "lighthouse_raw"}, {"iox::database": "private"}])
            return httpx.Response(200, json=[{"count": 4}])

        with TestClient(read_app("private-core-key", transport=httpx.MockTransport(core))) as http:
            for path in ("/api/v3/write_lp", "/api/v3/configure/token/admin", "/api/v3/configure/database"):
                self.assertIn(http.post(path).status_code, (403, 404, 405))
            query = {"db": "lighthouse_raw", "q": "SELECT 1"}
            self.assertEqual(http.post("/api/v3/query_sql?db=other", json=query).status_code, 403)
            self.assertEqual(http.post("/api/v3/query_sql", json={**query, "db": "private"}).status_code, 403)
            self.assertEqual(seen, [])
            result = http.post("/api/v3/query_sql", headers={"Authorization": "Bearer external"}, json=query)
            self.assertEqual(result.json(), [{"count": 4}])
            self.assertEqual(http.get("/api/v3/configure/database?format=json").json(), ["lighthouse_raw"])
            self.assertEqual(len(seen), 2)


if __name__ == "__main__":
    unittest.main()
