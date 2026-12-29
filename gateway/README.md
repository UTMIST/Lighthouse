# Query Lighthouse

The local pilot runs the official InfluxData 2.1.0 stdio server with its readonly profile. The shared TT deployment adds FastMCP Streamable HTTP and the club’s existing Sign in with Misty service. The database context contains the event dictionary, retention cutoffs, parameterized investigation queries and result-reporting rules. [Upstream tool release](https://github.com/influxdata/influxdb3_mcp_server/tree/v2.1.0) · [Lighthouse database context](context/lighthouse.md)

## Local pilot

Run these commands from the repository root after starting the synthetic pilot.

```sh
docker compose -f compose.yaml -f compose.gateway.yaml build mcp-stdio mcp-read-proxy
python3 gateway/probe.py --tool tools/list
python3 gateway/probe.py --tool load_database_context
python3 gateway/probe.py lighthouse_raw "SELECT COUNT(*) AS n FROM logs WHERE producer='misty' AND environment='pilot'"
```

To connect a local stdio-capable MCP client, use executable `docker` with arguments `compose -f /absolute/path/to/compose.yaml -f /absolute/path/to/compose.gateway.yaml run --rm -T mcp-stdio`. Tool errors give the probe a nonzero exit status. Successful SQL returns upstream JSON including rows, warnings and completeness. The official readonly tool set is load_database_context, get_help, list_databases, list_tables, describe_table, investigate_database, query_sql, query_influxql and health_check. Core caps concurrent database queries in the base Compose file.

## Connect a laptop to the TT pilot

Ask the operator for the gateway’s private HTTPS origin and use a Tailscale account with access to TT. Open `/.well-known/oauth-protected-resource/mcp` at that origin to check connectivity. A reachable gateway returns JSON containing the resource URL and the `lighthouse:read` scope.

For Codex CLI, replace `lighthouse.example.invalid` below with the gateway hostname and use the callback registered on TT. [Codex configuration reference](https://learn.chatgpt.com/docs/config-file/config-reference)

```toml
[mcp_servers.lighthouse]
url = "https://lighthouse.example.invalid/mcp"
oauth_resource = "https://lighthouse.example.invalid/mcp"
scopes = ["lighthouse:read"]

[mcp_servers.lighthouse.oauth]
callback_port = 4747
callback_url = "http://127.0.0.1:4747/callback"
```

Run `codex mcp login lighthouse --oauth-client-registration dcr`, then enter your approved Misty primary email and its one-time code in the browser. After sign-in, ask the agent to look up a recent recording support reference. Use `python3 pilot/replay.py` on TT to generate fresh synthetic references when previous timelines expire.

## Shared sign-in on TT

1. Give Lighthouse a dedicated consumer key for Sign in with Misty. An authorized Misty operator issues it using `gateway-keys issue --name lighthouse-tt --scopes auth:email auth:status` in Misty's normal key-management environment, then transfers the plaintext directly to the protected file `.lighthouse/secrets/misty-gateway-key` on TT. Use mode 0444 under the private 0700 secrets directory so the non-root gateway container can read its single mount. The backend pins the HTTPS origin `https://api.utmist.ca` and issuer `misty:production`. It requires a successful authenticated issuer check at startup. The existing Misty gateway handles directory eligibility and email delivery. [Public email-login contract](https://github.com/UTMIST/Misty/blob/2e22ebb4b99242d735ab5cea819aea8a4ab927d3/services/gateway/docs/API.md#email-login) · [Misty key management](https://github.com/UTMIST/Misty/blob/2e22ebb4b99242d735ab5cea819aea8a4ab927d3/services/gateway/src/cli.py)
2. Make `.lighthouse/access` and create `allowed-emails` inside it, with one approved address per line. Give container UID 65532 directory traversal and file-read access. Mode 0755 on the mounted directory and 0444 on the file work under the private `.lighthouse` parent. Replace this file atomically to grant or revoke access. The directory mount makes replacements visible. A missing file, empty allowlist or unverified mailbox denies access.
3. Configure these environment settings for Compose. Substitute the HTTPS origin of the club's private TT endpoint. On TT, [load the installation’s `.lighthouse/host.env`](../ops/README.md#pin-each-installation) so the project, loopback ports and storage match bootstrap. The stdio probe honors that overlay as well. Start with one explicit fixed loopback callback your laptop client supports. Add other approved callback URLs as a space-separated list. Each must include an HTTP loopback host, explicit port and path.

```sh
export MCP_PUBLIC_ORIGIN=https://lighthouse.example.invalid
export MCP_CLIENT_REDIRECT_URIS=http://127.0.0.1:4747/callback
docker compose -f compose.yaml -f "$LIGHTHOUSE_HOST_FILE" -f compose.gateway.yaml --profile gateway up --build -d mcp-gateway
```

4. On TT, route the **entire** gateway HTTPS origin to `127.0.0.1:18080` through the approved private TLS reverse proxy. This includes authorization server metadata, protected resource metadata, /register, /authorize, /sign-in, /token, /revoke and /mcp. Preserve the external HTTPS origin. Disable access logs that record login URLs, query strings or credentials. Configure the laptop client to use the matching callback and add `https://<TT-private-host>/mcp`. The client must implement OAuth discovery, dynamic client registration, S256 PKCE and the resource parameter at authorization and token exchange. [MCP authorization](https://modelcontextprotocol.io/specification/2025-11-25/basic/authorization)
5. Before admitting live data, sign in through the approved laptop route. Check that an approved engineer can read the fixture, an unlisted email cannot request a code, and removing an approved address denies both existing access and renewal. Confirm delivery with the club's real mail configuration during that acceptance check.

Misty verifies each eligible member’s active primary email and returns the canonical person UUID. Lighthouse binds that UUID and the allowlisted address to its own five-minute read token. The gateway binds the browser session, callback, S256 challenge and Misty challenge ID, and consumes each successful transaction once. It rechecks the local email list and Misty's person status at token issue, renewal and every protected request. A disabled person, unavailable directory, rate limit or unexpected issuer denies access. A confirmed primary email is recorded for the sign-in session. Misty’s status endpoint reports current activity by UUID. Refresh tokens rotate and expire eight hours after the original sign-in.

The gateway supplies its observed TCP peer in Misty's client_ip field and ignores browser-supplied forwarding headers. A TLS proxy on TT can make multiple engineers share one client-IP quota. Only the backend holds the Misty application credential and only the query proxy holds the Core credential. The single gateway worker stores bounded, expiring registrations, pending sign-ins and grants in memory. Restarting it invalidates those grants and requires re-registration and sign-in. Keep one worker and one gateway replica with this configuration.

## Database access boundary

Core 3.12.3 supports administrator tokens. Bootstrap gives the internal query proxy its own named Core token. The stdio server receives a placeholder, and laptop clients receive only a Lighthouse access token. The query proxy listens on the internal MCP bridge and exposes just the SQL and InfluxQL POSTs, database listing, health and ping. It checks the requested database against the four Lighthouse tiers, filters database names and routes queries to a fixed Core origin. Upstream v2.1.0 additionally enforces its read-only statement checks. Run a dedicated Lighthouse Core instance containing data readable by every approved engineer. System catalogs and query visibility make this isolation important. The proxy permits neither writes nor Core administrative API routes. [Core token model](https://docs.influxdata.com/influxdb3/core/admin/tokens/)

The local probe and HTTP gateway use different trust paths. Docker access grants local administrative control, so reserve the stdio command for trusted pilot operators. Use the email-authenticated URL for laptop engineers.

## Verify changes

Build the gateway image and run its focused HTTP and database-boundary tests from the repository root. They register a simulated laptop client, complete code exchange with a simulated Misty identity service, query real upstream context, and exercise revocation and rejected database operations.

```sh
docker compose -f compose.yaml -f compose.gateway.yaml build mcp-gateway
docker run --rm --network none --read-only --tmpfs /tmp \
  -e MCP_BINARY=/srv/gateway/node_modules/.bin/influxdb-mcp-server \
  -v "$PWD/gateway/test_gateway.py:/srv/gateway/test_gateway.py:ro" \
  lighthouse-mcp-gateway python -m unittest -v test_gateway
```

The synthetic tests exercise the HTTP protocol in-process with an HTTPS test origin. The local database pilot uses actual Docker networking, a named Core credential and the released vendor process. The private TT URL, laptop browser and deployed Misty email delivery require a separate live acceptance run.

To exercise FastMCP against the real Sign in with Misty routes, run the following contract test. It reads revision 2e22ebb4 from the sibling Misty clone, starts both ASGI applications locally, and registers two ephemeral scoped consumer keys. The actual Misty router authenticates the application, creates the challenge, checks active primary email and binds the challenge to a person. Synthetic directory/mail adapters and Misty's in-memory store keep the test local. The test checks wrong scope, wrong code, successful exchange, an authorized MCP request and denial after retiring the person.

```sh
uv run --no-project --python 3.14 --with-requirements gateway/requirements.txt \
  --with fastapi --with sqlalchemy --with argon2-cffi python gateway/check_misty.py
```

For a live database check from the authenticated test client, use the container test command above with `--network lighthouse_mcp_read -e MCP_QUERY_CHECK=1` in place of `--network none` while the local agent profile is running. It verifies the vendor's SQL result, completeness and warnings.
