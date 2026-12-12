"""Run Misty's pinned producer and catalog code against an unavailable telemetry receiver."""
import argparse
import contextlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from urllib.request import Request, urlopen

COMMIT = "cc50cda06fb22393adedc9303d72dddf3cc86edc"
HERE = Path(__file__).resolve().parent
MEETING = "00000000-abcd-4def-b000-000000000001"


def run_copy(tree):
    from platform_auth import telemetry
    from tests.test_api_meeting_records import AUTH, flow, payload

    recovered = False
    failures = 0
    restored = []

    with contextlib.contextmanager(flow.__wrapped__)() as (catalog, _, writer):
        class Receiver(BaseHTTPRequestHandler):
            def reply(self, code, body):
                data = json.dumps(body).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_POST(self):
                nonlocal recovered, failures
                length = int(self.headers.get("Content-Length", 0))
                body = json.loads(self.rfile.read(length)) if length else {}
                if self.path == "/v1/logs":
                    if not recovered:
                        failures += 1
                        return self.reply(503, {})
                    restored.append(body)
                    return self.reply(200, {})
                if self.path == "/finalize":
                    # Stop the synthetic audio stream and hand its synthetic minutes to the real catalog.
                    assert body["record"]["guild_id"] == "1" and body["record"]["voice_channel_id"] == "3"
                    accepted = catalog.put(f"/meeting-records/{MEETING}", headers=AUTH, json=payload().model_dump(mode="json"))
                    assert accepted.status_code == 202
                    assert len(writer.created) == 1
                    return self.reply(200, {"record": {"status": "saved"}, "audio_drain": "confirmed"})
                if self.path == "/restore":
                    row = catalog.get(f"/meeting-records/{MEETING}", headers=AUTH).json()
                    assert row["persistence_status"] == "saved" and row["doc_id"]
                    assert row["delivery_status"] == "posted" and row["discord_message_id"] == "synthetic-receipt"
                    assert telemetry.flush(5) and telemetry._emitter.dropped > 0 and failures > 0
                    recovered = True
                    return self.reply(200, {})
                self.reply(404, {})

            def catalog_request(self):
                if self.path not in {f"/meeting-records/{MEETING}", f"/meeting-records/{MEETING}/delivery"}:
                    return self.reply(404, {})
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                response = catalog.request(self.command, self.path, headers=AUTH, json=json.loads(body) if body else None)
                self.reply(response.status_code, response.json())

            do_GET = do_PATCH = catalog_request

            def log_message(self, *args):
                pass

        with ThreadingHTTPServer(("127.0.0.1", 0), Receiver) as host:
            origin = f"http://127.0.0.1:{host.server_port}"
            def write(event):
                req = Request(origin + "/v1/logs", data=json.dumps(event).encode(), headers={"Content-Type": "application/json"})
                with urlopen(req, timeout=2):
                    pass

            telemetry._emitter = telemetry.Emitter(write=write)
            worker = Thread(target=host.serve_forever, daemon=True)
            worker.start()
            try:
                subprocess.run(["node", str(HERE / "misty_outage.mjs"), str(tree / "discord-bot/src"), origin, MEETING],
                               check=True, timeout=25)
            finally:
                host.shutdown()
            assert recovered and any(row.get("dropped_before", 0) > 0 for row in restored)
            print(json.dumps({"synthetic_documents_saved": len(writer.created), "synthetic_links_acknowledged": 1,
                              "rejected_telemetry_writes": failures, "restored_reported_drops": True}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--misty", type=Path, default=HERE.parents[1] / "Misty")
    parser.add_argument("--python", type=Path, help="Python environment containing Misty's documentation-system test dependencies")
    parser.add_argument("--copy", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.copy:
        return run_copy(args.copy)
    interpreter = args.python or args.misty / ".venv/bin/python"
    if not interpreter.exists():
        parser.error("supply --python pointing to a Python with Misty's documentation-system test dependencies")
    if not shutil.which("node"):
        parser.error("Node is required for the real Misty bot modules")
    paths = ["discord-bot/src", "discord-bot/package.json", "services/documentation-system", "packages/auth"]
    archive = subprocess.check_output(["git", "-C", args.misty, "archive", COMMIT, *paths])
    with tempfile.TemporaryDirectory() as temp:
        tree = Path(temp)
        with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
            tar.extractall(tree, filter="data")
        catalog = tree / "services/documentation-system"
        env = {"PATH": os.environ["PATH"], "PYTHONDONTWRITEBYTECODE": "1", "HOME": temp,
               "PYTHONPATH": os.pathsep.join(map(str, [catalog, catalog / "tests", tree / "packages/auth"])),
               "TELEMETRY_ENABLED": "true", "TELEMETRY_ENV": "local", "TELEMETRY_TRAFFIC": "synthetic"}
        subprocess.run([interpreter.absolute(), __file__, "--copy", tree], check=True, env=env, cwd=catalog)


if __name__ == "__main__":
    main()
