"""Exercise the real pinned Misty public email-login router using an in-memory mailbox."""
import argparse
import io
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

GATEWAY = Path(__file__).resolve().parent
COMMIT = "2e22ebb4b99242d735ab5cea819aea8a4ab927d3"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--misty", type=Path, default=GATEWAY.parents[1] / "Misty")
    args = parser.parse_args()
    archive = subprocess.check_output(["git", "-C", args.misty, "archive", COMMIT, "services/gateway", "packages/auth"])
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
            tar.extractall(root, filter="data")
        paths = [GATEWAY, root / "services/gateway", root / "packages/auth"]
        env = {"PATH": os.environ["PATH"], "HOME": temp, "PYTHONDONTWRITEBYTECODE": "1",
               "PYTHONPATH": os.pathsep.join(map(str, paths)), "MISTY_ROUTER_CHECK": "1", "EMAIL_LOGIN_ENABLED": "true", "GATEWAY_ENV": "local"}
        subprocess.run([sys.executable, "-m", "unittest", "-v", "test_gateway.GatewayTests.test_sign_in_with_misty_gateway"],
                       env=env, cwd=root, check=True)


if __name__ == "__main__":
    main()
