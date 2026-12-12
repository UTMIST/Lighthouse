#!/usr/bin/env python3
"""Add or revoke a producer bearer credential and reload only pilot intake."""

import argparse
import fcntl
import hashlib
import json
import os
import re
import secrets

from bootstrap import SECRETS, compose, load, save


def symbol(value):
    if not re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", value):
        raise argparse.ArgumentTypeError("use a 1–32 character lowercase service/environment name")
    return value


def change(action, producer, environment):
    registry = json.loads(load("producers.json"))
    identity = {"producer": producer, "environment": environment}
    matches = [key for key, scope in registry.items() if scope == identity]
    # Include both lengths so identities containing '-' cannot share a filename.
    filename = f"producer-{len(producer)}-{producer}-{environment}.token"
    if (producer, environment) == ("misty", "pilot"):
        filename = "misty-pilot-token"
    token_file = SECRETS / filename
    if action == "add" and matches:
        if not token_file.is_file() or hashlib.sha256(load(filename).encode()).hexdigest() not in matches:
            raise SystemExit("Identity is already issued. Use rotate for a replacement.")
    else:
        for key in matches:
            del registry[key]
        if action != "revoke":
            token = secrets.token_urlsafe(32)
            registry[hashlib.sha256(token.encode()).hexdigest()] = identity
            save(filename, token)
        save("producers.json", json.dumps(registry), mounted=True)
    # A bind-mounted file keeps its old inode when the host replaces it.
    # Re-running the command also recovers a failed service refresh.
    compose("up", "-d", "--no-deps", "--force-recreate", "intake")
    if action == "revoke":
        print(f"Revoked {producer}/{environment}.")
    else:
        print(f"Credential for {producer}/{environment} is in {token_file}.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("add", "rotate", "revoke"))
    parser.add_argument("producer", type=symbol)
    parser.add_argument("environment", type=symbol)
    args = parser.parse_args()
    if not (SECRETS / "producers.json").is_file():
        parser.error("bootstrap the pilot first")
    os.umask(0o077)
    with (SECRETS / ".bootstrap.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        change(args.action, args.producer, args.environment)
