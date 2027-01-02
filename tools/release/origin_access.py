#!/usr/bin/env python3
"""Trusts the release host's SSH keys as the tailnet lists them and proves SSH as root, before anything is published.

usage: RELEASE_HOST=<name in the tailnet> tools/release/origin_access.py     run by .github/actions/join-tailnet

Writes ~/.ssh/known_hosts, so that plain ssh and scp check the host key. Tailscale SSH signs in by the node, without a key.
"""
import json
import os
import subprocess
import sys
import time
from pathlib import Path


def host_keys(status, host):
    """The SSH host keys of the peer named host (short name, full name or address); None when there is no such peer."""
    host = host.lower()
    for peer in (status.get("Peer") or {}).values():
        name = peer.get("DNSName", "").rstrip(".").lower()
        if host in (name, name.split(".")[0], *(peer.get("TailscaleIPs") or [])):
            keys = [key.strip() for key in peer.get("sshHostKeys") or []]
            return [key for key in keys if key and "\n" not in key and "\r" not in key]
    return None


def main(env, tries=15, pause=2):
    host = env["RELEASE_HOST"]
    for attempt in range(tries):  # the list of peers can arrive a moment after the sign-in
        if attempt:
            time.sleep(pause)
        status = subprocess.run(["tailscale", "status", "--json"], capture_output=True, text=True, timeout=30, check=True).stdout
        if keys := host_keys(json.loads(status), host):
            break
    else:
        if keys is None:
            return (f"{host} is not visible in the tailnet. Check the variable PAPERBOAT_RELEASE_HOST, that the server is connected "
                    "to Tailscale, and the network rule from tag:ci to tag:server on tcp:22.")
        return f"{host} announces no SSH host key: run `tailscale set --ssh` on the server."
    folder = Path(env["HOME"]) / ".ssh"
    folder.mkdir(mode=0o700, exist_ok=True)
    (folder / "known_hosts").write_text("".join(f"{host.lower()} {key}\n" for key in keys))
    for attempt in range(3):
        if attempt:
            time.sleep(pause)
        done = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=15", f"root@{host}", "true"],
                              stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=60)
        if done.returncode == 0:
            print(f"SSH as root to {host} works over the tailnet.")
            return None
    return (f"SSH as root to {host} failed: {done.stderr.strip()}\nCheck that the server has tag:server and that the access policy "
            "has the ssh rule (action accept) from tag:ci to tag:server as root.")


if __name__ == "__main__":
    sys.exit(main(os.environ))
