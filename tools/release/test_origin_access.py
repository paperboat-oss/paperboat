"""The release host is trusted only by the keys the tailnet lists, and each way to fail says what to fix."""
import contextlib
import io
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import origin_access as o

KEY = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAABAgMEBQYHCAkKCwwNDg8QERITFBUWFxgZGhscHR4f"
PEER = {"DNSName": "server.tail1.example.test.", "TailscaleIPs": ["100.64.0.1"], "sshHostKeys": [KEY + "\n"]}


class OriginAccess(unittest.TestCase):
    def run_main(self, peer, ssh_status=0, host="Server"):
        with tempfile.TemporaryDirectory() as home:
            root = Path(home)
            (root / "status.json").write_text(json.dumps({"Peer": peer and {"a": peer}}))
            (root / "tailscale").write_text(f"#!/bin/sh\ncat {root}/status.json\n")
            (root / "ssh").write_text(f"#!/bin/sh\necho \"$@\" >> {root}/calls\necho refused-by-policy >&2\nexit {ssh_status}\n")
            for name in ("tailscale", "ssh"):
                (root / name).chmod(0o755)
            with mock.patch.dict(os.environ, PATH=f"{home}:{os.environ['PATH']}"), contextlib.redirect_stdout(io.StringIO()):
                error = o.main({"RELEASE_HOST": host, "HOME": home}, tries=2, pause=0)
            known = root / ".ssh/known_hosts"
            found = known.exists() and subprocess.run(["ssh-keygen", "-F", host, "-f", known], capture_output=True, text=True).stdout
            calls = (root / "calls").read_text().splitlines() if (root / "calls").exists() else []
            return error, found, calls

    def test_trusts_the_listed_key_and_signs_in_as_root(self):
        for host in ("Server", "server.tail1.example.test", "100.64.0.1"):
            error, found, calls = self.run_main(PEER, host=host)
            self.assertIsNone(error)
            self.assertIn(KEY, found)
            self.assertEqual(len(calls), 1)
            self.assertIn("StrictHostKeyChecking=yes", calls[0])
            self.assertTrue(calls[0].endswith(f"root@{host} true"))

    def test_each_failure_names_its_cause(self):
        for peer, text in ((None, "not visible"), (PEER | {"DNSName": "other.tail1.example.test."}, "not visible"),
                           (PEER | {"sshHostKeys": None}, "tailscale set --ssh"), (PEER | {"sshHostKeys": ["a\nb"]}, "tailscale set --ssh")):
            error, found, calls = self.run_main(peer)
            self.assertIn(text, error)
            self.assertEqual((found, calls), (False, []))
        error, _, calls = self.run_main(PEER, ssh_status=255)
        self.assertIn("refused-by-policy", error)
        self.assertIn("ssh rule", error)
        self.assertEqual(len(calls), 3)


if __name__ == "__main__":
    unittest.main()
