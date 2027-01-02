from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import bootstrap


class ServiceCredentials(unittest.TestCase):
    def test_upgrade_provisions_only_missing_named_credential_and_rejects_reuse(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bootstrap, "SECRETS", Path(tmp)), \
                patch.object(bootstrap, "request") as request, patch.object(bootstrap, "credential_check") as check:
            bootstrap.save("collector-token", "writer")
            bootstrap.save("mcp-token", "reader")
            request.return_value = {"token": "rollup"}
            for _ in range(2):
                bootstrap.provision_service_tokens("operator")
            request.assert_called_once_with("/api/v3/configure/token/named_admin", "operator",
                                            {"token_name": "lighthouse-rollup-token"})
            self.assertEqual([c.args[0] for c in check.call_args_list],
                             ["collector-token", "mcp-token", "rollup-token"] * 2)
            self.assertEqual(bootstrap.load("rollup-token"), "rollup")
            for unsafe in ("", "operator", "writer", "reader"):
                bootstrap.save("rollup-token", unsafe)
                with self.assertRaisesRegex(RuntimeError, "separate named"):
                    bootstrap.provision_service_tokens("operator")
