"""Offline regression tests for fixture authorization and signed operator replay."""
import base64
import hashlib
import hmac
import importlib.util
import re
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("ledgercore_local",Path(__file__).with_name("local.py"))
local = importlib.util.module_from_spec(spec)
spec.loader.exec_module(local)


class LocalAuditTest(unittest.TestCase):
    def test_fixture_seed_uses_operations_and_legal_scoped_keys(self):
        with patch.object(local, "token", return_value="local-operations-token") as mint:
            with patch.object(local, "api", return_value={"accountId": "fixture"}) as request:
                subject = "person@example.test"
                self.assertEqual(["fixture", "fixture"], local.seed(2, subject, "portfolio"))
        mint.assert_called_once_with("local-fixture-operator", "OPS")
        keys = []
        for call in request.call_args_list:
            path, bearer, body, key = call.args
            self.assertEqual("/accounts", path)
            self.assertEqual("local-operations-token", bearer)
            self.assertEqual(subject, body["owner"])
            self.assertTrue(re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", key))
            keys.append(key)
        self.assertEqual(2, len(set(keys)))

    def test_replay_signs_the_original_topic_key_and_payload(self):
        key = str(uuid.uuid4())
        topic = "lc.approved.v1"
        envelope = '{"synthetic":true}'
        secret = "test-only-event-signing-secret"
        with patch.object(local, "settings", return_value={"LC_EVENT_SECRET": secret}):
            with patch.object(local, "docker") as command:
                local.publish(topic, key, envelope)
        signature = hmac.new(secret.encode(),f"{topic}\n{key}\n{envelope}".encode(),hashlib.sha256).digest()
        expected = base64.urlsafe_b64encode(signature).rstrip(b"=").decode()
        self.assertEqual(f"lc-signature:{expected}\t{key}|{envelope}\n",command.call_args.kwargs["input"])
        self.assertIn("parse.headers=true",command.call_args.args)


if __name__ == "__main__":
    unittest.main()
