"""Public contract boundaries that use the production Python SDK decoder."""
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk/python"))
from connect_sdk import ConnectError
from connect_sdk.protocol import decode_response


class ArtifactReferences(unittest.TestCase):
    def test_foreign_url_cannot_replace_a_protected_download_reference(self):
        token = "original." + "a" * 64
        path = "/v1/conversations/room/artifacts/review/links/" + token

        def decode(candidate):
            link = dict(conversation_id="room", artifact_id="review", message_id="draft",
                        purpose="download", expires_at=2_000_000_000, path=candidate)
            raw = json.dumps({"profile": "connect-control/1",
                              "result": {"Ok": {"kind": "artifact_link", "data": link}}})
            return decode_response(raw.encode(), "artifact_link")["data"]

        self.assertEqual(decode(path)["path"], path)
        for candidate in ("https://foreign.invalid" + path, "//foreign.invalid" + path,
                          path.replace("/review/", "/another/"), path + "?redirect=1"):
            with self.subTest(path=candidate):
                with self.assertRaises(ConnectError) as rejected:
                    decode(candidate)
                self.assertEqual(rejected.exception.code, "protocol")


if __name__ == "__main__":
    unittest.main()
