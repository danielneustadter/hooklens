"""End-to-end tests: boot a real server on an ephemeral port, hit it with urllib."""
import json
import threading
import unittest
import urllib.error
import urllib.request
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import hooklens


class HooklensTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.store = hooklens.CaptureStore(keep=5)
        cls.server = hooklens.HooklensServer(("127.0.0.1", 0), cls.store, quiet=True)
        cls.base = f"http://127.0.0.1:{cls.server.server_address[1]}"
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        self.store.clear()

    def _get(self, path):
        with urllib.request.urlopen(self.base + path) as res:
            return res.status, res.read()

    def _api_requests(self):
        return json.loads(self._get("/_hooklens/api/requests")[1])

    def test_dashboard_served_at_root(self):
        status, body = self._get("/")
        self.assertEqual(status, 200)
        self.assertIn(b"hooklens", body)

    def test_health(self):
        status, body = self._get("/_hooklens/api/health")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["version"], hooklens.__version__)

    def test_json_post_is_captured(self):
        payload = json.dumps({"event": "invoice.paid", "amount": 4200}).encode()
        req = urllib.request.Request(
            self.base + "/pay/webhook?source=stripe&retry=1",
            data=payload,
            headers={"Content-Type": "application/json", "X-Signature": "abc123"},
            method="POST",
        )
        with urllib.request.urlopen(req) as res:
            reply = json.loads(res.read())
            self.assertTrue(reply["ok"])
            self.assertEqual(res.headers["X-Hooklens-Id"], str(reply["id"]))

        (rec,) = self._api_requests()
        self.assertEqual(rec["method"], "POST")
        self.assertEqual(rec["path"], "/pay/webhook")
        self.assertIn(["source", "stripe"], rec["query"])
        self.assertIn(["retry", "1"], rec["query"])
        self.assertEqual(json.loads(rec["body_text"])["amount"], 4200)
        self.assertFalse(rec["body_is_binary"])
        headers = dict(rec["headers"])
        self.assertEqual(headers["X-Signature"], "abc123")

    def test_all_methods_captured(self):
        for method in ("GET", "PUT", "PATCH", "DELETE"):
            req = urllib.request.Request(self.base + f"/m/{method.lower()}", method=method)
            urllib.request.urlopen(req).close()
        methods = [r["method"] for r in self._api_requests()]
        self.assertEqual(methods, ["GET", "PUT", "PATCH", "DELETE"])

    def test_binary_body_flagged(self):
        req = urllib.request.Request(
            self.base + "/upload", data=b"\x89PNG\r\n\x1a\n\x00\xff", method="POST"
        )
        urllib.request.urlopen(req).close()
        (rec,) = self._api_requests()
        self.assertTrue(rec["body_is_binary"])
        self.assertEqual(rec["body_bytes"], 10)

    def test_ring_buffer_trims_to_keep(self):
        for i in range(8):
            urllib.request.urlopen(self.base + f"/n/{i}").close()
        records = self._api_requests()
        self.assertEqual(len(records), 5)  # keep=5
        self.assertEqual(records[-1]["path"], "/n/7")

    def test_ids_keep_increasing_across_clear(self):
        urllib.request.urlopen(self.base + "/a").close()
        first = self._api_requests()[0]["id"]
        req = urllib.request.Request(self.base + "/_hooklens/api/clear", data=b"", method="POST")
        urllib.request.urlopen(req).close()
        self.assertEqual(self._api_requests(), [])
        urllib.request.urlopen(self.base + "/b").close()
        self.assertGreater(self._api_requests()[0]["id"], first)

    def test_unknown_api_endpoint_is_404_not_captured(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self._get("/_hooklens/api/nope")
        self.assertEqual(ctx.exception.code, 404)
        ctx.exception.close()
        self.assertEqual(self._api_requests(), [])


if __name__ == "__main__":
    unittest.main()
