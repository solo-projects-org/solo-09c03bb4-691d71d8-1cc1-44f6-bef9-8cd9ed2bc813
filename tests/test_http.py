"""End-to-end HTTP tests against a real ThreadingHTTPServer on an
ephemeral port.  Covers the documented JSON API, byte-at-a-time POST
chunks and raw chunked transfer encoding."""

import json
import socket
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from radio_play.server import RadioServer, RadioPlayHandler
from radio_play.session import SessionManager


def start_server(config=None):
    tmp = tempfile.mkdtemp(prefix="rp-http-")
    manager = SessionManager(spool_dir=tmp, default_config=config)
    server = RadioServer(("127.0.0.1", 0), RadioPlayHandler, manager)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address
    return server, thread, manager, f"http://{host}:{port}"


def http_json(base, method, path, payload=None, expect_status=200):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = resp.read()
            status = resp.status
    except urllib.error.HTTPError as exc:
        body = exc.read()
        status = exc.code
    parsed = json.loads(body.decode("utf-8")) if body else {}
    assert status == expect_status, f"{method} {path}: expected {expect_status}, got {status}: {body[:300]}"
    return status, parsed


def http_raw(base, method, path, body: bytes, content_type="application/octet-stream",
             extra_headers=None):
    req = urllib.request.Request(
        base + path, data=body, method=method,
        headers={"Content-Type": content_type, **(extra_headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def raw_chunked_post(base, path, payload: bytes, chunk_size=7):
    """Open a raw socket and send a Transfer-Encoding: chunked request."""
    host = base.split("://")[1].split(":")[0]
    port = int(base.split(":")[2])
    sock = socket.create_connection((host, port), timeout=10)
    try:
        headers = (
            f"POST {path} HTTP/1.1\r\nHost: {host}:{port}\r\n"
            f"Transfer-Encoding: chunked\r\nContent-Type: application/xml\r\n\r\n"
        ).encode()
        sock.sendall(headers)
        for i in range(0, len(payload), chunk_size):
            chunk = payload[i:i + chunk_size]
            sock.sendall(f"{len(chunk):X}\r\n".encode() + chunk + b"\r\n")
        sock.sendall(b"0\r\n\r\n")
        # Read the framed HTTP/1.1 response (keep-alive: do not wait for EOF).
        f = sock.makefile("rb")
        status_line = f.readline().decode().strip()
        headers = {}
        while True:
            line = f.readline()
            if line in (b"\r\n", b"\n", b""):
                break
            key, _, value = line.partition(b":")
            headers[key.strip().lower()] = value.strip()
        length = int(headers.get(b"content-length", b"0"))
        body = f.read(length)
        return status_line, body
    finally:
        sock.close()


SCRIPT = (
    '<play>'
    '<line role="甲">甲的第一句</line>'
    '<line role="乙">乙的第一句</line>'
    '<line role="甲">甲的第二句</line>'
    '</play>'
)


class HttpApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server, cls.thread, cls.manager, cls.base = start_server()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.manager.close_all()

    def test_01_health_and_catalog(self):
        status, body = http_json(self.base, "GET", "/healthz")
        self.assertEqual(body["ok"], True)
        status, catalog = http_json(self.base, "GET", "/")
        self.assertIn("endpoints", catalog)
        self.assertEqual(catalog["session"]["session_id"], "default")
        # Opening payload lists each role's candidate voices.
        state = catalog["session"]
        self.assertEqual([v["id"] for v in state["voices"]], ["v1", "v2", "v3", "v4"])
        self.assertEqual(state["role_voices"]["甲"], ["v1", "v2", "v3", "v4"])

    def test_02_bytewise_feed_then_finish(self):
        # Reset first so tests are independent.
        http_json(self.base, "POST", "/api/reset", {})
        data = SCRIPT.encode("utf-8")
        # One HTTP request per byte -> maximal fragmentation.
        for b in data:
            status, body = http_raw(self.base, "POST", "/api/feed", bytes([b]))
            self.assertEqual(status, 200, body[:200])
        status, body = http_json(self.base, "POST", "/api/finish")
        self.assertEqual(body["closed_lines"], 3)
        state = http_json(self.base, "GET", "/api/state")[1]
        self.assertEqual(state["stats"]["closed_lines"], 3)
        self.assertEqual(state["status"], "finished")

    def test_03_claim_flow_over_http(self):
        # State left finished from test_02; reset and re-feed whole block.
        http_json(self.base, "POST", "/api/reset", {})
        status, body = http_raw(self.base, "POST", "/api/feed", SCRIPT.encode("utf-8"))
        self.assertEqual(status, 200)
        http_json(self.base, "POST", "/api/finish")

        # Nothing settled yet.
        _, res = http_json(self.base, "GET", "/api/claim")
        self.assertIsNone(res["line"])
        self.assertEqual(res["reason"], "NO_SETTLED_ROLE_LINE")

        # Unknown voice rejected.
        status, err = http_json(self.base, "POST", "/api/assign",
                                 {"role": "甲", "voice": "v9"}, expect_status=404)
        self.assertEqual(err["error"]["code"], "UNKNOWN_VOICE")

        # Feasibility rejection keeps state.
        http_json(self.base, "POST", "/api/assign", {"role": "甲", "voice": "v1"})
        # 乙 pinned to same voice -> no solution.
        status, err = http_json(self.base, "POST", "/api/assign",
                                {"role": "乙", "voice": "v1"}, expect_status=409)
        self.assertEqual(err["error"]["code"], "NO_FEASIBLE_ASSIGNMENT")
        state = http_json(self.base, "GET", "/api/state")[1]
        yi = next(r for r in state["roles"] if r["role"] == "乙")
        self.assertIsNone(yi["pin"])

        # 甲 settled -> earliest claimable is seq 1.
        _, res = http_json(self.base, "GET", "/api/claim")
        line = res["line"]
        self.assertEqual(line["seq"], 1)
        self.assertEqual(line["role"], "甲")
        self.assertEqual(line["voice"], "v1")
        self.assertEqual(line["text"], "甲的第一句")

        # Next 甲 line seq 3 (seq 2 乙 still unsettled).
        _, res = http_json(self.base, "POST", "/api/claim", {})
        self.assertEqual(res["line"]["seq"], 3)
        self.assertEqual(res["line"]["text"], "甲的第二句")

        # 甲 is locked: changing/revoking refused.
        status, err = http_json(self.base, "POST", "/api/assign",
                                {"role": "甲", "voice": "v2"}, expect_status=409)
        self.assertEqual(err["error"]["code"], "ROLE_LOCKED")
        status, err = http_json(self.base, "POST", "/api/revoke",
                                {"role": "甲"}, expect_status=409)
        self.assertEqual(err["error"]["code"], "ROLE_LOCKED")

        # Settle 乙 and collect seq 2.
        http_json(self.base, "POST", "/api/assign", {"role": "乙", "voice": "v2"})
        _, res = http_json(self.base, "GET", "/api/claim")
        self.assertEqual(res["line"]["seq"], 2)
        self.assertEqual(res["line"]["voice"], "v2")
        _, res = http_json(self.base, "GET", "/api/claim")
        self.assertIsNone(res["line"])

        # Lines listing + single line fetch.
        _, listing = http_json(self.base, "GET", "/api/lines?status=delivered&limit=10")
        self.assertEqual([l["seq"] for l in listing["lines"]], [1, 2, 3])
        _, one = http_json(self.base, "GET", "/api/lines/2")
        self.assertEqual(one["line"]["text"], "乙的第一句")
        status, err = http_json(self.base, "GET", "/api/lines/999", expect_status=404)
        self.assertEqual(err["error"]["code"], "LINE_NOT_FOUND")

    def test_04_chunked_script_upload_and_truncation_error(self):
        http_json(self.base, "POST", "/api/reset", {})
        script = (
            '<play><line role="丙">chunked 上传的台词</line></play>'
        ).encode("utf-8")
        status_line, body = raw_chunked_post(self.base, "/api/script", script, chunk_size=5)
        self.assertIn("200", status_line)
        payload = json.loads(body.decode("utf-8"))
        self.assertEqual(payload["status"], "finished")
        self.assertEqual(payload["closed_lines"], 1)
        _, res = http_json(self.base, "GET", "/api/claim")
        self.assertIsNone(res["line"])  # 丙 ambiguous in default roster

    def test_05_truncated_finish_returns_error_but_lines_claimable(self):
        http_json(self.base, "POST", "/api/reset", {})
        bad = '<play><line role="甲">完整句</line><line role="乙">半截'.encode("utf-8")
        status, body = http_raw(self.base, "POST", "/api/feed", bad)
        self.assertEqual(status, 200)
        status, err = http_json(self.base, "POST", "/api/finish", {}, expect_status=400)
        self.assertEqual(err["error"]["code"], "XML_TRUNCATED")
        state = http_json(self.base, "GET", "/api/state")[1]
        self.assertEqual(state["status"], "error")
        self.assertEqual(state["stats"]["closed_lines"], 1)
        # Closed line still claimable after pin.
        http_json(self.base, "POST", "/api/assign", {"role": "甲", "voice": "v1"})
        _, res = http_json(self.base, "GET", "/api/claim")
        self.assertEqual(res["line"]["text"], "完整句")
        # Feeding more is refused.
        status, err = http_raw(self.base, "POST", "/api/feed", b"<x/>")
        self.assertEqual(status, 409)

    def test_06_session_isolation_and_rest_aliases(self):
        _, created = http_json(self.base, "POST", "/api/sessions", {
            "voices": ["w1", "w2"],
            "roles": [{"role": "A", "voices": ["w1", "w2"]},
                      {"role": "B", "voices": ["w1", "w2"]}],
        }, expect_status=201)
        sid = created["session"]["session_id"]
        self.assertTrue(sid)
        # Session-scoped feed.
        status, body = http_raw(
            self.base, "POST", f"/api/sessions/{sid}/feed",
            '<play><line role="A">Alpha</line><line role="B">Beta</line></play>'.encode())
        self.assertEqual(status, 200, body[:200])
        http_json(self.base, "POST", f"/api/sessions/{sid}/finish", {})
        # Session-scoped REST alias: PUT /api/sessions/<sid>/roles/A/voice
        status, body = http_json(
            self.base, "PUT", f"/api/sessions/{sid}/roles/A/voice",
            {"voice": "w1"}, expect_status=200)
        self.assertTrue(body["ok"])
        # DELETE alias revokes; re-designate via action endpoint.
        status, body = http_json(
            self.base, "DELETE", f"/api/sessions/{sid}/roles/A/voice",
            expect_status=200)
        self.assertTrue(body["changed"])
        http_json(self.base, "POST", f"/api/sessions/{sid}/assign",
                  {"role": "A", "voice": "w1"})
        _, res = http_json(self.base, "GET", f"/api/sessions/{sid}/claim")
        self.assertEqual(res["line"]["role"], "A")
        self.assertEqual(res["line"]["voice"], "w1")
        # Unknown session -> 404.
        http_json(self.base, "GET", "/api/sessions/nope/state", expect_status=404)

    def test_07_long_poll_claim_returns_when_line_arrives(self):
        http_json(self.base, "POST", "/api/reset", {})
        # Start a long-poll claim in a thread BEFORE the line is settled;
        # the poll should return quickly once assign+... hmm: claim only
        # returns settled lines. We pin first (no lines), then feed a line
        # of the pinned role while the poll is waiting.
        http_json(self.base, "POST", "/api/assign", {"role": "甲", "voice": "v1"})
        outcome = {}

        def poll():
            _, res = http_json(self.base, "GET", "/api/claim?wait=5")
            outcome["line"] = res["line"]

        t = threading.Thread(target=poll)
        t.start()
        time.sleep(0.4)
        http_raw(self.base, "POST", "/api/feed",
                 '<play><line role="甲">长轮询等到的台词</line></play>'.encode())
        http_json(self.base, "POST", "/api/finish", {})
        t.join(timeout=10)
        self.assertFalse(t.is_alive())
        self.assertIsNotNone(outcome["line"])
        self.assertEqual(outcome["line"]["text"], "长轮询等到的台词")


if __name__ == "__main__":
    unittest.main(verbosity=2)
