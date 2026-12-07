"""Unit tests of src/ingest.py: no network, no S3 (the API and time.sleep are mocked).

Run from the repository root:
    python -m unittest discover -s src/tests -v
"""

import email.message
import io
import json
import sys
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import ingest  # noqa: E402


def headers(**fields):
    message = email.message.Message()
    for name, value in fields.items():
        message[name.replace("_", "-")] = value
    return message


class Response:
    """Minimal stand-in for the object urllib.request.urlopen returns."""

    def __init__(self, body, link=None):
        self.body = body
        self.headers = headers(Link=link) if link else headers()

    def read(self):
        return self.body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def http_error(code, **fields):
    return urllib.error.HTTPError("https://hub", code, "error", headers(**fields), io.BytesIO())


def page(*ids):
    return json.dumps([{"id": i} for i in ids]).encode()


class NextPage(unittest.TestCase):
    def test_reads_the_next_link(self):
        link = '<https://huggingface.co/api/models?cursor=abc>; rel="next"'
        self.assertEqual(ingest.next_page(headers(Link=link)), "https://huggingface.co/api/models?cursor=abc")

    def test_last_page_has_no_next_link(self):
        self.assertIsNone(ingest.next_page(headers()))


class WaitSeconds(unittest.TestCase):
    def test_retry_after(self):
        self.assertEqual(ingest.wait_seconds(headers(Retry_After="7"), 0), 7)

    def test_hub_ratelimit_reset(self):
        self.assertEqual(ingest.wait_seconds(headers(RateLimit='"api";r=0;t=120'), 0), 120)

    def test_capped(self):
        self.assertEqual(ingest.wait_seconds(headers(Retry_After="3600"), 0), ingest.MAX_WAIT)

    def test_default_back_off(self):
        self.assertEqual([ingest.wait_seconds(None, a) for a in range(3)], [30, 60, 90])


@mock.patch("ingest.time.sleep")
class Get(unittest.TestCase):
    def test_retries_a_network_failure(self, sleep):
        calls = [urllib.error.URLError("connection reset"), Response(b"[]")]
        with mock.patch("ingest.urllib.request.urlopen", side_effect=calls), mock.patch("sys.stderr"):
            body, _ = ingest.get("https://hub")
        self.assertEqual(body, b"[]")
        sleep.assert_called_once_with(30)

    def test_waits_as_long_as_the_rate_limit_says(self, sleep):
        calls = [http_error(429, RateLimit='"api";r=0;t=45'), Response(b"[]")]
        with mock.patch("ingest.urllib.request.urlopen", side_effect=calls), mock.patch("sys.stderr"):
            ingest.get("https://hub")
        sleep.assert_called_once_with(45)

    def test_does_not_retry_a_client_error(self, sleep):
        with mock.patch("ingest.urllib.request.urlopen", side_effect=[http_error(404)]):
            with self.assertRaises(urllib.error.HTTPError):
                ingest.get("https://hub")
        sleep.assert_not_called()

    def test_gives_up_after_the_last_attempt(self, sleep):
        failures = [TimeoutError("timed out")] * ingest.ATTEMPTS
        with mock.patch("ingest.urllib.request.urlopen", side_effect=failures), mock.patch("sys.stderr"):
            with self.assertRaises(TimeoutError):
                ingest.get("https://hub")
        self.assertEqual(sleep.call_count, ingest.ATTEMPTS - 1)


class Fetch(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp()) / "ingest_date=2026-12-07"

    def fetch(self, responses, pages):
        with mock.patch("ingest.urllib.request.urlopen", side_effect=responses), mock.patch("sys.stdout"):
            ingest.fetch(self.folder, pages)
        return json.loads((self.folder / "manifest.json").read_text(encoding="utf-8"))

    def test_follows_pages_and_writes_a_manifest(self):
        responses = [Response(page("a", "b"), link='<https://hub/2>; rel="next"'), Response(page("c"))]
        manifest = self.fetch(responses, pages=5)
        self.assertEqual([f["name"] for f in manifest["files"]], ["page_0001.json", "page_0002.json"])
        self.assertEqual((manifest["models"], manifest["distinct_ids"]), (3, 3))
        self.assertEqual(manifest["bytes"], sum(len(r.body) for r in responses))
        self.assertEqual((self.folder / "page_0002.json").read_bytes(), page("c"))

    def test_stops_at_the_requested_number_of_pages(self):
        responses = [Response(page("a"), link='<https://hub/2>; rel="next"')]
        self.assertEqual(self.fetch(responses, pages=1)["models"], 1)

    def test_counts_a_model_seen_on_two_pages_once(self):
        responses = [Response(page("a", "b"), link='<https://hub/2>; rel="next"'), Response(page("b"))]
        manifest = self.fetch(responses, pages=5)
        self.assertEqual((manifest["models"], manifest["distinct_ids"]), (3, 2))

    def test_refuses_to_overwrite_a_snapshot(self):
        self.folder.mkdir(parents=True)
        (self.folder / "manifest.json").write_text("{}", encoding="utf-8")
        with self.assertRaises(SystemExit):
            ingest.fetch(self.folder, 1)


class Upload(unittest.TestCase):
    def test_refuses_a_snapshot_outside_1_to_5_mb(self):
        folder = Path(tempfile.mkdtemp())
        for size in (ingest.MIN_BYTES - 1, ingest.MAX_BYTES + 1):
            (folder / "manifest.json").write_text(json.dumps({"bytes": size, "files": []}), encoding="utf-8")
            with self.assertRaises(SystemExit) as stop:
                ingest.upload(folder, "2026-12-07")
            self.assertIn("outside 1-5 MB", str(stop.exception))


if __name__ == "__main__":
    unittest.main()
