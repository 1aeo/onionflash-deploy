"""Targeted regression tests for deployment security, atomicity, and cache-key hardening."""
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.response import addinfourl

import install
import publish
from tests.fakes import DeployTestCase


class AdversarialDeployTests(DeployTestCase):
    """Regression coverage for hardened env loading, locking, redirects, routes, installer, and archive state."""

    def _serve(self, handle):
        """Start a loopback HTTP server handling GET and HEAD requests via handle."""
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                handle(self)

            do_HEAD = do_GET

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        env = patch.dict(os.environ, {"no_proxy": "127.0.0.1", "NO_PROXY": "127.0.0.1"})
        env.start()
        self.addCleanup(env.stop)
        return f"http://127.0.0.1:{server.server_port}"

    def test_load_env_rejects_symlinks_and_supports_export_spaces(self):
        """Reject symlinks cleanly via O_NOFOLLOW and parse `export KEY=val` assignments."""
        real_env = self.directory / "real.env"
        real_env.write_text('export CUSTOM_TEST_VAR="hello world"\n', encoding="utf-8")
        real_env.chmod(0o600)
        sym_env = self.directory / "sym.env"
        sym_env.symlink_to(real_env)

        with self.assertRaisesRegex(ValueError, "mode 600"):
            publish.load_env(sym_env)

        os.environ.pop("CUSTOM_TEST_VAR", None)
        try:
            publish.load_env(real_env)
            self.assertEqual(os.environ.get("CUSTOM_TEST_VAR"), "hello world")
        finally:
            os.environ.pop("CUSTOM_TEST_VAR", None)

    def test_lock_rejects_leaf_symlink_but_allows_symlinked_parent(self):
        """Refuse leaf symlink locks while permitting a symlinked parent state directory."""
        real_dir = self.directory / "real_state"
        real_dir.mkdir(mode=0o700)
        sym_dir = self.directory / "sym_state"
        sym_dir.symlink_to(real_dir)
        with publish.lock(sym_dir / "run.lock"):
            pass

        target = real_dir / "target.txt"
        target.write_text("x", encoding="utf-8")
        sym_lock = real_dir / "leaf.lock"
        sym_lock.symlink_to(target)
        with self.assertRaisesRegex(ValueError, "symlink"):
            with publish.lock(sym_lock):
                pass

        dir_lock = real_dir / "dir.lock"
        dir_lock.mkdir()
        with self.assertRaisesRegex(ValueError, "regular"):
            with publish.lock(dir_lock):
                pass

    def test_request_blocks_head_redirects_and_https_downgrades(self):
        """Block HEAD redirects and HTTPS->HTTP downgrades while retrying HTTP 408/429 in verify."""
        def _reply_ok(h):
            h.send_response(200)
            h.send_header("Content-Length", "2")
            h.end_headers()
            if h.command != "HEAD":
                h.wfile.write(b"ok")

        def _reply_redir(h):
            h.send_response(302)
            h.send_header("Location", head_target + "/")
            h.send_header("Content-Length", "0")
            h.end_headers()

        head_target = self._serve(_reply_ok)
        head_redirect = self._serve(_reply_redir)
        self.assertEqual(self.publisher.request(head_redirect + "/", method="GET"), b"ok")
        with self.assertRaises(HTTPError) as err:
            self.publisher.request(head_redirect + "/", method="HEAD")
        self.assertEqual(err.exception.code, 302)

        seen_urls = []
        with patch("urllib.request.HTTPHandler.http_open") as http_open, patch("urllib.request.HTTPSHandler.https_open") as https_open:
            def fake_https(req):
                seen_urls.append(req.full_url)
                headers = http.client.HTTPMessage()
                headers["Location"] = "http://downgraded.example.invalid/item"
                resp = addinfourl(io.BytesIO(b""), headers, req.full_url, code=302)
                resp.msg = "Found"
                return resp

            https_open.side_effect = fake_https
            with self.assertRaisesRegex(ValueError, "downgrade"):
                self.publisher.request("https://origin.example.invalid/item")
            http_open.assert_not_called()
            self.assertEqual(seen_urls, ["https://origin.example.invalid/item"])

        p, body = self.publisher, b"live content"
        manifest = dict.fromkeys(publish.VERIFY_PATHS, publish.hashlib.sha256(body).hexdigest())
        transient = [HTTPError("u", 408, "timeout", {}, None), HTTPError("u", 429, "rate limit", {}, None)]
        with patch.object(p, "request", side_effect=transient + [body] * 3), patch("publish.time.sleep") as sleep:
            p.verify("https://example.com/onionflash", manifest)
        self.assertEqual(sleep.call_count, 2)

    def test_routes_rejects_malformed_id_and_schedule_rejects_unicode_sep(self):
        """Reject path-traversal route IDs and Unicode line separators in cron commands."""
        p = self.publisher
        publish.atomic_json(p.state / "publication.json", {"manifest": {"index.html": "a" * 64}})
        calls = []

        def _fake_api(path, method="GET", data=None, zone=False):
            calls.append((path, method))
            if method == "GET" and len(calls) == 1:
                return []
            if method == "POST":
                return {"id": "../bad/id"}
            if method == "GET":
                return [{"pattern": p.route_pattern, "script": p.cf["worker_name"], "id": "reconciled-id"}]
            return None

        with patch.object(p, "api", side_effect=_fake_api), \
                patch.object(p, "origin_url", return_value="https://test.workers.dev/onionflash"), \
                patch.object(p, "verify"), \
                self.assertRaisesRegex(ValueError, "Invalid route ID"):
            p.routes()
        delete_paths = [path for path, method in calls if method == "DELETE"]
        self.assertEqual(len(delete_paths), 1)
        self.assertTrue(delete_paths[0].endswith("/workers/routes/reconciled-id"))

        # When route lookup returns no valid matching ID or fails, report unconfirmed cleanup cleanly.
        for bad_seq in (
            [[], {"id": "../bad/id"}, []],
            [[], {"id": "../bad/id"}, RuntimeError("lookup offline")],
        ):
            with patch.object(p, "api", side_effect=bad_seq), \
                    patch.object(p, "origin_url", return_value="https://test.workers.dev/onionflash"), \
                    patch.object(p, "verify"), \
                    self.assertRaisesRegex(RuntimeError, "invalid route ID"):
                p.routes()

        p.cfg["app_python"] = str(self.directory / "py\u2028bin/python")
        with patch("publish.subprocess.run", return_value=subprocess.CompletedProcess(["crontab", "-l"], 0, stdout="", stderr="")), \
                self.assertRaisesRegex(ValueError, "newlines or backslashes"):
            p.schedule()

    def test_archive_destination_hash_tracks_public_origin_and_installer_cleanup(self):
        """Include archive public_origin in destination hash and clean partial installer files."""
        self.enable_archive()
        self.seed_public()
        self.archive.cfg["public_origin"] = "https://origin-a.example/public/"
        self.archive._initialize()
        with publish.open_db(self.publisher.app["storage"]["database"], shared=True) as db:
            dest_a = publish.get_meta(db, "archive_destination")

        self.archive.cfg["public_origin"] = "https://origin-b.example/public/"
        self.archive._initialize()
        with publish.open_db(self.publisher.app["storage"]["database"], shared=True) as db:
            dest_b = publish.get_meta(db, "archive_destination")
        self.assertNotEqual(dest_a, dest_b)

        with tempfile.TemporaryDirectory() as td:
            dest = Path(td) / "secret.env"
            with patch("install.os.fchmod", side_effect=OSError("chmod failed")):
                with self.assertRaises(OSError):
                    install._install_template(b"SECRET=1\n", dest)
            self.assertFalse(dest.exists())


if __name__ == "__main__":
    unittest.main()
