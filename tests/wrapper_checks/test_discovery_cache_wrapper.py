import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import Mock, patch

WRAPPER_PATH = Path(__file__).resolve().parents[1] / "discovery_cache_wrapper.py"
SPEC = importlib.util.spec_from_file_location("discovery_cache_wrapper", WRAPPER_PATH)
WRAPPER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(WRAPPER)


class TestDiscoveryCacheWrapper(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.config_path = self.root / "config.json"
        self.config = {
            "client_secret": "fixture-secret",
            "data_center": "fixture",
            "start_date": "2026-01-01T00:00:00Z",
        }
        self.config_path.write_text(json.dumps(self.config), encoding="utf-8")
        self.cache_dir = self.root / "cache"
        self.environment = patch.dict(os.environ, {
            "TAP_QUALTRICS_REAL_TAP_PATH": sys.executable,
            "TAP_QUALTRICS_DISCOVERY_CACHE_DIR": str(self.cache_dir),
        })
        self.environment.start()
        self.addCleanup(self.environment.stop)
        self.catalog = b'{"streams": [{"stream": "users", "schema": {"type": "object"}}]}\n'

    def invoke(self, arguments=None, payload=None, returncode=0):
        output = io.BytesIO()
        errors = io.StringIO()
        stdout = Mock(buffer=output)

        def execute(command, **kwargs):
            if "stdout" in kwargs:
                kwargs["stdout"].write(self.catalog if payload is None else payload)
            return subprocess.CompletedProcess(command, returncode)

        with (
            patch.object(WRAPPER.subprocess, "run", side_effect=execute) as run,
            patch.object(WRAPPER.sys, "stdout", stdout),
            redirect_stderr(errors),
        ):
            code = WRAPPER.main(
                ["--config", str(self.config_path), "--discover"] if arguments is None else arguments
            )
        return code, output.getvalue(), errors.getvalue(), run

    def test_identical_config_reuses_discovery_even_with_new_file_path(self):
        code, output, _, first = self.invoke()
        self.assertEqual((code, output), (0, self.catalog))
        first.assert_called_once()
        other_path = self.root / "another-config.json"
        other_path.write_text(json.dumps(self.config, indent=4), encoding="utf-8")

        code, output, logs, second = self.invoke(["--discover", "--config", str(other_path)])
        self.assertEqual((code, output), (0, self.catalog))
        second.assert_not_called()
        self.assertIn("DISCOVERY_CACHE hit", logs)
        self.assertNotIn("fixture-secret", logs)
        self.assertEqual(len(list(self.cache_dir.iterdir())), 1)

    def test_changed_credentials_or_start_date_do_not_reuse_catalog(self):
        self.invoke()
        for field, value in [
            ("client_secret", "fixture-invalid-secret"),
            ("start_date", "not-a-rfc3339-date"),
        ]:
            with self.subTest(field=field):
                config = dict(self.config)
                config[field] = value
                self.config_path.write_text(json.dumps(config), encoding="utf-8")
                _, _, logs, run = self.invoke()
                run.assert_called_once()
                self.assertIn("DISCOVERY_CACHE miss", logs)

    def test_failed_discovery_is_forwarded_and_never_cached(self):
        for _ in range(2):
            code, output, _, run = self.invoke(payload=b"partial output", returncode=7)
            self.assertEqual((code, output), (7, b"partial output"))
            run.assert_called_once()
            self.assertEqual(list(self.cache_dir.iterdir()), [])
            self.assertNotIn("stderr", run.call_args.kwargs)

    def test_successful_but_invalid_catalog_fails_and_is_not_cached(self):
        for payload in [b"invalid JSON", b'{"not_streams": []}']:
            with self.subTest(payload=payload):
                code, _, errors, _ = self.invoke(payload=payload)
                self.assertEqual(code, 1)
                self.assertIn("CRITICAL", errors)
                self.assertEqual(list(self.cache_dir.iterdir()), [])

    def test_sync_check_and_unknown_options_always_reach_real_tap(self):
        self.invoke()
        for arguments in [
            ["--config", str(self.config_path)],
            ["--config", str(self.config_path), "--catalog", "catalog.json", "--state", "state.json"],
            ["--config", str(self.config_path), "--discover", "--unknown-option"],
        ]:
            with self.subTest(arguments=arguments):
                code, _, _, run = self.invoke(arguments, returncode=4)
                self.assertEqual(code, 4)
                run.assert_called_once_with([str(Path(sys.executable).resolve()), *arguments], check=False)

    def test_self_reference_is_rejected(self):
        with patch.dict(os.environ, {"TAP_QUALTRICS_REAL_TAP_PATH": str(WRAPPER_PATH)}):
            code, _, errors, run = self.invoke()
        self.assertEqual(code, 1)
        self.assertIn("wrapper itself", errors)
        run.assert_not_called()

    def test_corrupt_cached_catalog_fails_explicitly(self):
        self.invoke()
        next(self.cache_dir.glob("*.json")).write_bytes(b"corrupt")
        code, _, errors, run = self.invoke()
        self.assertEqual(code, 1)
        self.assertIn("CRITICAL", errors)
        run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
