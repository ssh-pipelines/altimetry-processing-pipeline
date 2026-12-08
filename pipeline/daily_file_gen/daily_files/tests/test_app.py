"""Tests for the daily_files Lambda handler (app.py).

Covers param validation, source-configuration checking, dispatch, and the
error envelope. daily_file_job.start_job is mocked; the processing itself is
exercised in test_daily_file_job.py.
"""
import json
import unittest
from unittest.mock import patch

import requests
from app import handler

from utilities.errors import PipelineError, UpstreamUnavailable


class TestDailyFilesHandler(unittest.TestCase):

    @patch("app.daily_file_job")
    def test_handler_starts_job_and_returns_success(self, mock_job):
        event = {
            "bucket": "my-bucket",
            "date": "2025-02-10",
            "source": "S6",
            "granules": ["g1", "g2"],
        }
        result = handler(event, None)

        self.assertEqual(result, {"status": "success", "data": event})
        mock_job.start_job.assert_called_once_with("2025-02-10", "S6", "my-bucket", ["g1", "g2"])

    def test_missing_source_raises_runtimeerror(self):
        event = {"bucket": "my-bucket", "date": "2025-02-10", "granules": []}
        with self.assertRaises(RuntimeError):
            handler(event, None)

    def test_missing_granules_raises_runtimeerror(self):
        event = {"bucket": "my-bucket", "date": "2025-02-10", "source": "S6"}
        with self.assertRaises(RuntimeError):
            handler(event, None)

    def test_unconfigured_source_raises_runtimeerror(self):
        event = {
            "bucket": "my-bucket",
            "date": "2025-02-10",
            "source": "NONEXISTENT",
            "granules": [],
        }
        with self.assertRaises(RuntimeError) as ctx:
            handler(event, None)
        self.assertIn("not configured", str(ctx.exception))

    @patch("app.daily_file_job")
    def test_job_failure_wrapped_in_pipeline_error(self, mock_job):
        mock_job.start_job.side_effect = RuntimeError("boom")
        event = {
            "bucket": "my-bucket",
            "date": "2025-02-10",
            "source": "S6",
            "granules": [],
        }

        with self.assertRaises(PipelineError) as ctx:
            handler(event, None)

        payload = json.loads(str(ctx.exception))
        self.assertEqual(payload["errorType"], "RuntimeError")
        self.assertEqual(payload["errorMessage"], "boom")
        self.assertEqual(payload["input"], event)
        self.assertNotIsInstance(ctx.exception, UpstreamUnavailable)

    @patch("app.daily_file_job")
    def test_connection_failure_raises_upstream_unavailable(self, mock_job):
        """The daily_file Map retries UpstreamUnavailable by name, in a new
        invocation that can land on a container that can reach the host."""
        event = {
            "bucket": "my-bucket",
            "date": "2006-07-23",
            "source": "ENVI",
            "granules": [],
        }
        for exc in (
            requests.exceptions.ConnectTimeout("connect timed out"),
            requests.exceptions.ConnectionError("connection refused"),
            requests.exceptions.ReadTimeout("read timed out"),
        ):
            with self.subTest(exc=type(exc).__name__):
                mock_job.start_job.side_effect = exc
                with self.assertRaises(UpstreamUnavailable) as ctx:
                    handler(event, None)

                self.assertIsInstance(ctx.exception, PipelineError)
                payload = json.loads(str(ctx.exception))
                self.assertEqual(payload["errorType"], type(exc).__name__)
                self.assertEqual(payload["input"], event)

    @patch("app.daily_file_job")
    def test_http_status_error_is_not_upstream_unavailable(self, mock_job):
        """A 4xx/5xx that survived the adapter's retries is an answer from the
        host, not an unreachable host; retrying the item would not change it."""
        mock_job.start_job.side_effect = requests.exceptions.HTTPError("404 Client Error")
        event = {
            "bucket": "my-bucket",
            "date": "2006-07-23",
            "source": "ENVI",
            "granules": [],
        }
        with self.assertRaises(PipelineError) as ctx:
            handler(event, None)
        self.assertNotIsInstance(ctx.exception, UpstreamUnavailable)


if __name__ == "__main__":
    unittest.main()
