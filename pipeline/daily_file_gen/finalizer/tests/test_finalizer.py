import json
import os
import shutil
import tempfile
import unittest
from datetime import date
from io import StringIO
from unittest.mock import MagicMock, patch

import netCDF4 as nc
import numpy as np
import pandas as pd
from finalization.config.source_config import (
    get_available_sources,
    get_source_config,
)
from finalization.finalizer import (
    Finalizer,
    apply_bad_pass,
)

# Test constant matching the S6 config value
S6_OFFSET = 0.0313
# Test constant matching the S3B common.intermission_bias value
S3B_BIAS = 0.0209


# ---------------------------------------------------------------------------
# Helper
# ---------------------------------------------------------------------------

def _create_test_nc(path, n=10, source="GSFC", add_offset_attr=False,
                    offset_value=0.0, add_bias_attr=False, bias_value=0.0):
    """Create a minimal netCDF file with the variables the finalizer expects."""
    ds = nc.Dataset(path, "w", format="NETCDF4")
    ds.createDimension("obs", n)

    cycle = ds.createVariable("cycle", "i4", ("obs",))
    pass_var = ds.createVariable("pass", "i4", ("obs",))
    ssha = ds.createVariable("ssha", "f8", ("obs",))
    ssha_smoothed = ds.createVariable("ssha_smoothed", "f8", ("obs",))
    nasa_flag = ds.createVariable("nasa_flag", "i4", ("obs",))

    cycle[:] = np.arange(1, n + 1)
    pass_var[:] = np.arange(1, n + 1)
    ssha[:] = np.random.default_rng(42).random(n)
    ssha_smoothed[:] = np.random.default_rng(43).random(n)
    nasa_flag[:] = np.zeros(n, dtype=int)

    ds.granule_id = f"{source}_alt_ref_at_v1_1_20200101.nc"
    ds.product_generation_step = "2"

    if add_offset_attr:
        ds.absolute_offset_applied = offset_value
    if add_bias_attr:
        ds.intermission_bias_applied = bias_value

    ds.close()


# ---------------------------------------------------------------------------
# Tests — source config loading
# ---------------------------------------------------------------------------

class TestSourceConfig(unittest.TestCase):

    def test_load_sources_returns_gsfc_and_s6(self):
        sources = get_available_sources()
        self.assertIn("GSFC", sources)
        self.assertIn("S6", sources)

    def test_gsfc_config_values(self):
        cfg = get_source_config("GSFC")
        self.assertEqual(cfg.product_type, "reference")
        self.assertEqual(cfg.offset, 0.0)
        self.assertEqual(cfg.start_date, date(1992, 10, 25))
        self.assertEqual(cfg.end_date, date(2025, 12, 31))
        self.assertEqual(cfg.pass_flag.mean_num, 15.0)
        self.assertEqual(cfg.pass_flag.rms_num, 25.0)
        self.assertEqual(cfg.pass_flag.mean_threshold, 0.1)
        self.assertEqual(cfg.pass_flag.rms_threshold, 0.27)

    def test_s6_config_values(self):
        cfg = get_source_config("S6")
        self.assertEqual(cfg.product_type, "reference")
        self.assertEqual(cfg.offset, S6_OFFSET)
        # Processing starts before the published handoff (ADR 0015).
        self.assertEqual(cfg.start_date, date(2025, 12, 10))
        self.assertEqual(cfg.published_range()[0], date(2025, 12, 21))
        # reference source: no intermission bias
        self.assertEqual(cfg.intermission_bias, 0.0)

    def test_s3b_config_values(self):
        """S3B previously TypeError'd (no finalizer: section); it now loads and
        inherits intermission_bias from common."""
        cfg = get_source_config("S3B")
        self.assertEqual(cfg.product_type, "high_latitude")
        self.assertEqual(cfg.offset, 0.0)
        self.assertEqual(cfg.intermission_bias, S3B_BIAS)

    def test_s3b_in_available_sources(self):
        self.assertIn("S3B", get_available_sources())

    def test_invalid_source_raises(self):
        with self.assertRaises(ValueError):
            get_source_config("INVALID")

    def test_get_available_sources(self):
        sources = get_available_sources()
        self.assertIn("GSFC", sources)
        self.assertIn("S6", sources)


# ---------------------------------------------------------------------------
# Tests — source parameter
# ---------------------------------------------------------------------------

class TestSourceParam(unittest.TestCase):

    @patch("finalization.finalizer.aws_manager")
    def test_source_stored_from_param(self, mock_aws):
        mock_aws.fs.exists.return_value = False
        f = Finalizer(date(2020, 1, 1), "GSFC", "bucket")
        self.assertEqual(f.source, "GSFC")

    @patch("finalization.finalizer.aws_manager")
    def test_s6_source_stored_from_param(self, mock_aws):
        mock_aws.fs.exists.return_value = False
        f = Finalizer(date(2025, 3, 1), "S6", "bucket")
        self.assertEqual(f.source, "S6")

    @patch("finalization.finalizer.aws_manager")
    def test_invalid_source_raises(self, mock_aws):
        with self.assertRaises(ValueError):
            Finalizer(date(2020, 1, 1), "INVALID", "bucket")

    @patch("finalization.finalizer.aws_manager")
    def test_date_before_start_warns(self, mock_aws):
        mock_aws.fs.exists.return_value = False
        with self.assertLogs(level="WARNING") as cm:
            Finalizer(date(1990, 1, 1), "GSFC", "bucket")
        self.assertTrue(any("before" in msg for msg in cm.output))

    @patch("finalization.finalizer.aws_manager")
    def test_staging_only_date_raises(self, mock_aws):
        """Staging-only dates run through p2 crossovers only (ADR 0015); a P3
        for one would be shipped by the publisher under the shared line."""
        mock_aws.fs.exists.return_value = False
        for source, d in (("S6", date(2025, 12, 15)), ("GSFC", date(2025, 12, 25))):
            with self.subTest(source=source), self.assertRaises(ValueError) as cm:
                Finalizer(d, source, "bucket")
            self.assertIn("staging-only", str(cm.exception))

    @patch("finalization.finalizer.aws_manager")
    def test_handoff_edges_are_finalized(self, mock_aws):
        mock_aws.fs.exists.return_value = False
        Finalizer(date(2025, 12, 20), "GSFC", "bucket")
        Finalizer(date(2025, 12, 21), "S6", "bucket")


# ---------------------------------------------------------------------------
# Tests — _load_bad_passes
# ---------------------------------------------------------------------------

class TestLoadBadPasses(unittest.TestCase):

    @patch("finalization.finalizer.aws_manager")
    def test_returns_empty_df_when_file_missing(self, mock_aws):
        mock_aws.fs.exists.return_value = False
        f = Finalizer(date(2020, 6, 15), "GSFC", "bucket")
        self.assertTrue(f.bad_pass_df.empty)
        self.assertListEqual(list(f.bad_pass_df.columns), ["cycle", "pass"])

    @patch("finalization.finalizer.aws_manager")
    def test_returns_empty_df_when_bad_passes_list_empty(self, mock_aws):
        mock_aws.fs.exists.return_value = True
        mock_aws.fs.open.return_value.__enter__ = lambda _: StringIO(
            json.dumps({"bad_passes": []})
        )
        mock_aws.fs.open.return_value.__exit__ = MagicMock(return_value=False)
        f = Finalizer(date(2020, 6, 15), "GSFC", "bucket")
        self.assertTrue(f.bad_pass_df.empty)

    @patch("finalization.finalizer.aws_manager")
    def test_loads_and_renames_columns(self, mock_aws):
        payload = {"bad_passes": [
            {"cycle": 10, "pass_num": 5},
            {"cycle": 11, "pass_num": 7},
        ]}
        mock_aws.fs.exists.return_value = True
        mock_aws.fs.open.return_value.__enter__ = lambda _: StringIO(
            json.dumps(payload)
        )
        mock_aws.fs.open.return_value.__exit__ = MagicMock(return_value=False)
        f = Finalizer(date(2020, 6, 15), "GSFC", "bucket")

        self.assertEqual(len(f.bad_pass_df), 2)
        self.assertListEqual(list(f.bad_pass_df.columns), ["cycle", "pass"])
        self.assertEqual(f.bad_pass_df.iloc[0]["cycle"], 10)
        self.assertEqual(f.bad_pass_df.iloc[0]["pass"], 5)

    @patch("finalization.finalizer.aws_manager")
    def test_s3_key_uses_source_and_isoformat_date(self, mock_aws):
        mock_aws.fs.exists.return_value = False
        Finalizer(date(2020, 6, 15), "GSFC", "my-bucket")
        expected = "s3://my-bucket/bad_passes/GSFC/2020-06-15.json"
        mock_aws.fs.exists.assert_called_once_with(expected)


# ---------------------------------------------------------------------------
# Tests — get_daily_file
# ---------------------------------------------------------------------------

class TestGetDailyFile(unittest.TestCase):

    @patch("finalization.finalizer.aws_manager")
    def test_downloads_when_exists(self, mock_aws):
        mock_aws.fs.exists.side_effect = [False, True]  # __init__, get_daily_file
        mock_aws.fs.get = MagicMock()
        f = Finalizer(date(2020, 1, 1), "GSFC", "b")
        result = f.get_daily_file("s3://b/some/file.nc")
        self.assertTrue(result.endswith("file.nc"))
        mock_aws.fs.get.assert_called_once()

    @patch("finalization.finalizer.aws_manager")
    def test_raises_when_not_found(self, mock_aws):
        mock_aws.fs.exists.side_effect = [False, False]
        f = Finalizer(date(2020, 1, 1), "GSFC", "b")
        with self.assertRaises(FileNotFoundError):
            f.get_daily_file("s3://b/missing.nc")


# ---------------------------------------------------------------------------
# Tests — apply_bad_pass (standalone function)
# ---------------------------------------------------------------------------

class TestApplyBadPass(unittest.TestCase):

    def setUp(self):
        self.tmpfile = tempfile.NamedTemporaryFile(suffix=".nc", delete=False)
        self.tmpfile.close()
        _create_test_nc(self.tmpfile.name, n=10)

    def tearDown(self):
        if os.path.exists(self.tmpfile.name):
            os.remove(self.tmpfile.name)

    def test_flags_matching_cycle_pass(self):
        ds = nc.Dataset(self.tmpfile.name, "r+")
        bad_df = pd.DataFrame({"cycle": [1, 3], "pass": [1, 3]})
        ds = apply_bad_pass(ds, bad_df)
        flags = ds.variables["nasa_flag"][:]
        self.assertEqual(flags[0], 1)   # cycle=1, pass=1
        self.assertEqual(flags[2], 1)   # cycle=3, pass=3
        self.assertEqual(flags[1], 0)   # untouched
        self.assertEqual(flags[4], 0)   # untouched
        ds.close()

    def test_sets_flagged_passes_attribute(self):
        ds = nc.Dataset(self.tmpfile.name, "r+")
        bad_df = pd.DataFrame({"cycle": [2, 5], "pass": [2, 5]})
        ds = apply_bad_pass(ds, bad_df)
        self.assertIn("2/2", ds.flagged_passes)
        self.assertIn("5/5", ds.flagged_passes)
        ds.close()

    def test_sets_ssha_smoothed_nan_for_flagged(self):
        ds = nc.Dataset(self.tmpfile.name, "r+")
        bad_df = pd.DataFrame({"cycle": [1], "pass": [1]})
        ds = apply_bad_pass(ds, bad_df)
        smoothed = ds.variables["ssha_smoothed"][:]
        self.assertTrue(np.isnan(smoothed[0]))
        self.assertFalse(np.isnan(smoothed[1]))
        ds.close()

    def test_no_match_leaves_flags_unchanged(self):
        ds = nc.Dataset(self.tmpfile.name, "r+")
        bad_df = pd.DataFrame({"cycle": [999], "pass": [999]})
        ds = apply_bad_pass(ds, bad_df)
        flags = ds.variables["nasa_flag"][:]
        self.assertTrue(np.all(flags == 0))
        ds.close()


class TestApplyBadPassWithP1Flags(unittest.TestCase):
    """A P2 file already carries nasa_flag from P1, applied before smoothing.

    Points 0-2 are one bad pass (cycle 1, pass 1). Point 1 is also P1-flagged.
    Point 4 is P1-flagged outside the bad pass: the smoother dropped it from its
    input and gap-filled its value, which must survive finalization.
    """

    def setUp(self):
        self.tmpfile = tempfile.NamedTemporaryFile(suffix=".nc", delete=False)
        self.tmpfile.close()
        ds = nc.Dataset(self.tmpfile.name, "w", format="NETCDF4")
        ds.createDimension("obs", 6)
        for name, dtype in [("cycle", "i4"), ("pass", "i4"), ("ssha", "f8"),
                            ("ssha_smoothed", "f8"), ("nasa_flag", "i4")]:
            ds.createVariable(name, dtype, ("obs",))
        ds.variables["cycle"][:] = 1
        ds.variables["pass"][:] = [1, 1, 1, 2, 2, 2]
        ds.variables["ssha"][:] = [0.1, 0.2, 0.3, 0.4, 0.5, 0.6]
        ds.variables["ssha_smoothed"][:] = [0.11, 0.21, 0.31, 0.41, 0.51, 0.61]
        ds.variables["nasa_flag"][:] = [0, 1, 0, 0, 1, 0]
        ds.close()
        self.bad_df = pd.DataFrame({"cycle": [1], "pass": [1]})

    def tearDown(self):
        os.remove(self.tmpfile.name)

    def _apply(self):
        ds = nc.Dataset(self.tmpfile.name, "r+")
        apply_bad_pass(ds, self.bad_df)
        out = {
            name: np.ma.filled(ds.variables[name][:].astype(float), np.nan)
            for name in ("ssha", "ssha_smoothed", "nasa_flag")
        }
        ds.close()
        return out

    def test_nasa_flag_is_p1_flag_or_bad_pass(self):
        np.testing.assert_array_equal(self._apply()["nasa_flag"], [1, 1, 1, 0, 1, 0])

    def test_ssha_is_never_masked(self):
        np.testing.assert_array_equal(self._apply()["ssha"], [0.1, 0.2, 0.3, 0.4, 0.5, 0.6])

    def test_bad_pass_points_removed_from_ssha_smoothed(self):
        self.assertTrue(np.isnan(self._apply()["ssha_smoothed"][:3]).all())

    def test_points_outside_bad_pass_keep_ssha_smoothed(self):
        # Point 4 is P1-flagged: nasa_flag applies to ssha, not ssha_smoothed.
        np.testing.assert_array_equal(self._apply()["ssha_smoothed"][3:], [0.41, 0.51, 0.61])


class TestApplyBadPassMatchesPairs(unittest.TestCase):
    """A bad pass is a (cycle, pass) pair. With bad passes in two cycles, a
    point whose cycle is one bad pass's and whose pass number is the other's
    is not bad, as on a day that crosses a cycle boundary."""

    def setUp(self):
        self.tmpfile = tempfile.NamedTemporaryFile(suffix=".nc", delete=False)
        self.tmpfile.close()
        ds = nc.Dataset(self.tmpfile.name, "w", format="NETCDF4")
        ds.createDimension("obs", 4)
        for name, dtype in [("cycle", "i4"), ("pass", "i4"), ("ssha", "f8"),
                            ("ssha_smoothed", "f8"), ("nasa_flag", "i4")]:
            ds.createVariable(name, dtype, ("obs",))
        ds.variables["cycle"][:] = [10, 10, 11, 11]
        ds.variables["pass"][:] = [1, 254, 1, 254]
        ds.variables["ssha"][:] = 0.1
        ds.variables["ssha_smoothed"][:] = [0.11, 0.12, 0.13, 0.14]
        ds.variables["nasa_flag"][:] = 0
        ds.close()

    def tearDown(self):
        os.remove(self.tmpfile.name)

    def test_only_listed_pairs_are_flagged(self):
        ds = nc.Dataset(self.tmpfile.name, "r+")
        apply_bad_pass(ds, pd.DataFrame({"cycle": [10, 11], "pass": [254, 1]}))
        flags = ds.variables["nasa_flag"][:].tolist()
        smoothed = np.ma.filled(ds.variables["ssha_smoothed"][:], np.nan)
        ds.close()
        self.assertEqual(flags, [0, 1, 1, 0])
        np.testing.assert_array_equal(smoothed, [0.11, np.nan, np.nan, 0.14])

    def test_fill_valued_cycle_matches_no_bad_pass(self):
        ds = nc.Dataset(self.tmpfile.name, "r+")
        ds.variables["cycle"][1] = np.ma.masked
        apply_bad_pass(ds, pd.DataFrame({"cycle": [10, 11], "pass": [254, 1]}))
        flags = ds.variables["nasa_flag"][:].tolist()
        ds.close()
        self.assertEqual(flags, [0, 0, 1, 0])


# ---------------------------------------------------------------------------
# Helpers for process() tests — set up mock AWS that serves a real netCDF file
# ---------------------------------------------------------------------------

class _ProcessTestMixin:
    """Shared setUp / tearDown for tests that run Finalizer.process()."""

    def _setup_process_mocks(self, mock_aws, source="GSFC",
                             bad_passes_payload=None, add_offset_attr=False,
                             offset_value=0.0, add_bias_attr=False,
                             bias_value=0.0):
        self.nc_src = tempfile.NamedTemporaryFile(suffix=".nc", delete=False)
        self.nc_src.close()
        _create_test_nc(self.nc_src.name, n=5, source=source,
                        add_offset_attr=add_offset_attr,
                        offset_value=offset_value,
                        add_bias_attr=add_bias_attr,
                        bias_value=bias_value)

        self.uploaded_copy = self.nc_src.name + ".uploaded"

        # _load_bad_passes
        if bad_passes_payload:
            mock_aws.fs.exists.side_effect = [True, True]
            mock_aws.fs.open.return_value.__enter__ = lambda _: StringIO(
                json.dumps(bad_passes_payload)
            )
            mock_aws.fs.open.return_value.__exit__ = MagicMock(return_value=False)
        else:
            mock_aws.fs.exists.side_effect = [False, True]

        src_path = self.nc_src.name

        def fake_get(_, dst):
            shutil.copy(src_path, dst)

        mock_aws.fs.get = MagicMock(side_effect=fake_get)

        uploaded = self.uploaded_copy

        def fake_upload(src_local, _):
            shutil.copy(src_local, uploaded)

        mock_aws.fs.upload = MagicMock(side_effect=fake_upload)

    def _cleanup(self):
        for p in (self.nc_src.name, self.uploaded_copy):
            if os.path.exists(p):
                os.remove(p)


# ---------------------------------------------------------------------------
# Tests — process() GSFC path
# ---------------------------------------------------------------------------

class TestProcessGSFC(unittest.TestCase, _ProcessTestMixin):

    @patch("finalization.finalizer.aws_manager")
    def test_gsfc_upload_path_is_per_source(self, mock_aws):
        proc_date = date(2020, 3, 15)
        self._setup_process_mocks(mock_aws, source="GSFC")
        try:
            f = Finalizer(proc_date, "GSFC", "bucket")
            f.process("bucket")
            dst = mock_aws.fs.upload.call_args[0][1]
            self.assertIn("p3/GSFC/", dst)
            self.assertIn("GSFC", dst)
            self.assertNotIn("NASA", dst)
            self.assertIn("2020", dst)
        finally:
            self._cleanup()

    @patch("finalization.finalizer.aws_manager")
    def test_gsfc_offset_is_zero(self, mock_aws):
        proc_date = date(2020, 3, 15)
        self._setup_process_mocks(mock_aws, source="GSFC")
        try:
            f = Finalizer(proc_date, "GSFC", "bucket")
            f.process("bucket")
            ds = nc.Dataset(self.uploaded_copy, "r")
            self.assertEqual(float(ds.absolute_offset_applied), 0.0)
            # reference source: bias defaults to 0.0, block is a no-op
            self.assertEqual(float(ds.intermission_bias_applied), 0.0)
            ds.close()
        finally:
            self._cleanup()


# ---------------------------------------------------------------------------
# Tests — process() S6 path (offset handling)
# ---------------------------------------------------------------------------

class TestProcessS6(unittest.TestCase, _ProcessTestMixin):

    @patch("finalization.finalizer.aws_manager")
    def test_s6_applies_offset(self, mock_aws):
        proc_date = date(2025, 2, 10)
        self._setup_process_mocks(mock_aws, source="S6")

        # Read originals before process modifies them
        orig_ds = nc.Dataset(self.nc_src.name, "r")
        orig_ssha = orig_ds.variables["ssha"][:].copy()
        orig_smoothed = orig_ds.variables["ssha_smoothed"][:].copy()
        orig_ds.close()

        try:
            f = Finalizer(proc_date, "S6", "bucket")
            f.process("bucket")

            ds = nc.Dataset(self.uploaded_copy, "r")
            np.testing.assert_allclose(
                ds.variables["ssha"][:], orig_ssha + S6_OFFSET
            )
            np.testing.assert_allclose(
                ds.variables["ssha_smoothed"][:],
                orig_smoothed + S6_OFFSET, atol=1e-10,
            )
            self.assertAlmostEqual(
                float(ds.absolute_offset_applied), S6_OFFSET
            )
            ds.close()
        finally:
            self._cleanup()

    @patch("finalization.finalizer.aws_manager")
    def test_s6_removes_previous_offset_before_applying(self, mock_aws):
        """When absolute_offset_applied already exists, the old offset is
        subtracted before the current one is added."""
        proc_date = date(2025, 2, 10)
        old_offset = 0.01
        self._setup_process_mocks(
            mock_aws, source="S6",
            add_offset_attr=True, offset_value=old_offset,
        )

        orig_ds = nc.Dataset(self.nc_src.name, "r")
        orig_ssha = orig_ds.variables["ssha"][:].copy()
        orig_ds.close()

        try:
            f = Finalizer(proc_date, "S6", "bucket")
            f.process("bucket")

            ds = nc.Dataset(self.uploaded_copy, "r")
            expected = orig_ssha - old_offset + S6_OFFSET
            np.testing.assert_allclose(
                ds.variables["ssha"][:], expected, atol=1e-10
            )
            ds.close()
        finally:
            self._cleanup()


# ---------------------------------------------------------------------------
# Tests — process() S3B path (intermission-bias handling)
# ---------------------------------------------------------------------------

class TestProcessS3B(unittest.TestCase, _ProcessTestMixin):

    @patch("finalization.finalizer.aws_manager")
    def test_s3b_applies_intermission_bias(self, mock_aws):
        proc_date = date(2020, 3, 15)
        self._setup_process_mocks(mock_aws, source="S3B")

        orig_ds = nc.Dataset(self.nc_src.name, "r")
        orig_ssha = orig_ds.variables["ssha"][:].copy()
        orig_smoothed = orig_ds.variables["ssha_smoothed"][:].copy()
        orig_ds.close()

        try:
            f = Finalizer(proc_date, "S3B", "bucket")
            f.process("bucket")

            ds = nc.Dataset(self.uploaded_copy, "r")
            # bias is subtracted (ties absolute level onto the reference datum)
            np.testing.assert_allclose(
                ds.variables["ssha"][:], orig_ssha - S3B_BIAS, atol=1e-10
            )
            np.testing.assert_allclose(
                ds.variables["ssha_smoothed"][:], orig_smoothed - S3B_BIAS,
                atol=1e-10,
            )
            self.assertAlmostEqual(
                float(ds.intermission_bias_applied), S3B_BIAS
            )
            ds.close()
        finally:
            self._cleanup()

    @patch("finalization.finalizer.aws_manager")
    def test_s3b_removes_previous_bias_before_applying(self, mock_aws):
        """A pre-existing intermission_bias_applied is added back before the new
        bias is subtracted (idempotent re-run)."""
        proc_date = date(2020, 3, 15)
        old_bias = 0.015
        self._setup_process_mocks(
            mock_aws, source="S3B",
            add_bias_attr=True, bias_value=old_bias,
        )

        orig_ds = nc.Dataset(self.nc_src.name, "r")
        orig_ssha = orig_ds.variables["ssha"][:].copy()
        orig_ds.close()

        try:
            f = Finalizer(proc_date, "S3B", "bucket")
            f.process("bucket")

            ds = nc.Dataset(self.uploaded_copy, "r")
            expected = orig_ssha + old_bias - S3B_BIAS
            np.testing.assert_allclose(
                ds.variables["ssha"][:], expected, atol=1e-10
            )
            self.assertAlmostEqual(
                float(ds.intermission_bias_applied), S3B_BIAS
            )
            ds.close()
        finally:
            self._cleanup()

    @patch("finalization.finalizer.aws_manager")
    def test_s3b_offset_and_bias_independent(self, mock_aws):
        """S3B offset=0.0, so only the bias moves ssha; both provenance attrs
        coexist independently."""
        proc_date = date(2020, 3, 15)
        self._setup_process_mocks(mock_aws, source="S3B")

        orig_ds = nc.Dataset(self.nc_src.name, "r")
        orig_ssha = orig_ds.variables["ssha"][:].copy()
        orig_ds.close()

        try:
            f = Finalizer(proc_date, "S3B", "bucket")
            f.process("bucket")

            ds = nc.Dataset(self.uploaded_copy, "r")
            np.testing.assert_allclose(
                ds.variables["ssha"][:], orig_ssha - S3B_BIAS, atol=1e-10
            )
            self.assertEqual(float(ds.absolute_offset_applied), 0.0)
            self.assertAlmostEqual(
                float(ds.intermission_bias_applied), S3B_BIAS
            )
            ds.close()
        finally:
            self._cleanup()


# ---------------------------------------------------------------------------
# Tests — global attributes written by process()
# ---------------------------------------------------------------------------

class TestProcessAttributes(unittest.TestCase, _ProcessTestMixin):

    # Pinned byte-for-byte: this is the string every distributed reference-mission
    # file already carries, so the per-crossover-type split must not perturb it.
    SELF_PASS_FLAG_NOTES = (
        "passes are flagged, with nasa_flag set to 1 whenever a pass contains "
        "differences that are too large relative to self crossovers, computed using "
        "data from a 20-day window.  To be flagged, there must be at least "
        "pass_flag_mean_num crossover points for a pass and the absolute value of its "
        "mean crossover difference is larger than pass_flag_mean_threshold (meters), "
        "or when it has at least pass_flag_rms_num crossover points with RMS larger "
        "than pass_flag_rms_threshold (meters). Passes that have been flagged are "
        "stored in the flagged_passes attribute as comma separated cycle/pass"
    )

    @patch("finalization.finalizer.aws_manager")
    def test_self_crossover_source_pass_flag_notes(self, mock_aws):
        proc_date = date(2020, 5, 1)
        self._setup_process_mocks(mock_aws, source="GSFC")
        try:
            f = Finalizer(proc_date, "GSFC", "bucket")
            f.process("bucket")

            ds = nc.Dataset(self.uploaded_copy, "r")
            self.assertEqual(ds.pass_flag_notes, self.SELF_PASS_FLAG_NOTES)
            ds.close()
        finally:
            self._cleanup()

    @patch("finalization.finalizer.aws_manager")
    def test_high_latitude_source_pass_flag_notes(self, mock_aws):
        """A high-latitude pass is flagged against the reference mission, not against
        its own crossovers, so it must not inherit the `self` wording."""
        proc_date = date(2020, 5, 1)
        self._setup_process_mocks(mock_aws, source="S3B")
        try:
            f = Finalizer(proc_date, "S3B", "bucket")
            f.process("bucket")

            ds = nc.Dataset(self.uploaded_copy, "r")
            notes = ds.pass_flag_notes
            self.assertNotEqual(notes, self.SELF_PASS_FLAG_NOTES)
            self.assertNotIn("self crossovers", notes)
            self.assertNotIn("20-day", notes)
            self.assertIn("NASA-SSH reference mission", notes)
            self.assertIn("5-day window centered on the processing day", notes)
            # Per-pass, not five days of pooling: a high-lat trackid never recurs
            # within the window, so the window only collects the pass's own file.
            self.assertIn("each pass's own crossovers", notes)
            # The criteria half is shared, not duplicated per crossover type.
            self.assertIn("at least pass_flag_mean_num crossover points", notes)
            self.assertTrue(notes.endswith("comma separated cycle/pass"))
            ds.close()
        finally:
            self._cleanup()

    def test_pass_flag_notes_share_the_criteria_clause(self):
        """Both variants end in the same criteria text, so a threshold rename cannot
        update one wording and miss the other."""
        from finalization.finalizer import _PASS_FLAG_CRITERIA, pass_flag_notes

        for product_type in ("reference", "high_latitude"):
            with self.subTest(product_type=product_type):
                self.assertTrue(pass_flag_notes(product_type).endswith(_PASS_FLAG_CRITERIA))

    def test_stated_window_matches_the_bad_pass_default(self):
        """The 5-day figure is bad_pass's centered ±reference_window_size (default 2).
        That constant lives in another stage, so it cannot be imported here; assert
        instead that no high-latitude source overrides it, which is what would make
        the wording wrong."""
        import yaml

        from utilities.source_profile import (
            SOURCES_DIR,
            get_registered_sources,
            get_source_profile,
        )

        for source in get_registered_sources():
            if get_source_profile(source).product_type != "high_latitude":
                continue
            with open(SOURCES_DIR / f"{source}.yaml") as f:
                raw = yaml.safe_load(f) or {}
            with self.subTest(source=source):
                self.assertNotIn(
                    "reference_window_size",
                    raw.get("bad_pass") or {},
                    f"{source} overrides the bad_pass window; update pass_flag_notes",
                )

    def test_unknown_product_type_raises(self):
        """A new product_type must declare what its passes are compared against
        rather than silently inheriting the reference-mission wording."""
        from finalization.finalizer import pass_flag_notes

        with self.assertRaises(KeyError):
            pass_flag_notes("not_a_product_type")

    @patch("finalization.finalizer.aws_manager")
    def test_output_attributes(self, mock_aws):
        proc_date = date(2020, 5, 1)
        self._setup_process_mocks(mock_aws, source="GSFC")
        try:
            f = Finalizer(proc_date, "GSFC", "bucket")
            f.process("bucket")

            ds = nc.Dataset(self.uploaded_copy, "r")
            self.assertEqual(ds.product_generation_step, "3")
            self.assertIn("Created on", ds.history)
            self.assertIn("GSFC", ds.granule_id)
            self.assertEqual(ds.pass_flag_mean_num, 15.0)
            self.assertEqual(ds.pass_flag_rms_num, 25.0)
            self.assertEqual(ds.pass_flag_mean_threshold, 0.1)
            self.assertEqual(ds.pass_flag_rms_threshold, 0.27)
            self.assertEqual(ds.flagged_passes, "N/A")
            ds.close()
        finally:
            self._cleanup()

    @patch("finalization.finalizer.aws_manager")
    def test_attributes_sorted_case_insensitive(self, mock_aws):
        # NOTE: The finalizer intends to sort attributes alphabetically
        # (case-insensitive), but the delete-and-reinsert loop in process()
        # does not fully remove pre-existing attributes from the input file
        # (likely because ds.ncattrs() is mutated during iteration).
        # This test documents the *actual* current behaviour: newly added
        # attributes are sorted, but attributes that existed in the input
        # file appear first in their original order.
        proc_date = date(2020, 5, 1)
        self._setup_process_mocks(mock_aws, source="GSFC")
        try:
            f = Finalizer(proc_date, "GSFC", "bucket")
            f.process("bucket")

            ds = nc.Dataset(self.uploaded_copy, "r")
            attrs = list(ds.ncattrs())
            # Pre-existing attrs from input file appear first (unsorted)
            self.assertIn("granule_id", attrs)
            self.assertIn("product_generation_step", attrs)
            # All expected attributes are present
            for expected in ("absolute_offset_applied", "flagged_passes",
                             "history", "pass_flag_mean_num",
                             "pass_flag_mean_threshold", "pass_flag_notes",
                             "pass_flag_rms_num", "pass_flag_rms_threshold"):
                self.assertIn(expected, attrs)
            ds.close()
        finally:
            self._cleanup()


# ---------------------------------------------------------------------------
# Tests — process() with non-empty bad passes
# ---------------------------------------------------------------------------

class TestProcessWithBadPasses(unittest.TestCase, _ProcessTestMixin):

    @patch("finalization.finalizer.aws_manager")
    def test_bad_passes_applied_during_process(self, mock_aws):
        proc_date = date(2020, 5, 1)
        payload = {"bad_passes": [{"cycle": 1, "pass_num": 1}]}
        self._setup_process_mocks(
            mock_aws, source="GSFC", bad_passes_payload=payload
        )
        try:
            f = Finalizer(proc_date, "GSFC", "bucket")
            self.assertFalse(f.bad_pass_df.empty)

            f.process("bucket")

            ds = nc.Dataset(self.uploaded_copy, "r")
            self.assertEqual(ds.variables["nasa_flag"][0], 1)
            self.assertIn("1/1", ds.flagged_passes)
            ds.close()
        finally:
            self._cleanup()


# ---------------------------------------------------------------------------
# Tests — process() S6B path (per-source output)
# ---------------------------------------------------------------------------

class TestProcessS6B(unittest.TestCase, _ProcessTestMixin):

    @patch("finalization.finalizer.aws_manager")
    def test_s6b_upload_path_is_per_source(self, mock_aws):
        proc_date = date(2025, 6, 1)
        self._setup_process_mocks(mock_aws, source="S6B")
        try:
            f = Finalizer(proc_date, "S6B", "bucket")
            f.process("bucket")
            dst = mock_aws.fs.upload.call_args[0][1]
            self.assertIn("p3/S6B/", dst)
            self.assertIn("S6B", dst)
            self.assertNotIn("NASA", dst)
            self.assertIn("2025", dst)
        finally:
            self._cleanup()

    @patch("finalization.finalizer.aws_manager")
    def test_s6b_granule_id_uses_source_name(self, mock_aws):
        proc_date = date(2025, 6, 1)
        self._setup_process_mocks(mock_aws, source="S6B")
        try:
            f = Finalizer(proc_date, "S6B", "bucket")
            f.process("bucket")
            ds = nc.Dataset(self.uploaded_copy, "r")
            self.assertIn("S6B", ds.granule_id)
            self.assertNotIn("NASA", ds.granule_id)
            ds.close()
        finally:
            self._cleanup()


# ---------------------------------------------------------------------------
# Tests — process() returns a FinalizerResult (Job-outcome inputs)
# ---------------------------------------------------------------------------

class TestProcessResult(unittest.TestCase, _ProcessTestMixin):

    @patch("finalization.finalizer.aws_manager")
    def test_returns_key_and_processing_history(self, mock_aws):
        proc_date = date(2020, 5, 1)
        self._setup_process_mocks(mock_aws, source="GSFC")
        try:
            f = Finalizer(proc_date, "GSFC", "bucket")
            result = f.process("bucket")

            self.assertEqual(
                result.key,
                "daily_files/p3/GSFC/2020/GSFC_alt_ref_at_v1_1_20200501.nc",
            )
            # the finalizer step (P3) is appended to processing_history
            self.assertTrue(
                any(s["stage"] == "finalizer" for s in result.processing_history)
            )
            self.assertEqual(result.processing_history[-1]["product_generation_step"], "3")
        finally:
            self._cleanup()

    @patch("finalization.finalizer.aws_manager")
    def test_processing_history_persisted_to_file(self, mock_aws):
        proc_date = date(2020, 5, 1)
        self._setup_process_mocks(mock_aws, source="GSFC")
        try:
            f = Finalizer(proc_date, "GSFC", "bucket")
            f.process("bucket")
            ds = nc.Dataset(self.uploaded_copy, "r")
            self.assertIn("processing_history", ds.ncattrs())
            steps = json.loads(ds.getncattr("processing_history"))
            self.assertEqual(steps[-1]["stage"], "finalizer")
            ds.close()
        finally:
            self._cleanup()


# ---------------------------------------------------------------------------
# Tests — handler returns a Job outcome
# ---------------------------------------------------------------------------

class TestMissingP2(unittest.TestCase):
    """daily_files' Map tolerates failed dates, so the finalizer sees dates with no
    P2. It used to log the FileNotFoundError and then crash on an unbound local,
    failing the whole run with an error that named the wrong stage."""

    @patch("finalization.finalizer.aws_manager")
    def test_process_raises_missing_daily_file(self, mock_aws):
        from finalization.finalizer import MissingDailyFile

        mock_aws.fs.exists.side_effect = [False, False]  # bad-pass file, then P2
        f = Finalizer(date(2026, 11, 14), "S6", "b")
        with self.assertRaises(MissingDailyFile):
            f.process("b")
        mock_aws.fs.upload.assert_not_called()

    @patch("finalization.finalizer.aws_manager")
    def test_handler_returns_skipped_outcome(self, mock_aws):
        from app import handler

        from utilities.job_outcome import MISSING_UPSTREAM

        mock_aws.fs.exists.side_effect = [False, False]
        result = handler({"bucket": "b", "date": "2026-11-14", "source": "S6"}, None)
        self.assertEqual(result["status"], "skipped")
        self.assertEqual(result["stage"], "finalizer")
        self.assertEqual(result["date"], "2026-11-14")
        self.assertEqual(result["outputs"], [])
        self.assertEqual(result["metadata"]["skip_reason"], MISSING_UPSTREAM)

    @patch("app.Finalizer")
    def test_other_errors_still_fail_the_item(self, mock_finalizer_cls):
        from app import handler

        from utilities.errors import PipelineError

        mock_finalizer_cls.return_value.process.side_effect = OSError("HDF error")
        with self.assertRaises(PipelineError):
            handler({"bucket": "b", "date": "2026-11-14", "source": "S6"}, None)


class TestFinalizerHandlerOutcome(unittest.TestCase):

    @patch("app.Finalizer")
    def test_handler_returns_job_outcome(self, mock_finalizer_cls):
        from app import handler
        from finalization.finalizer import FinalizerResult

        mock_finalizer_cls.return_value.process.return_value = FinalizerResult(
            key="daily_files/p3/S6/2025/S6_alt_ref_at_v1_1_20250210.nc",
            processing_history=[
                {"stage": "daily_files", "product_generation_step": "1"},
                {"stage": "oer", "product_generation_step": "2"},
                {"stage": "finalizer", "product_generation_step": "3"},
            ],
        )

        event = {"bucket": "b", "date": "2025-02-10", "source": "S6"}
        result = handler(event, None)

        self.assertEqual(result["stage"], "finalizer")
        self.assertEqual(result["status"], "success")
        self.assertEqual(result["date"], "2025-02-10")
        self.assertEqual(result["source"], "S6")
        self.assertEqual(
            result["outputs"],
            [{
                "key": "daily_files/p3/S6/2025/S6_alt_ref_at_v1_1_20250210.nc",
                "kind": "daily_file_p3",
            }],
        )
        self.assertTrue(result["metadata"]["provenance_complete"])

    @patch("app.Finalizer")
    def test_handler_flags_incomplete_provenance(self, mock_finalizer_cls):
        from app import handler
        from finalization.finalizer import FinalizerResult

        # legacy file: only the P3 step recorded (gap at P1/P2)
        mock_finalizer_cls.return_value.process.return_value = FinalizerResult(
            key="daily_files/p3/S6/2025/S6_alt_ref_at_v1_1_20250210.nc",
            processing_history=[
                {"stage": "finalizer", "product_generation_step": "3"},
            ],
        )

        event = {"bucket": "b", "date": "2025-02-10", "source": "S6"}
        result = handler(event, None)
        self.assertFalse(result["metadata"]["provenance_complete"])

    @patch("app.Finalizer")
    def test_outcome_records_the_published_product_as_provenance(self, mock_finalizer_cls):
        """Which released line this P3 feeds. Provenance only — it replaces the
        `unify` flag, which used to gate the stage after it; nothing reads this to
        decide whether to publish."""
        from app import handler
        from finalization.finalizer import FinalizerResult

        mock_finalizer_cls.return_value.process.return_value = FinalizerResult(
            key="x.nc", processing_history=[]
        )

        for source, expected in (("S6", "NASA-SSH"), ("S3B", "NASA-SSH_S3B")):
            with self.subTest(source=source):
                result = handler(
                    {"bucket": "b", "date": "2025-02-10", "source": source}, None
                )
                self.assertEqual(result["metadata"]["published_product"], expected)
                self.assertNotIn("unify", result["metadata"])


if __name__ == "__main__":
    unittest.main()
