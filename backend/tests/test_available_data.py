"""
Сборка available_data: короткие дыры OMNI, r после интерполяции и β.
"""

from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from backend.src.pipelines.get_available_data import drop_incomplete_measurements
from backend.src.processing.interpolation.df_interpolator import DFInterpolator
from backend.src.processing.interpolation.interpolate_omn_dataset import interpolate_omn_dataset
from backend.src.processing.services.build_beta_dataset import add_beta_and_density
from backend.src.processing.services.build_shue_dataset import (
    add_magnetopause_radius,
    filter_inside_magnetosphere,
)


class TestOmniShortHoleInterpolation(unittest.TestCase):
    def test_fills_short_internal_hole_and_keeps_long_hole(self) -> None:
        time = pd.date_range("2017-01-01", periods=12, freq="1min")
        fp = np.array([1.0, 1.0, np.nan, np.nan, 2.0, np.nan, np.nan, np.nan, np.nan, np.nan, np.nan, 3.0])
        bz = np.array([0.0, 0.0, np.nan, np.nan, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0])
        omn = pd.DataFrame({"Time": time, "FP": fp, "Bz_GSM": bz})

        result = interpolate_omn_dataset(omn_data=omn, max_hole_minutes=5)

        self.assertAlmostEqual(float(result.loc[2, "FP"]), 1.0 + (2.0 - 1.0) * (1.0 / 3.0), places=10)
        self.assertAlmostEqual(float(result.loc[3, "FP"]), 1.0 + (2.0 - 1.0) * (2.0 / 3.0), places=10)
        self.assertTrue(result.loc[5:10, "FP"].isna().all())
        self.assertAlmostEqual(float(result.loc[2, "Bz_GSM"]), 0.0 + (1.0 - 0.0) * (1.0 / 3.0), places=10)

    def test_does_not_fill_edges(self) -> None:
        time = pd.date_range("2017-01-01", periods=4, freq="1min")
        omn = pd.DataFrame(
            {
                "Time": time,
                "FP": [np.nan, 1.0, 2.0, np.nan],
                "Bz_GSM": [np.nan, 0.5, 0.7, np.nan],
            }
        )

        result = interpolate_omn_dataset(omn_data=omn, max_hole_minutes=5)

        self.assertTrue(np.isnan(result.loc[0, "FP"]))
        self.assertTrue(np.isnan(result.loc[3, "FP"]))
        self.assertTrue(np.isnan(result.loc[0, "Bz_GSM"]))
        self.assertTrue(np.isnan(result.loc[3, "Bz_GSM"]))


class TestTimeInterpolation(unittest.TestCase):
    def test_irregular_grid_uses_time_not_row_index(self) -> None:
        start = pd.Timestamp("2017-01-01 00:00:00")
        middle = start + pd.Timedelta(seconds=10)
        end = start + pd.Timedelta(seconds=40)
        slow = pd.DataFrame({"Time": [start, end], "value": [0.0, 40.0]})
        fast = pd.DataFrame({"Time": [middle], "flag": [1.0]})

        result = DFInterpolator([slow, fast]).interpolate((start, end))
        row = result.loc[result["Time"] == middle].iloc[0]

        self.assertAlmostEqual(float(row["value"]), 10.0, places=10)


class TestMagnetopauseAfterInterpolation(unittest.TestCase):
    def test_radius_and_l_filter(self) -> None:
        frame = pd.DataFrame(
            {
                "GSM_X": [10.0, 10.0, 3.0],
                "GSM_Y": [0.0, 0.0, 0.0],
                "GSM_Z": [0.0, 0.0, 0.0],
                "L": [6.0, 3.5, 12.0],
                "FP": [1.0, 1.0, 1.0],
                "Bz_GSM": [0.0, 0.0, 0.0],
            }
        )

        with_radius = add_magnetopause_radius(frame)
        filtered = filter_inside_magnetosphere(with_radius)

        self.assertAlmostEqual(float(with_radius.loc[0, "r"]), 11.4, places=10)
        self.assertEqual(len(filtered), 1)
        self.assertAlmostEqual(float(filtered.loc[0, "L"]), 6.0, places=10)


class TestBetaOnAlignedGrid(unittest.TestCase):
    def test_adds_beta_and_density(self) -> None:
        frame = pd.DataFrame(
            {
                "Ion_pressure": [1.0],
                "Ion_density": [1.0],
                "GSM_Bx": [0.0],
                "GSM_By": [0.0],
                "GSM_Bz": [10.0],
            }
        )

        result = add_beta_and_density(frame)

        self.assertAlmostEqual(float(result.loc[0, "density"]), 1.0, places=12)
        self.assertAlmostEqual(float(result.loc[0, "beta"]), 0.004025, places=5)
        self.assertNotIn("J_x", result.columns)
        self.assertNotIn("J_y", result.columns)
        self.assertNotIn("J_z", result.columns)


class TestDropIncompleteMeasurements(unittest.TestCase):
    def test_drops_rows_with_missing_omni(self) -> None:
        frame = pd.DataFrame(
            {
                "GSM_X": [1.0, 1.0],
                "GSM_Y": [0.0, 0.0],
                "GSM_Z": [0.0, 0.0],
                "L": [6.0, 6.0],
                "Longitude": [10.0, 10.0],
                "GSM_Bx": [1.0, 1.0],
                "GSM_By": [1.0, 1.0],
                "GSM_Bz": [1.0, 1.0],
                "GSM_Ex": [1.0, 1.0],
                "GSM_Ey": [1.0, 1.0],
                "GSM_Ez": [1.0, 1.0],
                "GSM_Vix": [1.0, 1.0],
                "GSM_Viy": [1.0, 1.0],
                "GSM_Viz": [1.0, 1.0],
                "GSM_Vsx": [1.0, 1.0],
                "GSM_Vsy": [1.0, 1.0],
                "GSM_Vsz": [1.0, 1.0],
                "FP": [1.5, np.nan],
                "Bz_GSM": [0.2, 0.2],
                "Ion_pressure": [1.0, 1.0],
                "Ion_density": [1.0, 1.0],
            }
        )

        cleaned = drop_incomplete_measurements(frame)
        self.assertEqual(len(cleaned), 1)
        self.assertAlmostEqual(float(cleaned.loc[0, "FP"]), 1.5, places=10)


if __name__ == "__main__":
    unittest.main()
