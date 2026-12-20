"""
Склейка таблиц на общей оси времени.
"""

from __future__ import annotations

import unittest

import pandas as pd

from backend.src.processing.interpolation.df_interpolator import DFInterpolator


class TestMergeOnTimeAxis(unittest.TestCase):
    def test_duplicate_columns_keep_first_source(self) -> None:
        times = pd.to_datetime(["2017-03-31 00:00", "2017-03-31 00:01"])
        ssc = pd.DataFrame({"Time": times, "L": [6.0, 6.1], "X": [1.0, 1.1]})
        shue = pd.DataFrame({"Time": times, "L": [99.0, 99.0], "r": [8.0, 8.1]})

        merged = DFInterpolator([ssc, shue]).merge_on_time_axis((times[0], times[1]))

        self.assertEqual(list(merged.columns), ["Time", "L", "X", "r"])
        self.assertEqual(merged["L"].tolist(), [6.0, 6.1])
        self.assertEqual(merged["r"].tolist(), [8.0, 8.1])


class TestCyclicInterpolation(unittest.TestCase):
    def test_midnight_crossing_stays_near_zero_mlt(self) -> None:
        start = pd.Timestamp("2017-01-01 00:00:00")
        end = start + pd.Timedelta(minutes=2)
        middle = start + pd.Timedelta(minutes=1)
        ssc = pd.DataFrame({"Time": [start, end], "Longitude": [170.0, -170.0], "L": [6.0, 6.1]})
        other = pd.DataFrame({"Time": [middle], "flag": [1.0]})

        result = DFInterpolator([ssc, other]).interpolate((start, end))
        row = result.loc[result["Time"] == middle].iloc[0]

        self.assertAlmostEqual(float(row["Longitude"]), 180.0, places=6)
        self.assertLess(float(row["MLT"]), 0.1)

    def test_noon_crossing_does_not_flip_to_midnight(self) -> None:
        start = pd.Timestamp("2017-01-01 00:00:00")
        end = start + pd.Timedelta(minutes=2)
        middle = start + pd.Timedelta(minutes=1)
        ssc = pd.DataFrame({"Time": [start, end], "Longitude": [350.0, 10.0], "L": [6.0, 6.1]})
        other = pd.DataFrame({"Time": [middle], "flag": [1.0]})

        result = DFInterpolator([ssc, other]).interpolate((start, end))
        row = result.loc[result["Time"] == middle].iloc[0]

        self.assertAlmostEqual(float(row["Longitude"]) % 360.0, 0.0, places=6)
        self.assertAlmostEqual(float(row["MLT"]), 12.0, places=6)


if __name__ == "__main__":
    unittest.main()
