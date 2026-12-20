"""
Полосовой фильтр E/V считается по времени, а не по числу строк.
"""

from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from backend.src.config.schemas import WindowFilterConfig
from backend.src.processing.filters import DataFiltration


def _frame(seconds: int, *, velocity_slope: float = 0.0) -> pd.DataFrame:
    time = pd.date_range("2017-06-01", periods=seconds, freq="1s")
    velocity = velocity_slope * np.arange(seconds, dtype=float)
    return pd.DataFrame(
        {
            "Time": time,
            "GSM_Bx": np.full(seconds, 25.0),
            "GSM_By": np.zeros(seconds),
            "GSM_Bz": np.full(seconds, -5.0),
            "GSM_X": np.full(seconds, 50_000.0),
            "GSM_Y": np.zeros(seconds),
            "GSM_Z": np.zeros(seconds),
            "density": np.full(seconds, 1.0),
            "beta": np.full(seconds, 0.4),
            "GSM_Ex": np.full(seconds, 1.5),
            "GSM_Ey": np.zeros(seconds),
            "GSM_Ez": np.zeros(seconds),
            "GSM_Vix": velocity,
            "GSM_Viy": np.zeros(seconds),
            "GSM_Viz": np.zeros(seconds),
        }
    )


class TestTimeWindowFilter(unittest.TestCase):
    def test_constant_and_linear_signals_are_removed(self) -> None:
        filtration = DataFiltration(WindowFilterConfig(low_pass=600, high_pass=45))
        filtered = filtration.window_filter(_frame(2500, velocity_slope=0.01))

        self.assertGreater(len(filtered), 500)
        self.assertLess(float(np.max(np.abs(filtered["GSM_Ex"]))), 1e-9)
        self.assertLess(float(np.max(np.abs(filtered["GSM_Vix"]))), 1e-6)
        np.testing.assert_allclose(filtered["GSM_Bx"].to_numpy(), 25.0)

    def test_mean_uses_time_window_not_neighbor_count(self) -> None:
        dense = pd.date_range("2017-06-01", periods=41, freq="1s")
        far = pd.to_datetime(["2017-06-01 00:01:40", "2017-06-01 00:01:41"])
        time = pd.Series(dense.append(far))
        values = np.concatenate([np.full(41, 5.0), np.array([1000.0, 1000.0])])
        averaged = DataFiltration(WindowFilterConfig(low_pass=60, high_pass=10))._centered_time_mean(
            time,
            values,
            window_seconds=10.0,
        )

        self.assertAlmostEqual(float(averaged[20]), 5.0, places=8)
        self.assertTrue(np.isnan(averaged[0]))

    def test_keeps_extra_available_columns(self) -> None:
        frame = _frame(2500)
        frame["r"] = 11.4
        frame["AE"] = 120.0
        filtered = DataFiltration(WindowFilterConfig(low_pass=600, high_pass=45)).window_filter(frame)

        self.assertIn("r", filtered.columns)
        self.assertIn("AE", filtered.columns)
        self.assertTrue((filtered["r"] == 11.4).all())


if __name__ == "__main__":
    unittest.main()
