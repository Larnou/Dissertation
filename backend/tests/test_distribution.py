"""
Сетки L–MLT не должны терять ячейку из-за одного NaN и не падать на короткой орбите.
"""

from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from backend.src.io.names import Reducer
from backend.src.processing.distribution import Distributions
from backend.src.processing.satellite_matrix import SatelliteMatrix


def _row(**overrides: float) -> dict[str, float]:
    base = {
        "L": 6.2,
        "MLT": 10.4,
        "H_f": 1.0,
        "H_a": 0.2,
        "H_r": 0.3,
        "G_f": 0.4,
        "G_a": 0.5,
        "G_r": 0.6,
        "beta": 0.8,
    }
    base.update(overrides)
    return base


class TestDistributions(unittest.TestCase):
    def test_nan_does_not_erase_bin_mean(self) -> None:
        frame = pd.DataFrame([_row(H_f=1.0), _row(H_f=np.nan)])
        buckets = Distributions().collect([frame])
        reduced = Distributions().reduce(buckets.hf, Reducer.MEAN)
        self.assertAlmostEqual(float(reduced[6, 10]), 1.0, places=12)

    def test_all_nan_bin_stays_empty_sentinel(self) -> None:
        frame = pd.DataFrame([_row(H_f=np.nan)])
        buckets = Distributions().collect([frame])
        reduced = Distributions().reduce(buckets.hf, Reducer.MEAN)
        self.assertEqual(float(reduced[6, 10]), -1.0)


class TestSatelliteDwell(unittest.TestCase):
    def test_dwell_sums_to_elapsed_time(self) -> None:
        frame = pd.DataFrame(
            {
                "Time": pd.to_datetime(["2017-01-01 00:00:00", "2017-01-01 00:00:10", "2017-01-01 00:00:30"]),
                "Longitude": [0.0, 0.0, 0.0],
                "L": [6.2, 6.2, 6.2],
            }
        )
        matrix = SatelliteMatrix(frame, "SSC").get_satellite_matrix()
        occupied = matrix[matrix > 0]
        self.assertAlmostEqual(float(occupied.sum()) * 3600.0, 30.0, places=6)

    def test_l_outside_grid_does_not_raise(self) -> None:
        frame = pd.DataFrame(
            {
                "Time": pd.to_datetime(["2017-01-01 00:00:00", "2017-01-01 00:00:10"]),
                "Longitude": [0.0, 0.0],
                "L": [40.0, 40.0],
            }
        )
        matrix = SatelliteMatrix(frame, "SSC").get_satellite_matrix()
        self.assertTrue(np.all(matrix < 0))


if __name__ == "__main__":
    unittest.main()
