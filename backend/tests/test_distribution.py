"""
Сетки L–MLT не должны терять ячейку из-за одного NaN и не падать на короткой орбите.
"""

from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from backend.src.io.names import Reducer, distribution_parameter_key
from backend.src.processing.distribution import Distributions
from backend.src.processing.heatmap_grid import BETA_EDGES, G_EDGES, H_EDGES, build_heatmap_grid, build_prepared_heatmaps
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
        "AE": 100.0,
        "SYMH": -10.0,
        "E_f_meas": 0.2,
        "E_a_meas": 0.3,
        "E_r_meas": 0.4,
        "X_f_conv": 0.1,
        "X_a_conv": 0.2,
        "X_r_conv": 0.3,
        "Time": pd.Timestamp("2017-01-01 00:00:00"),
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

    def test_count_map_marks_empty_cells(self) -> None:
        frame = pd.DataFrame([_row(H_a=0.2), _row(H_a=0.4)])
        buckets = Distributions().collect([frame])
        counts = Distributions().count_map(buckets.ha)
        self.assertEqual(float(counts[6, 10]), 2.0)
        self.assertEqual(float(counts[0, 0]), -1.0)

    def test_mlt_wraps_into_first_bin(self) -> None:
        frame = pd.DataFrame([_row(MLT=24.0, H_a=0.7)])
        buckets = Distributions().collect([frame])
        reduced = Distributions().reduce(buckets.ha, Reducer.MEAN)
        self.assertAlmostEqual(float(reduced[6, 0]), 0.7, places=12)

    def test_long_frame_keeps_beta_key(self) -> None:
        frame = pd.DataFrame([_row(), _row(beta=np.nan)])
        frames = Distributions().to_long_frames(frame)
        self.assertEqual(set(frames["Beta"]["parameter"]), {"Beta"})
        self.assertEqual(len(frames["Beta"]), 1)
        self.assertEqual(len(frames["H_a"]), 2)

    def test_parameter_key_for_beta_and_component(self) -> None:
        self.assertEqual(distribution_parameter_key("Beta"), "Beta")
        self.assertEqual(distribution_parameter_key("H", "a"), "H_a")


class TestHeatmapGrid(unittest.TestCase):
    def test_hg_counts_land_in_physical_bins(self) -> None:
        grid = build_heatmap_grid(
            np.array([0.1, 0.1, 0.9]),
            np.array([0.2, 0.2, 1.8]),
            x_key="G_a",
            y_key="H_a",
            x_edges=G_EDGES,
            y_edges=H_EDGES,
        )
        self.assertEqual(grid.counts.shape, (len(G_EDGES) - 1, len(H_EDGES) - 1))
        self.assertEqual(float(grid.counts.sum()), 3.0)

    def test_prepared_heatmaps_cover_three_components(self) -> None:
        frame = pd.DataFrame([_row(), _row(beta=3.0)])
        grids = build_prepared_heatmaps(frame)
        keys = {(grid.x_key, grid.y_key) for grid in grids}
        self.assertIn(("G_a", "H_a"), keys)
        self.assertIn(("beta", "H_a"), keys)
        self.assertIn(("abs_X_a_conv", "abs_E_a_meas"), keys)
        beta_grid = next(grid for grid in grids if grid.x_key == "beta" and grid.y_key == "H_a")
        self.assertEqual(float(beta_grid.counts.sum()), 1.0)
        self.assertEqual(beta_grid.x_edges[-1], BETA_EDGES[-1])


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

    def test_dwell_from_mlt_uses_prepared_columns(self) -> None:
        frame = pd.DataFrame(
            {
                "Time": pd.to_datetime(["2017-01-01 00:00:00", "2017-01-01 00:00:10", "2017-01-01 00:00:30"]),
                "L": [6.2, 6.2, 6.2],
                "MLT": [10.4, 10.4, 10.4],
            }
        )
        matrix = SatelliteMatrix(frame, "prepared_data").dwell_matrix_from_mlt()
        self.assertAlmostEqual(float(matrix[6, 10]) * 3600.0, 30.0, places=6)


if __name__ == "__main__":
    unittest.main()
