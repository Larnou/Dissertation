"""
Карта доступности должна делить время с данными на всё время спутника в ячейке.
"""

from __future__ import annotations

import unittest

import pandas as pd

from backend.src.processing.availability_matrix import availability_fraction_matrix


class TestAvailabilityMatrix(unittest.TestCase):
    def test_fraction_is_available_hours_over_satellite_hours(self) -> None:
        orbit = pd.DataFrame(
            {
                "Time": pd.to_datetime(
                    ["2017-01-01 00:00:00", "2017-01-01 01:00:00", "2017-01-01 02:00:00"]
                ),
                "L": [6.2, 6.2, 6.2],
                "Longitude": [0.0, 0.0, 0.0],
            }
        )
        periods = [(pd.Timestamp("2017-01-01 00:00:00"), pd.Timestamp("2017-01-01 00:30:00"))]
        matrix = availability_fraction_matrix(orbit, periods)
        self.assertAlmostEqual(float(matrix[6, 12]), 0.5, places=6)
        self.assertEqual(float(matrix[0, 0]), -1.0)

    def test_visited_cell_without_data_is_zero(self) -> None:
        orbit = pd.DataFrame(
            {
                "Time": pd.to_datetime(["2017-01-01 00:00:00", "2017-01-01 01:00:00"]),
                "L": [6.2, 6.2],
                "Longitude": [0.0, 0.0],
            }
        )
        matrix = availability_fraction_matrix(orbit, [])
        self.assertAlmostEqual(float(matrix[6, 12]), 0.0, places=6)
        self.assertEqual(float(matrix[0, 0]), -1.0)

    def test_full_coverage_is_one(self) -> None:
        orbit = pd.DataFrame(
            {
                "Time": pd.to_datetime(
                    ["2017-01-01 00:00:00", "2017-01-01 01:00:00", "2017-01-01 02:00:00"]
                ),
                "L": [6.2, 6.2, 6.2],
                "Longitude": [0.0, 0.0, 0.0],
            }
        )
        periods = [(pd.Timestamp("2017-01-01 00:00:00"), pd.Timestamp("2017-01-01 02:00:00"))]
        matrix = availability_fraction_matrix(orbit, periods)
        self.assertAlmostEqual(float(matrix[6, 12]), 1.0, places=6)


if __name__ == "__main__":
    unittest.main()
