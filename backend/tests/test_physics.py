"""
Аналитические проверки β, Shue (1997), −V×B, базиса (f, a, r) и H.
"""

from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from backend.src.config.schemas import (
    AppConfig,
    HParameterConfig,
    PathsConfig,
    ReadingConfig,
    WindowFilterConfig,
)
from backend.src.physics.beta import BetaModel
from backend.src.physics.field_alligned_h import FAHCalculator
from backend.src.physics.ion_current_density import IonCurrentDensityModel
from backend.src.physics.shue import ShueModel
from backend.src.processing.prepared_dataset import build_prepared_dataset
from backend.src.processing.services.build_beta_dataset import build_beta_dataset


def _window(high_pass: int = 20) -> WindowFilterConfig:
    return WindowFilterConfig(low_pass=max(high_pass, 60), high_pass=high_pass)


def _noise(noise_e: float = 0.1, noise_vb: float = 0.1) -> HParameterConfig:
    return HParameterConfig(noise_e=noise_e, noise_vb=noise_vb)


def _uniform_frame(
    *,
    seconds: int,
    velocity_x: float,
    electric_y: float,
    field_z: float = 10.0,
) -> pd.DataFrame:
    time = pd.date_range("2017-06-01", periods=seconds, freq="1s")
    return pd.DataFrame(
        {
            "Time": time,
            "GSM_X": np.full(seconds, 60_000.0),
            "GSM_Y": np.zeros(seconds),
            "GSM_Z": np.zeros(seconds),
            "GSM_Bx": np.zeros(seconds),
            "GSM_By": np.zeros(seconds),
            "GSM_Bz": np.full(seconds, field_z),
            "GSM_Ex": np.zeros(seconds),
            "GSM_Ey": np.full(seconds, electric_y),
            "GSM_Ez": np.zeros(seconds),
            "GSM_Vix": np.full(seconds, velocity_x),
            "GSM_Viy": np.zeros(seconds),
            "GSM_Viz": np.zeros(seconds),
        }
    )


class TestBeta(unittest.TestCase):
    def test_matches_independent_si_formula(self) -> None:
        field_nt = 10.0
        pressure_ev_cm3 = 1.0
        frame = pd.DataFrame(
            {
                "Ion_pressure": [pressure_ev_cm3],
                "GSM_Bx": [0.0],
                "GSM_By": [0.0],
                "GSM_Bz": [field_nt],
            }
        )

        beta = float(BetaModel(frame).model()[0])
        magnetic_pressure = (field_nt * 1e-9) ** 2 / (2.0 * 4.0 * np.pi * 1e-7)
        expected = pressure_ev_cm3 * 1.602e-13 / magnetic_pressure

        self.assertAlmostEqual(beta, expected, places=12)
        self.assertAlmostEqual(beta, 0.004025, places=5)

    def test_negative_pressure_is_nan(self) -> None:
        frame = pd.DataFrame(
            {
                "Ion_pressure": [-1.0],
                "GSM_Bx": [0.0],
                "GSM_By": [0.0],
                "GSM_Bz": [10.0],
            }
        )
        self.assertTrue(np.isnan(BetaModel(frame).model()[0]))

    def test_custom_pressure_column_is_used(self) -> None:
        time = pd.to_datetime(["2017-06-01 00:00:00", "2017-06-01 00:00:03"])
        fgm = pd.DataFrame(
            {
                "Time": time,
                "GSM_Bx": [0.0, 0.0],
                "GSM_By": [0.0, 0.0],
                "GSM_Bz": [10.0, 10.0],
            }
        )
        mom = pd.DataFrame(
            {
                "Time": time,
                "P_ion": [1.0, 2.0],
                "Ion_density": [0.5, 0.5],
            }
        )

        built = build_beta_dataset(fgm_data=fgm, mom_data=mom, pressure_column="P_ion")
        direct = BetaModel(
            pd.DataFrame(
                {
                    "Ion_pressure": [1.0, 2.0],
                    "GSM_Bx": [0.0, 0.0],
                    "GSM_By": [0.0, 0.0],
                    "GSM_Bz": [10.0, 10.0],
                }
            )
        ).model()
        np.testing.assert_allclose(built["beta"].to_numpy(), direct)


class TestShue1997(unittest.TestCase):
    def test_subsolar_reference_point(self) -> None:
        frame = pd.DataFrame(
            {
                "GSM_X": [10.0],
                "GSM_Y": [0.0],
                "GSM_Z": [0.0],
                "Bz": [0.0],
                "FP": [1.0],
            }
        )
        self.assertAlmostEqual(float(ShueModel(frame).model()[0]), 11.4, places=10)

    def test_southward_standoff_matches_1997_coefficients(self) -> None:
        bz = -5.0
        dp = 2.0
        expected = (11.4 + 0.14 * bz) * dp ** (-1.0 / 6.6)
        frame = pd.DataFrame(
            {
                "GSM_X": [8.0],
                "GSM_Y": [0.0],
                "GSM_Z": [0.0],
                "Bz": [bz],
                "FP": [dp],
            }
        )
        self.assertAlmostEqual(float(ShueModel(frame).model()[0]), expected, places=10)

    def test_invalid_inputs_are_nan_not_zero(self) -> None:
        self.assertTrue(np.isnan(float(np.asarray(ShueModel.get_r0(np.nan, 1.5)))))
        self.assertTrue(np.isnan(float(np.asarray(ShueModel.get_r0(0.0, 0.0)))))
        self.assertTrue(np.isnan(float(np.asarray(ShueModel.get_r0(0.0, -2.0)))))
        self.assertTrue(np.isnan(float(np.asarray(ShueModel.get_r0(9999.99, 2.0)))))


class TestConvectionAndBasis(unittest.TestCase):
    def test_convective_field_scale(self) -> None:
        frame = _uniform_frame(seconds=5, velocity_x=100.0, electric_y=0.0, field_z=10.0)
        calculator = FAHCalculator(frame, window_filter=_window(), h_parameter=_noise())
        convective = calculator.compute_econv()

        expected_y = 100.0 * 10.0 / 1000.0
        self.assertAlmostEqual(float(convective["GSM_Ey_conv"].iloc[0]), expected_y, places=12)
        self.assertAlmostEqual(float(convective["GSM_Ex_conv"].iloc[0]), 0.0, places=12)

    def test_radial_basis_points_outward(self) -> None:
        seconds = 80
        frame = _uniform_frame(seconds=seconds, velocity_x=100.0, electric_y=1.0, field_z=10.0)
        calculator = FAHCalculator(frame, window_filter=_window(), h_parameter=_noise())
        result = calculator.calculate_h_fa()

        self.assertGreater(float(result["V_r_meas"].iloc[len(result) // 2]), 0.0)
        self.assertAlmostEqual(float(result["V_r_meas"].iloc[len(result) // 2]), 100.0, places=6)

    def test_ideal_mhd_gives_zero_h(self) -> None:
        frame = _uniform_frame(seconds=80, velocity_x=100.0, electric_y=1.0, field_z=10.0)
        result = FAHCalculator(frame, window_filter=_window(), h_parameter=_noise()).calculate_h_fa()
        for column in ("H_f", "H_a", "H_r"):
            self.assertLess(float(np.nanmax(np.abs(result[column]))), 1e-8)

    def test_h_matches_ratio_definition(self) -> None:
        frame = _uniform_frame(seconds=80, velocity_x=100.0, electric_y=2.0, field_z=10.0)
        result = FAHCalculator(frame, window_filter=_window(), h_parameter=_noise()).calculate_h_fa()
        ratio = 2.0
        expected = 1.0 - (2.0 * ratio) / (ratio**2 + 1.0)
        self.assertAlmostEqual(float(result["H_a"].iloc[len(result) // 2]), expected, places=6)
        self.assertAlmostEqual(expected, 0.2, places=10)

    def test_noise_mask_clears_g(self) -> None:
        frame = _uniform_frame(seconds=80, velocity_x=0.01, electric_y=0.0, field_z=10.0)
        result = FAHCalculator(frame, window_filter=_window(), h_parameter=_noise()).calculate_h_fa_noise()
        self.assertTrue(np.isnan(result["G_a"].to_numpy(dtype=float)).all())
        self.assertTrue(np.isnan(result["H_a"].to_numpy(dtype=float)).all())


class TestIonCurrent(unittest.TestCase):
    def test_si_conversion(self) -> None:
        frame = pd.DataFrame({"density": [1.0], "V_a": [100.0], "V_r": [0.0], "V_f": [0.0]})
        current = IonCurrentDensityModel(frame).model()
        expected = 1.602176634e-19 * 1e6 * 100.0 * 1e3
        self.assertAlmostEqual(float(current["J_a"].iloc[0]), expected, places=18)
        self.assertAlmostEqual(float(current["J_r"].iloc[0]), 0.0, places=18)


class TestPreparedDataset(unittest.TestCase):
    def test_keeps_available_columns_and_adds_fa_components(self) -> None:
        frame = _uniform_frame(seconds=2500, velocity_x=100.0, electric_y=1.0, field_z=10.0)
        frame["density"] = 1.0
        frame["beta"] = 0.4
        frame["L"] = 6.0
        frame["MLT"] = 12.0
        frame["r"] = 11.4
        frame["AE"] = 80.0
        config = AppConfig(
            reading=ReadingConfig(
                satellite="A",
                time_start="2017-01-01 00:00:00",
                time_end="2018-03-01 00:00:00",
                delta="1M",
            ),
            window_filter=WindowFilterConfig(low_pass=600, high_pass=45),
            h_parameter=_noise(),
            paths=PathsConfig(data_root="backend/data"),
        )

        prepared = build_prepared_dataset(frame, config, use_noise=False)

        self.assertGreater(len(prepared), 100)
        for column in ("r", "AE", "L", "MLT", "H_f", "G_a", "E_a_meas", "X_a_conv", "V_a_meas"):
            self.assertIn(column, prepared.columns)
        for column in ("J_x", "J_y", "J_z", "J_a", "J_r", "J_f"):
            self.assertNotIn(column, prepared.columns)
        self.assertTrue((prepared["r"] == 11.4).all())
        self.assertTrue((prepared["AE"] == 80.0).all())


if __name__ == "__main__":
    unittest.main()
