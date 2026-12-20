from collections.abc import Callable, Iterable
from dataclasses import dataclass

import numpy as np
import pandas as pd

from backend.src.io.names import Reducer
from backend.src.log import progress_bar

Grid = list[list[list[float]]]


@dataclass(frozen=True, slots=True)
class DistributionBuckets:
    hf: Grid
    ha: Grid
    hr: Grid
    gf: Grid
    ga: Grid
    gr: Grid
    beta: Grid

    def as_grids(self) -> dict[str, Grid]:
        """
        Сетки по ключам колонок, тем же что в Distributions.build_maps.
        """

        return {
            "H_f": self.hf,
            "H_a": self.ha,
            "H_r": self.hr,
            "G_f": self.gf,
            "G_a": self.ga,
            "G_r": self.gr,
            "Beta": self.beta,
        }


@dataclass(frozen=True, slots=True)
class Distributions:
    lshell_range: int = 16
    radian_range: int = 24
    REQUIRED_COLUMNS: tuple[str, ...] = (
        "L",
        "MLT",
        "H_f",
        "H_a",
        "H_r",
        "G_f",
        "G_a",
        "G_r",
        "beta",
    )
    _VALUE_COLUMNS: tuple[str, ...] = (
        "H_f",
        "H_a",
        "H_r",
        "G_f",
        "G_a",
        "G_r",
        "beta",
    )

    def _empty_grid(self) -> Grid:
        return [[[] for _ in range(self.radian_range)] for _ in range(self.lshell_range)]

    def _validate_required_columns(self, dataset: pd.DataFrame) -> None:
        missing = sorted(set(self.REQUIRED_COLUMNS).difference(dataset.columns))
        if missing:
            missing_str = ", ".join(missing)
            raise ValueError(f"Prepared dataset missing required columns: {missing_str}")

    def collect(self, datasets: Iterable[pd.DataFrame]) -> DistributionBuckets:
        hf = self._empty_grid()
        ha = self._empty_grid()
        hr = self._empty_grid()
        gf = self._empty_grid()
        ga = self._empty_grid()
        gr = self._empty_grid()
        beta = self._empty_grid()

        grids = {
            "H_f": hf,
            "H_a": ha,
            "H_r": hr,
            "G_f": gf,
            "G_a": ga,
            "G_r": gr,
            "beta": beta,
        }

        for dataset in progress_bar(datasets, desc="[distribution] расчёт H/G распределений"):
            if dataset.empty:
                continue

            self._validate_required_columns(dataset)
            prepared = dataset.dropna(subset=["L", "MLT"]).reset_index(drop=True)
            if prepared.empty:
                continue

            l_index = np.floor(prepared["L"].to_numpy(dtype=float)).astype(int)
            mlt_index = np.floor(prepared["MLT"].to_numpy(dtype=float)).astype(int)
            in_grid = (
                (l_index >= 0)
                & (l_index < self.lshell_range)
                & (mlt_index >= 0)
                & (mlt_index < self.radian_range)
            )
            for column in self._VALUE_COLUMNS:
                values = prepared[column].to_numpy(dtype=float)
                mask = in_grid & np.isfinite(values)
                for l_i, m_i, value in zip(l_index[mask], mlt_index[mask], values[mask], strict=True):
                    grids[column][int(l_i)][int(m_i)].append(float(value))


        return DistributionBuckets(hf=hf, ha=ha, hr=hr, gf=gf, ga=ga, gr=gr, beta=beta)

    def reduce(self, grid: Grid, reducer: Reducer) -> np.ndarray:
        distribution = np.full((self.lshell_range, self.radian_range), -1.0, dtype=float)

        reducers: dict[Reducer, Callable[[list[float]], float]] = {
            Reducer.MEAN: np.mean,
            Reducer.STD: np.std,
            Reducer.MEDIAN: np.median,
            Reducer.Q25: lambda values: float(np.quantile(values, 0.25)),
            Reducer.Q75: lambda values: float(np.quantile(values, 0.75)),
        }
        reducer_fn = reducers[reducer]

        for l_index in range(self.lshell_range):
            for r_index in range(self.radian_range):
                values = grid[l_index][r_index]
                if not values:
                    continue
                distribution[l_index, r_index] = float(reducer_fn(values))

        return distribution

    def build_maps(self, buckets: DistributionBuckets, reducer: Reducer = Reducer.MEAN) -> dict[str, np.ndarray]:
        return {
            "H_f": self.reduce(buckets.hf, reducer),
            "H_a": self.reduce(buckets.ha, reducer),
            "H_r": self.reduce(buckets.hr, reducer),
            "G_f": self.reduce(buckets.gf, reducer),
            "G_a": self.reduce(buckets.ga, reducer),
            "G_r": self.reduce(buckets.gr, reducer),
            "Beta": self.reduce(buckets.beta, reducer),
        }
