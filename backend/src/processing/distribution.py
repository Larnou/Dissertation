from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import ClassVar

import numpy as np
import pandas as pd

from backend.src.io.names import Reducer
from backend.src.log import progress_bar

Grid = list[list[list[float]]]

SAMPLE_COLUMNS: tuple[str, ...] = (
    "Time",
    "L",
    "MLT",
    "H_f",
    "H_a",
    "H_r",
    "G_f",
    "G_a",
    "G_r",
    "beta",
    "AE",
    "SYMH",
    "E_f_meas",
    "E_a_meas",
    "E_r_meas",
    "X_f_conv",
    "X_a_conv",
    "X_r_conv",
    "V_f_meas",
    "V_a_meas",
    "V_r_meas",
)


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
    """
    Раскладка prepared_data по сетке L–MLT и сводные карты ячеек.
    """

    lshell_range: int = 16
    radian_range: int = 24
    REQUIRED_COLUMNS: ClassVar[tuple[str, ...]] = (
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
    _VALUE_COLUMNS: ClassVar[tuple[str, ...]] = (
        "H_f",
        "H_a",
        "H_r",
        "G_f",
        "G_a",
        "G_r",
        "beta",
    )
    _GRID_KEYS: ClassVar[dict[str, str]] = {
        "H_f": "H_f",
        "H_a": "H_a",
        "H_r": "H_r",
        "G_f": "G_f",
        "G_a": "G_a",
        "G_r": "G_r",
        "beta": "Beta",
    }

    def _empty_grid(self) -> Grid:
        return [[[] for _ in range(self.radian_range)] for _ in range(self.lshell_range)]

    def _validate_required_columns(self, dataset: pd.DataFrame) -> None:
        missing = sorted(set(self.REQUIRED_COLUMNS).difference(dataset.columns))
        if missing:
            missing_str = ", ".join(missing)
            raise ValueError(f"Prepared dataset missing required columns: {missing_str}")

    def bin_indices(self, dataset: pd.DataFrame) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """
        Индексы ячеек L–MLT и маска строк внутри сетки.

        Args:
            dataset: таблица с колонками L и MLT.

        Returns:
            Индекс L, индекс MLT и булева маска строк, попавших в сетку.
        """

        l_index = np.floor(dataset["L"].to_numpy(dtype=float)).astype(int)
        mlt_index = np.mod(np.floor(dataset["MLT"].to_numpy(dtype=float)).astype(int), self.radian_range)
        in_grid = (
            np.isfinite(dataset["L"].to_numpy(dtype=float))
            & np.isfinite(dataset["MLT"].to_numpy(dtype=float))
            & (l_index >= 0)
            & (l_index < self.lshell_range)
        )
        return l_index, mlt_index, in_grid

    def collect(self, datasets: Iterable[pd.DataFrame]) -> DistributionBuckets:
        """
        Накапливает сырые значения H, G и beta в ячейках сетки.

        Args:
            datasets: фрагменты prepared_data.

        Returns:
            Сетки списков значений по каждой величине.
        """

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

            l_index, mlt_index, in_grid = self.bin_indices(prepared)
            for column in self._VALUE_COLUMNS:
                values = prepared[column].to_numpy(dtype=float)
                mask = in_grid & np.isfinite(values)
                if not np.any(mask):
                    continue
                grouped = pd.DataFrame(
                    {
                        "l_index": l_index[mask],
                        "mlt_index": mlt_index[mask],
                        "value": values[mask],
                    }
                )
                for (l_i, m_i), cell_values in grouped.groupby(["l_index", "mlt_index"], sort=False)["value"]:
                    grids[column][int(l_i)][int(m_i)].extend(cell_values.tolist())

        return DistributionBuckets(hf=hf, ha=ha, hr=hr, gf=gf, ga=ga, gr=gr, beta=beta)

    def reduce(self, grid: Grid, reducer: Reducer) -> np.ndarray:
        """
        Сводит списки ячеек к одной матрице.

        Args:
            grid: сырые значения по ячейкам L–MLT.
            reducer: способ агрегации.

        Returns:
            Матрица 16×24. Пустая ячейка помечена −1.
        """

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

    def count_map(self, grid: Grid) -> np.ndarray:
        """
        Считает число точек в каждой ячейке сетки.

        Args:
            grid: сырые значения по ячейкам L–MLT.

        Returns:
            Матрица 16×24. Пустая ячейка помечена −1.
        """

        counts = np.full((self.lshell_range, self.radian_range), -1.0, dtype=float)
        for l_index in range(self.lshell_range):
            for r_index in range(self.radian_range):
                n_values = len(grid[l_index][r_index])
                if n_values:
                    counts[l_index, r_index] = float(n_values)
        return counts

    def sample_count_map(self, dataset: pd.DataFrame) -> np.ndarray:
        """
        Считает число строк с валидными L и MLT в каждой ячейке.

        Args:
            dataset: prepared_data или его фрагмент.

        Returns:
            Матрица 16×24. Пустая ячейка помечена −1.
        """

        counts = np.zeros((self.lshell_range, self.radian_range), dtype=float)
        prepared = dataset.dropna(subset=["L", "MLT"])
        if prepared.empty:
            counts[counts == 0] = -1.0
            return counts

        l_index, mlt_index, in_grid = self.bin_indices(prepared)
        np.add.at(counts, (l_index[in_grid], mlt_index[in_grid]), 1.0)
        counts[counts == 0] = -1.0
        return counts

    def build_maps(self, buckets: DistributionBuckets, reducer: Reducer = Reducer.MEAN) -> dict[str, np.ndarray]:
        """
        Строит сводные карты H, G и Beta.

        Args:
            buckets: сырые сетки после collect.
            reducer: способ агрегации в ячейке.

        Returns:
            Карты по ключам H_f, H_a, H_r, G_f, G_a, G_r, Beta.
        """

        return {
            "H_f": self.reduce(buckets.hf, reducer),
            "H_a": self.reduce(buckets.ha, reducer),
            "H_r": self.reduce(buckets.hr, reducer),
            "G_f": self.reduce(buckets.gf, reducer),
            "G_a": self.reduce(buckets.ga, reducer),
            "G_r": self.reduce(buckets.gr, reducer),
            "Beta": self.reduce(buckets.beta, reducer),
        }

    def build_count_maps(self, buckets: DistributionBuckets) -> dict[str, np.ndarray]:
        """
        Строит карты числа точек для тех же ключей, что и build_maps.

        Args:
            buckets: сырые сетки после collect.

        Returns:
            Карты числа конечных значений в ячейке.
        """

        return {key: self.count_map(grid) for key, grid in buckets.as_grids().items()}

    def to_long_frames(self, dataset: pd.DataFrame) -> dict[str, pd.DataFrame]:
        """
        Собирает long-таблицы сырых значений по ключам распределений.

        Args:
            dataset: prepared_data.

        Returns:
            Таблицы с колонками parameter, L_bin, MLT_bin, value.
        """

        self._validate_required_columns(dataset)
        prepared = dataset.dropna(subset=["L", "MLT"]).reset_index(drop=True)
        l_index, mlt_index, in_grid = self.bin_indices(prepared)
        frames: dict[str, pd.DataFrame] = {}
        for column in self._VALUE_COLUMNS:
            values = prepared[column].to_numpy(dtype=float)
            mask = in_grid & np.isfinite(values)
            key = self._GRID_KEYS[column]
            frames[key] = pd.DataFrame(
                {
                    "parameter": key,
                    "L_bin": l_index[mask],
                    "MLT_bin": mlt_index[mask],
                    "value": values[mask],
                }
            )
        return frames

    def samples_frame(self, dataset: pd.DataFrame) -> pd.DataFrame:
        """
        Узкая таблица параметров для фронтенда.

        Args:
            dataset: prepared_data со всеми колонками SAMPLE_COLUMNS.

        Returns:
            Таблица SAMPLE_COLUMNS плюс L_bin и MLT_bin.

        Raises:
            ValueError: если не хватает колонок выборки.
        """

        missing = sorted(set(SAMPLE_COLUMNS).difference(dataset.columns))
        if missing:
            missing_str = ", ".join(missing)
            raise ValueError(f"Prepared dataset missing sample columns: {missing_str}")

        samples = dataset.loc[:, list(SAMPLE_COLUMNS)].copy()
        l_index, mlt_index, in_grid = self.bin_indices(samples)
        samples = samples.loc[in_grid].reset_index(drop=True)
        samples["L_bin"] = l_index[in_grid]
        samples["MLT_bin"] = mlt_index[in_grid]
        return samples
