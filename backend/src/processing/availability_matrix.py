from collections.abc import Sequence

import numpy as np
import pandas as pd

from backend.src.processing.services.build_shue_dataset import compute_mlt

Period = tuple[pd.Timestamp, pd.Timestamp]


def read_period_table(path) -> list[Period]:
    """
    Читает CSV интервалов start/end.

    Args:
        path: путь к CSV периодов доступности.
    """

    table = pd.read_csv(path)
    starts = pd.to_datetime(table["start"], utc=True, errors="coerce").dt.tz_localize(None)
    ends = pd.to_datetime(table["end"], utc=True, errors="coerce").dt.tz_localize(None)
    return [
        (start, end)
        for start, end in zip(starts, ends, strict=False)
        if pd.notna(start) and pd.notna(end)
    ]


def orbit_dwell_seconds(orbit: pd.DataFrame) -> np.ndarray:
    """
    Длительность шага орбиты, отнесённая к текущей точке.

    Args:
        orbit: таблица SSC с колонкой Time, отсортированная по времени.

    Returns:
        Массив секунд той же длины. У последней точки шаг равен нулю.
    """

    count = len(orbit)
    dwell = np.zeros(count, dtype=float)
    if count < 2:
        return dwell

    deltas = pd.to_datetime(orbit["Time"]).diff().dt.total_seconds().to_numpy(dtype=float)
    dwell[:-1] = deltas[1:]
    return np.where(np.isfinite(dwell) & (dwell >= 0.0), dwell, 0.0)


def period_mask(times: pd.Series, periods: Sequence[Period]) -> np.ndarray:
    """
    Отмечает моменты орбиты, попавшие в интервалы доступности.

    Args:
        times: временная сетка орбиты.
        periods: пары start/end.
    """

    time_values = pd.to_datetime(times).to_numpy()
    mask = np.zeros(len(time_values), dtype=bool)
    for start, end in periods:
        left = int(np.searchsorted(time_values, np.datetime64(start), side="left"))
        right = int(np.searchsorted(time_values, np.datetime64(end), side="right"))
        mask[left:right] = True
    return mask


def _prepare_orbit(orbit: pd.DataFrame) -> pd.DataFrame:
    """
    Оставляет колонки орбиты, нужные для сетки L-MLT.

    Args:
        orbit: SSC с колонками Time, L, Longitude.
    """

    required = ("Time", "L", "Longitude")
    missing = [column for column in required if column not in orbit.columns]
    if missing:
        missing_str = ", ".join(missing)
        raise ValueError(f"Orbit dataset missing required columns: {missing_str}")

    prepared = orbit.loc[:, list(required)].copy()
    prepared["Time"] = pd.to_datetime(prepared["Time"], utc=True, errors="coerce").dt.tz_localize(None)
    return prepared.dropna(subset=["Time", "L", "Longitude"]).sort_values("Time").reset_index(drop=True)


def _accumulate_dwell_hours(
    orbit: pd.DataFrame,
    point_mask: np.ndarray,
    *,
    lshell_range: int,
    mlt_bins: int,
) -> np.ndarray:
    """
    Складывает часы пребывания спутника в ячейках L-MLT.

    Args:
        orbit: подготовленная орбита SSC.
        point_mask: какие точки орбиты учитывать.
        lshell_range: число радиальных ячеек, индекс floor(L).
        mlt_bins: число секторов MLT.
    """

    hours = np.zeros((lshell_range, mlt_bins), dtype=float)
    if orbit.empty or not np.any(point_mask):
        return hours

    dwell = orbit_dwell_seconds(orbit)
    l_values = orbit["L"].to_numpy(dtype=float)
    mlt_values = compute_mlt(orbit["Longitude"])
    valid = (
        point_mask
        & np.isfinite(l_values)
        & np.isfinite(mlt_values)
        & (dwell > 0.0)
    )
    if not np.any(valid):
        return hours

    l_index = np.floor(l_values[valid]).astype(int)
    mlt_index = np.mod(np.floor(mlt_values[valid]).astype(int), mlt_bins)
    in_grid = (l_index >= 0) & (l_index < lshell_range)
    np.add.at(hours, (l_index[in_grid], mlt_index[in_grid]), dwell[valid][in_grid] / 3600.0)
    return hours


def availability_fraction_matrix(
    orbit: pd.DataFrame,
    periods: Sequence[Period],
    *,
    lshell_range: int = 16,
    mlt_bins: int = 24,
) -> np.ndarray:
    """
    Считает долю времени с данными в ячейках L-MLT.

    В числителе часы, которые спутник провёл в ячейке и имел данные источника.
    В знаменателе всё время спутника в этой ячейке по орбите SSC.

    Args:
        orbit: SSC с колонками Time, L, Longitude.
        periods: интервалы доступности источника.
        lshell_range: число радиальных ячеек, индекс floor(L).
        mlt_bins: число секторов MLT.

    Returns:
        Матрица доли размера lshell_range × mlt_bins, значения от 0 до 1.
        Ячейка без пребывания спутника помечена -1.
    """

    prepared = _prepare_orbit(orbit)
    fraction = np.full((lshell_range, mlt_bins), -1.0, dtype=float)
    if prepared.empty:
        return fraction

    satellite_hours = _accumulate_dwell_hours(
        prepared,
        np.ones(len(prepared), dtype=bool),
        lshell_range=lshell_range,
        mlt_bins=mlt_bins,
    )
    visited = satellite_hours > 0.0
    if not np.any(visited):
        return fraction

    available_hours = _accumulate_dwell_hours(
        prepared,
        period_mask(prepared["Time"], periods),
        lshell_range=lshell_range,
        mlt_bins=mlt_bins,
    )
    fraction[visited] = np.clip(available_hours[visited] / satellite_hours[visited], 0.0, 1.0)
    return fraction
