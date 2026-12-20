import math

import numpy as np
import pandas as pd

from backend.src.log import progress_bar


class SatelliteMatrix:

    def __init__(self, satellite_dataframe: pd.DataFrame, for_instrument: str):
        self.satellite_dataframe = satellite_dataframe
        self.for_instrument = for_instrument
        self.lshell_range = 16
        self.radian_range = 24


    @staticmethod
    def get_time_diff(dataframe: pd.DataFrame) -> np.ndarray:
        """
        Длительность шага, отнесённая к началу каждого интервала.

        Сумма равна t_end - t_start. Первый интервал не дублируется.
        """

        count = len(dataframe)
        dwell = np.zeros(count, dtype=float)
        if count < 2:
            return dwell

        deltas = pd.to_datetime(dataframe["Time"]).diff().dt.total_seconds().to_numpy(dtype=float)
        dwell[:-1] = deltas[1:]
        return np.where(np.isfinite(dwell) & (dwell >= 0.0), dwell, 0.0)

    def _add_dwell(self, matrix: np.ndarray, longitude: float, l_value: float, dwell_seconds: float) -> None:
        if not np.isfinite(longitude) or not np.isfinite(l_value) or not np.isfinite(dwell_seconds):
            return

        mlt = ((float(longitude) + 180.0) % 360.0) / 15.0
        self._add_dwell_mlt(matrix, mlt, l_value, dwell_seconds)

    def _add_dwell_mlt(self, matrix: np.ndarray, mlt: float, l_value: float, dwell_seconds: float) -> None:
        if not np.isfinite(mlt) or not np.isfinite(l_value) or not np.isfinite(dwell_seconds):
            return

        mlt_index = math.floor(float(mlt)) % self.radian_range
        l_index = math.floor(float(l_value))
        if not (0 <= l_index < self.lshell_range):
            return
        matrix[l_index, mlt_index] += dwell_seconds

    def dwell_matrix_from_mlt(self, datasets: list[pd.DataFrame] | None = None) -> np.ndarray:
        """
        Считает время пребывания в ячейках L–MLT по колонкам Time, L и MLT.

        Args:
            datasets: непрерывные фрагменты ряда. Если не заданы, берётся вся таблица.

        Returns:
            Матрица 16×24 в часах. Пустая ячейка помечена −1.
        """

        dwell_matrix = np.zeros((self.lshell_range, self.radian_range), dtype=float)
        fragments = datasets if datasets is not None else [self.satellite_dataframe]
        for fragment in fragments:
            if fragment.empty or len(fragment) < 2:
                continue
            orbit = fragment.sort_values("Time").reset_index(drop=True)
            dwell_seconds = self.get_time_diff(orbit)
            l_values = orbit["L"].to_numpy(dtype=float)
            mlt_values = orbit["MLT"].to_numpy(dtype=float)
            valid = np.isfinite(l_values) & np.isfinite(mlt_values) & np.isfinite(dwell_seconds) & (dwell_seconds > 0.0)
            if not np.any(valid):
                continue
            l_index = np.floor(l_values[valid]).astype(int)
            mlt_index = np.mod(np.floor(mlt_values[valid]).astype(int), self.radian_range)
            in_grid = (l_index >= 0) & (l_index < self.lshell_range)
            np.add.at(dwell_matrix, (l_index[in_grid], mlt_index[in_grid]), dwell_seconds[valid][in_grid])

        dwell_matrix = dwell_matrix / 3600.0
        dwell_matrix[dwell_matrix == 0] = -1.0
        return dwell_matrix

    def get_availability_matrix(self, periods: list, corrector = True):
        # Создаём матрицу для заполнения
        availability_matrix = np.zeros((self.lshell_range, self.radian_range), dtype=float)

        # Обход по каждой паре start-end в periods
        for period in progress_bar(
            periods,
            desc=f"[matrix] обработка периодов доступности ({self.for_instrument})",
        ):
            start = period[0]
            end = period[1]

            time_column = self.satellite_dataframe['Time']
            time_range = (time_column >= start) & (time_column <= end)
            availability_data = (
                self.satellite_dataframe.loc[time_range]
                .sort_values("Time")
                .reset_index(drop=True)
            )

            satellite_time_diff = self.get_time_diff(availability_data)

            for i in range(len(availability_data)):
                self._add_dwell(
                    availability_matrix,
                    availability_data["Longitude"].iloc[i],
                    availability_data["L"].iloc[i],
                    satellite_time_diff[i],
                )



        # перевод полученного времени в часы
        availability_matrix = np.array(availability_matrix)
        availability_matrix = (availability_matrix / 3600).astype(float)

        # Нормализация для отображения графиков
        if corrector:
            availability_matrix[availability_matrix == 0] = -1

        return availability_matrix


    def get_relative_availability_matrix(self, periods, satellite_matrix: np.array):
        availability_matrix = self.get_availability_matrix(periods, False)

        # Получение относительной матрицы доступности данных
        with np.errstate(divide='ignore', invalid='ignore'):
            relative_matrix = availability_matrix / satellite_matrix

        # Замена inf/nan на 0 (опционально)
        relative_matrix = np.nan_to_num(relative_matrix, nan=0.0, posinf=0.0, neginf=0.0)
        relative_matrix[relative_matrix == 0] = -1

        return relative_matrix



    def get_satellite_matrix(self):

        # создание матрицы нужной размерности под полярный график
        satellite_matrix = np.zeros((self.lshell_range, self.radian_range), dtype=float)
        orbit = self.satellite_dataframe.sort_values("Time").reset_index(drop=True)
        satellite_time_diff = self.get_time_diff(orbit)

        for i in progress_bar(
            range(len(orbit)),
            desc="[matrix] подсчёт матрицы орбитального времени",
        ):
            self._add_dwell(
                satellite_matrix,
                orbit["Longitude"].iloc[i],
                orbit["L"].iloc[i],
                satellite_time_diff[i],
            )


        # перевод полученного времени в часы
        satellite_matrix = np.array(satellite_matrix)
        satellite_matrix = (satellite_matrix / 3600).astype(float)
        satellite_matrix[satellite_matrix == 0] = -1

        return satellite_matrix
