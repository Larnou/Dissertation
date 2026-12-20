import numpy as np
import pandas as pd

from backend.src.log import get_logger, progress_bar

logger = get_logger()

class DFInterpolator:

    def __init__(self, dataframes: list[pd.DataFrame]):
        """
        Готовит таблицы один раз: время в UTC без пояса, без пустых меток.

        Args:
            dataframes: исходные ряды с колонкой Time.
        """

        self.dataframes = [self._prepare_dataframe(dataframe) for dataframe in dataframes]

    @classmethod
    def _prepare_dataframe(cls, dataframe: pd.DataFrame) -> pd.DataFrame:
        """
        Копирует таблицу и приводит Time к единому виду для нарезки окон.
        """

        working = dataframe.copy()
        working["Time"] = cls.to_utc_time(working["Time"])
        return working.dropna(subset=["Time"]).reset_index(drop=True)

    @staticmethod
    def to_utc_time(series: pd.Series) -> pd.Series:
        """
        Приводит datetime-колонку к UTC tz-naive для безопасных сравнений.
        """

        return pd.to_datetime(series, utc=True, errors="coerce").dt.tz_convert("UTC").dt.tz_localize(None)


    @staticmethod
    def normalize_overlap(overlap: tuple) -> tuple[pd.Timestamp, pd.Timestamp]:
        start = pd.to_datetime(overlap[0], utc=True, errors="coerce")
        end = pd.to_datetime(overlap[1], utc=True, errors="coerce")

        if pd.isna(start) or pd.isna(end):
            raise ValueError(f"Некорректный интервал overlap: {overlap!r}")
        return start.tz_convert("UTC").tz_localize(None), end.tz_convert("UTC").tz_localize(None)


    def slice_by_overlap(self, overlap):
        # Корректировка данных на период времени
        corrected_datasets = []
        overlap_start, overlap_end = self.normalize_overlap(overlap)

        # Ограничение по времени для каждого датасета
        for dataframe in self.dataframes:
            chunk = dataframe[
                (dataframe["Time"] >= overlap_start) & (dataframe["Time"] <= overlap_end)
            ].reset_index(drop=True)
            corrected_datasets.append(chunk)

        return corrected_datasets


    def build_time_axis(self, datasets: list[pd.DataFrame]) -> pd.DataFrame:
        time_key = "Time"
        # Получение столбцов со временем в каждом датафрейме
        time_series = [data[time_key] for data in datasets]

        # Объединение, сортировка и удаление повторяющихся значений
        axis = pd.DataFrame(pd.concat(time_series))
        axis = axis.sort_values(by=time_key, ascending=True).drop_duplicates(subset=[time_key])

        return axis


    def merge_on_time_axis(self, overlap) -> pd.DataFrame:
        """
        Склеивает срезы по Time. Если колонка уже есть, берётся первое вхождение.
        """

        sliced = self.slice_by_overlap(overlap)
        data = self.build_time_axis(sliced)

        for dataset in sliced:
            already_have = [column for column in dataset.columns if column != "Time" and column in data.columns]
            data = pd.merge(left=data, right=dataset.drop(columns=already_have), on="Time", how="left")

        return data




    @staticmethod
    def _unwrap_longitude(data: pd.DataFrame) -> pd.DataFrame:
        """
        Разворачивает долготу GSM, чтобы линейная интерполяция не пересекала разрез 0/360°.

        Результат может лежать вне [0, 360). NaN сохраняются.
        """

        if "Longitude" not in data.columns:
            return data

        result = data.copy()
        radians = np.deg2rad(result["Longitude"].to_numpy(dtype=np.float64))
        valid = np.isfinite(radians)
        if int(np.count_nonzero(valid)) >= 2:
            radians[valid] = np.unwrap(radians[valid])
        result["Longitude"] = np.rad2deg(radians)
        return result

    @staticmethod
    def update_longitude_and_mlt(data: pd.DataFrame) -> pd.DataFrame:
        """
        Сворачивает долготу в [0, 360) и заново считает MLT.

        MLT не интерполируется отдельно: иначе переход через полночь даёт полдень.
        """

        if "Longitude" not in data.columns:
            return data

        result = data.copy()
        longitude = result["Longitude"].to_numpy(dtype=np.float64)
        wrapped = np.mod(longitude, 360.0)
        result["Longitude"] = wrapped
        result["MLT"] = np.mod(wrapped + 180.0, 360.0) / 15.0
        return result


    def interpolate(self, overlap) -> pd.DataFrame:
        data = self.merge_on_time_axis(overlap=overlap)
        data = self._unwrap_longitude(data)
        if "MLT" in data.columns:
            data = data.drop(columns=["MLT"])

        # Интерполяция по времени: общая ось — объединение меток разных приборов.
        data = data.set_index("Time")
        data = data.interpolate(method="time", limit_area="inside")
        data = data.reset_index()

        return self.update_longitude_and_mlt(data).reset_index(drop=True)


    def interpolate_many(self, overlaps):
        # Обработка интерполяции датасетов в случае обработки нескольких промежутков одновременно
        data = []

        for overlap in progress_bar(overlaps, desc="[interpolate] интерполяция по интервалам доступности"):
            interpolated_data = self.interpolate(overlap=overlap)
            data.append(interpolated_data)

        return data
