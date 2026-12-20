from dataclasses import dataclass

import numpy as np
import pandas as pd

from backend.src.config import WindowFilterConfig
from backend.src.processing.utils.centered_time_mean import centered_time_mean


@dataclass(frozen=True, slots=True)
class DataFiltration:
    """
    Двухступенчатая фильтрация E/V через скользящие средние.

    В `WindowFilterConfig` поля — длительности периода колебаний в секундах:
    `low_pass` — длинный период (широкое окно, первая ветвь: вычитание сглаженного),
    `high_pass` — короткий период (узкое окно, вторая ветвь: сглаживание остатка).
    Окно — центрированное среднее по Time, а не по числу строк.
    """

    config: WindowFilterConfig

    FILTER_COLUMNS: tuple[str, ...] = (
        "GSM_Ex",
        "GSM_Ey",
        "GSM_Ez",
        "GSM_Vix",
        "GSM_Viy",
        "GSM_Viz",
    )
    REQUIRED_META_COLUMNS: tuple[str, ...] = (
        "Time",
        "GSM_Bx",
        "GSM_By",
        "GSM_Bz",
        "GSM_X",
        "GSM_Y",
        "GSM_Z",
        "density",
        "beta",
    )
    WIDTH_MODIFIER: float = 0.20

    def _centered_time_mean(self, time: pd.Series, values: np.ndarray, window_seconds: float) -> np.ndarray:
        """
        Центрированное среднее по Time. См. centered_time_mean.
        """

        return centered_time_mean(time, values, window_seconds)

    def _apply(self, data: pd.DataFrame, window_seconds: float, detrend: bool) -> pd.DataFrame:
        """
        Копирует все колонки окна и заменяет E и V отфильтрованными рядами.

        Остальные поля available_data (L, r, beta, индексы) не отбрасываются:
        они нужны следующим этапам и склейке prepared_data.
        """

        filtered = data.copy()
        for column in self.FILTER_COLUMNS:
            smoothed = self._centered_time_mean(data["Time"], data[column].to_numpy(dtype=float), window_seconds)
            source = data[column].to_numpy(dtype=float)
            filtered[column] = source - smoothed if detrend else smoothed

        return filtered

    @staticmethod
    def _drop_incomplete(data: pd.DataFrame, columns: tuple[str, ...]) -> pd.DataFrame:
        finite = np.ones(len(data), dtype=bool)
        for column in columns:
            finite &= np.isfinite(data[column].to_numpy(dtype=float))
        return data.loc[finite].reset_index(drop=True)

    def window_filter(self, data: pd.DataFrame) -> pd.DataFrame:
        """
        Полосовой фильтр E и V на одном непрерывном окне.

        Сначала из ряда вычитается широкое среднее (`low_pass`), затем остаток
        сглаживается узким окном (`high_pass`). Края без полного окна отбрасываются.
        """

        if data.empty:
            return data.copy()

        required_columns = set(self.REQUIRED_META_COLUMNS).union(self.FILTER_COLUMNS)
        missing = required_columns.difference(data.columns)
        if missing:
            missing_sorted = ", ".join(sorted(missing))
            raise ValueError(f"Для фильтрации не хватает колонок: {missing_sorted}")

        working = data.copy()
        working["Time"] = pd.to_datetime(working["Time"], utc=True, errors="coerce").dt.tz_convert("UTC").dt.tz_localize(None)
        working = working.dropna(subset=["Time"]).sort_values("Time").reset_index(drop=True)
        if working.empty:
            return working

        wide_seconds = float(self.config.low_pass) * (1.0 + self.WIDTH_MODIFIER)
        narrow_seconds = float(self.config.high_pass) * (1.0 - self.WIDTH_MODIFIER)

        wide_filtered = self._apply(working, wide_seconds, detrend=True)
        wide_cut = self._drop_incomplete(wide_filtered, self.FILTER_COLUMNS)
        if wide_cut.empty:
            return wide_cut

        narrow_filtered = self._apply(wide_cut, narrow_seconds, detrend=False)
        return self._drop_incomplete(narrow_filtered, self.FILTER_COLUMNS)
