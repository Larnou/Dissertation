from datetime import timedelta

import pandas as pd


def filter_datasets_by_min_duration(datasets: list[pd.DataFrame], min_minutes: float = 25.0) -> list[pd.DataFrame]:
    """
    Оставляет только таблицы, длительность которых не меньше порога.

    Args:
        datasets: список окон с колонкой Time.
        min_minutes: минимальная длительность окна в минутах.
    """

    min_delta = timedelta(minutes=min_minutes)
    filtered = []

    for df in datasets:
        if df.empty:
            continue
        duration = df["Time"].max() - df["Time"].min()
        if duration >= min_delta:
            filtered.append(df)

    return filtered
