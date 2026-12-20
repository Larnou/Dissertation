import pandas as pd

# OMNI_HRO_1MIN идёт с шагом 1 минута. Короткая дыра — внутренний ряд пропусков
# не длиннее этого порога; более длинные дыры остаются пустыми.
OMNI_MAX_HOLE_MINUTES = 5


def interpolate_omn_dataset(
    *,
    omn_data: pd.DataFrame,
    max_hole_minutes: int = OMNI_MAX_HOLE_MINUTES,
) -> pd.DataFrame:
    """
    Заполняет только короткие внутренние дыры FP и Bz_GSM линейно по времени.

    Сырой ряд не меняет смысл длинных пропусков: дыра длиннее порога остаётся NaN.
    Края ряда не экстраполируются.

    Args:
        omn_data: таблица OMNI с колонками Time, FP, Bz_GSM.
        max_hole_minutes: максимальная длина внутренней дыры в минутах.

    Returns:
        Таблица того же состава, где короткие дыры FP и Bz_GSM закрыты.
    """

    working = omn_data.copy()
    working["Time"] = pd.to_datetime(working["Time"], utc=True, errors="coerce")
    working = working.dropna(subset=["Time"]).sort_values("Time").drop_duplicates(subset=["Time"]).reset_index(drop=True)

    for col in ("FP", "Bz_GSM"):
        working[col] = pd.to_numeric(working[col], errors="coerce")

    indexed = working.set_index("Time")
    for col in ("FP", "Bz_GSM"):
        indexed[col] = _fill_short_internal_holes(indexed[col], max_hole_minutes=max_hole_minutes)

    return indexed.reset_index()


def _fill_short_internal_holes(series: pd.Series, *, max_hole_minutes: int) -> pd.Series:
    """
    Подставляет интерполированные значения только в короткие внутренние дыры.

    Args:
        series: ряд с DatetimeIndex.
        max_hole_minutes: максимальное число подряд идущих пропусков.
    """

    if max_hole_minutes < 1:
        raise ValueError("max_hole_minutes должен быть >= 1")

    values = series.copy()
    missing = values.isna()
    if not bool(missing.any()):
        return values

    interpolated = values.interpolate(method="time", limit_area="inside")
    run_id = missing.ne(missing.shift(fill_value=False)).cumsum()
    run_length = missing.groupby(run_id).transform("sum")
    fill_mask = missing & (run_length <= max_hole_minutes) & interpolated.notna()
    values.loc[fill_mask] = interpolated.loc[fill_mask]
    return values
