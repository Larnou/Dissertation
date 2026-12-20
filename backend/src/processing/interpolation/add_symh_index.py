import pandas as pd


def interpolate_symh_index(
    *,
    available_data: pd.DataFrame,
    symh_data: pd.DataFrame,
    symh_column: str = "SYMH",
) -> pd.DataFrame:
    """
    Interpolates SYM-H values by available_data["Time"] without changing available_data rows.
    """

    _validate_columns(available_data, required_columns={"Time"}, dataframe_name="available_data")
    _validate_columns(symh_data, required_columns={"Time", symh_column}, dataframe_name="symh_data")

    result = available_data.copy()
    result["Time"] = _normalize_time(result["Time"])
    if result["Time"].isna().any():
        raise ValueError("available_data contains invalid Time values")
    if result.empty:
        result[symh_column] = pd.Series(dtype="float64")
        return result

    symh_working = symh_data.loc[:, ["Time", symh_column]].copy()
    symh_working["Time"] = _normalize_time(symh_working["Time"])
    symh_working[symh_column] = pd.to_numeric(symh_working[symh_column], errors="coerce")
    symh_working = symh_working.dropna(subset=["Time", symh_column]).sort_values("Time").drop_duplicates(subset=["Time"])

    time_start = result["Time"].min()
    time_end = result["Time"].max()
    # Соседние минутные отсчёты нужны, если край окна не совпадает с сеткой Kyoto.
    margin = pd.Timedelta(minutes=2)
    symh_working = symh_working[(symh_working["Time"] >= time_start - margin) & (symh_working["Time"] <= time_end + margin)]
    if symh_working.empty:
        raise ValueError(f"SYM-H data does not overlap available_data time range: {time_start} — {time_end}")

    interpolation_axis = pd.DataFrame(
        {
            "Time": pd.concat([result["Time"], symh_working["Time"]], ignore_index=True)
            .drop_duplicates()
            .sort_values()
            .reset_index(drop=True)
        }
    )
    interpolation_axis = interpolation_axis.merge(symh_working, on="Time", how="left").set_index("Time")
    interpolation_axis[symh_column] = interpolation_axis[symh_column].interpolate(method="time", limit_direction="both")

    result[symh_column] = interpolation_axis.reindex(result["Time"])[symh_column].to_numpy()
    return result


def _normalize_time(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True, errors="coerce").dt.tz_convert("UTC").dt.tz_localize(None)


def _validate_columns(dataframe: pd.DataFrame, *, required_columns: set[str], dataframe_name: str) -> None:
    missing_columns = sorted(required_columns.difference(dataframe.columns))
    if missing_columns:
        raise KeyError(f"{dataframe_name} does not contain required columns: {missing_columns}")
