import numpy as np
import pandas as pd


def centered_time_mean(time: pd.Series, values: np.ndarray, window_seconds: float) -> np.ndarray:
    """
    Центрированное среднее по времени.

    В окно точки t входят отсчёты из отрезка [t − T/2, t + T/2].
    Точки, у которых ряд не покрывает обе половины окна, равны nan.
    Пропуски внутри окна в среднее не входят.

    Args:
        time: метки времени, по возрастанию, той же длины, что values.
        values: усредняемый ряд.
        window_seconds: полная ширина окна, секунды.

    Returns:
        Среднее той же длины. Края без полного окна — nan.
    """

    index = pd.DatetimeIndex(pd.to_datetime(time, utc=True))
    samples = np.asarray(values, dtype=np.float64)
    if len(index) != len(samples):
        raise ValueError("Длины time и values должны совпадать.")
    if len(samples) == 0:
        return np.zeros(0, dtype=np.float64)

    stamps = index.as_unit("ns").asi8
    half = np.int64(round(float(window_seconds) * 1e9 / 2.0))
    finite = np.isfinite(samples)
    cumulative = np.cumsum(np.where(finite, samples, 0.0))
    counts = np.cumsum(finite.astype(np.int64))
    cumulative = np.concatenate((np.array([0.0]), cumulative))
    counts = np.concatenate((np.array([0], dtype=np.int64), counts))

    left = np.searchsorted(stamps, stamps - half, side="left")
    right = np.searchsorted(stamps, stamps + half, side="right")
    covered = counts[right] - counts[left]
    total = cumulative[right] - cumulative[left]

    output = np.full(len(samples), np.nan, dtype=np.float64)
    complete = (stamps >= stamps[0] + half) & (stamps <= stamps[-1] - half) & (covered > 0)
    output[complete] = total[complete] / covered[complete]
    return output
