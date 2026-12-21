from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.ticker import AutoMinorLocator, MultipleLocator

SECTORS: tuple[tuple[str, tuple[int, int]], ...] = (
    ("Morning", (3, 9)),
    ("Day", (9, 15)),
    ("Evening", (15, 21)),
    ("Night", (21, 3)),
)
QUARTILE_STYLES = (
    (0.25, "#1369b7", "Q25"),
    (0.50, "#3fb60c", "Median"),
    (0.75, "#b11b1b", "Q75"),
)


def sector_values(
    raw_long: pd.DataFrame,
    *,
    l_min: int,
    l_max: int,
    mlt_range: tuple[int, int],
) -> np.ndarray:
    """
    Берёт все значения компоненты в секторе MLT и диапазоне L.

    Args:
        raw_long: long-таблица с колонками L_bin, MLT_bin, value.
        l_min: нижняя граница L, включительно.
        l_max: верхняя граница L, исключительно.
        mlt_range: полуинтервал MLT; если начало больше конца, сектор идёт через полночь.
    """

    mlt_start, mlt_end = mlt_range
    filtered = raw_long[(raw_long["L_bin"] >= l_min) & (raw_long["L_bin"] < l_max)]
    if mlt_start > mlt_end:
        filtered = filtered[(filtered["MLT_bin"] >= mlt_start) | (filtered["MLT_bin"] < mlt_end)]
    else:
        filtered = filtered[(filtered["MLT_bin"] >= mlt_start) & (filtered["MLT_bin"] < mlt_end)]
    values = filtered["value"].to_numpy(dtype=float)
    return values[np.isfinite(values)]


def plot_component_sector_histograms(
    raw_long: pd.DataFrame,
    *,
    title_key: str,
    satellite_id: str = "THEMIS-A",
    output_path: str | Path | None = None,
    show: bool = True,
    l_min: int = 4,
    l_max: int = 16,
    x_min: float = 0.0,
    x_max: float = 2.0,
    bin_step: float = 0.05,
    major_tick: float = 0.25,
    legend_loc: str = "upper right",
    quartile_digits: int = 2,
) -> Path:
    """
    Рисует гистограммы всех значений компоненты по секторам магнитосферы.

    На каждой панели отмечены квартили Q25, медиана и Q75.

    Args:
        raw_long: long-таблица одной компоненты.
        title_key: имя компоненты на рисунке, например Ha.
        satellite_id: имя спутника в заголовке.
        output_path: путь PNG. Если не задан, файл пишется как histogram.png.
        show: показать окно графика.
        l_min: нижняя граница L, включительно.
        l_max: верхняя граница L, исключительно.
        x_min: нижняя граница оси значений.
        x_max: верхняя граница оси значений.
        bin_step: ширина бина гистограммы.
        major_tick: шаг основных делений оси значений.
        legend_loc: положение легенды на панели.
        quartile_digits: число знаков после запятой у подписей квартилей.
    """

    bins_count = max(1, int(round((x_max - x_min) / bin_step)))
    hist_bins = np.linspace(x_min, x_max, bins_count + 1)
    fig, axes = plt.subplots(2, 2, figsize=(12.0, 8.4), layout="constrained")
    for axis, (sector_name, mlt_range) in zip(axes.ravel(), SECTORS, strict=True):
        values = sector_values(raw_long, l_min=l_min, l_max=l_max, mlt_range=mlt_range)
        counts, _, _ = axis.hist(values, bins=hist_bins, color="#F48849", edgecolor="black", linewidth=0.4)
        line_top = float(np.max(counts)) if np.size(counts) else 0.0
        if values.size:
            for quantile, color, label in QUARTILE_STYLES:
                quartile_value = float(np.quantile(values, quantile))
                axis.vlines(
                    quartile_value,
                    0.0,
                    line_top,
                    color=color,
                    linewidth=1.8,
                    linestyle="--",
                    label=f"{label} = {quartile_value:.{quartile_digits}f}",
                )
        axis.set_xlim(x_min, x_max)
        axis.xaxis.set_major_locator(MultipleLocator(major_tick))
        axis.xaxis.set_minor_locator(AutoMinorLocator(5))
        axis.set_xlabel(title_key, size=12)
        axis.set_ylabel("Counts", size=12)
        axis.set_title(f"{sector_name}  MLT {mlt_range[0]:02d}–{mlt_range[1]:02d} h", size=12)
        axis.yaxis.set_minor_locator(AutoMinorLocator(2))
        axis.grid(alpha=0.35, which="major")
        axis.legend(fontsize=10, loc=legend_loc)
        _, ymax = axis.get_ylim()
        axis.set_ylim(0.0, ymax * 1.22)

    fig.suptitle(f"{satellite_id} {title_key} by magnetosphere sector, R = {l_min}–{l_max} Re", size=14)
    resolved_output = Path(output_path) if output_path is not None else Path("histogram.png")
    if output_path is not None:
        resolved_output.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(resolved_output, dpi=300)

    if show:
        plt.show()
    else:
        plt.close(fig)
    return resolved_output
