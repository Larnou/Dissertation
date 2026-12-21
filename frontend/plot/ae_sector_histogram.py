from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.ticker import AutoMinorLocator, MultipleLocator
import numpy as np
import pandas as pd

DEFAULT_AE_MIN = 200.0
DEFAULT_AE_MAX = 400.0
HIST_COLOR = "#F48849"
SECTORS: tuple[tuple[str, tuple[int, int]], ...] = (
    ("Morning", (3, 9)),
    ("Evening", (15, 21)),
)
QUARTILE_STYLES = (
    (0.25, "#1369b7", "Q25"),
    (0.50, "#3fb60c", "Median"),
    (0.75, "#b11b1b", "Q75"),
)


def select_ae_window(values: pd.Series, *, ae_min: float, ae_max: float) -> pd.Series:
    """
    Отбирает точки, где AE лежит в заданном окне.

    Args:
        values: индекс AE, нТл.
        ae_min: нижняя граница AE, включительно.
        ae_max: верхняя граница AE, включительно.
    """

    return (values >= ae_min) & (values <= ae_max)


def sector_mask(mlt_bins: pd.Series, mlt_range: tuple[int, int]) -> pd.Series:
    """
    Отбирает часы MLT внутри сектора.

    Args:
        mlt_bins: номер часа MLT.
        mlt_range: полуинтервал MLT; если начало больше конца, сектор идёт через полночь.
    """

    mlt_start, mlt_end = mlt_range
    if mlt_start > mlt_end:
        return (mlt_bins >= mlt_start) | (mlt_bins < mlt_end)
    return (mlt_bins >= mlt_start) & (mlt_bins < mlt_end)


def plot_ae_sector_histograms(
    samples: pd.DataFrame,
    *,
    value_column: str,
    title_key: str,
    satellite_id: str,
    ae_min: float = DEFAULT_AE_MIN,
    ae_max: float = DEFAULT_AE_MAX,
    x_min: float,
    x_max: float,
    bin_step: float,
    major_tick: float,
    legend_loc: str,
    quartile_digits: int,
    output_path: str | Path | None = None,
    show: bool = True,
) -> Path:
    """
    Рисует гистограммы H или G в утреннем и вечернем секторах при заданном AE.

    Args:
        samples: таблица с MLT_bin, AE и колонкой компоненты.
        value_column: имя колонки, например H_a.
        title_key: подпись компоненты, например Ha.
        satellite_id: имя спутника в заголовке.
        ae_min: нижняя граница AE, нТл.
        ae_max: верхняя граница AE, нТл.
        x_min: нижняя граница оси значений.
        x_max: верхняя граница оси значений.
        bin_step: ширина бина.
        major_tick: шаг основных делений оси значений.
        legend_loc: положение легенды.
        quartile_digits: число знаков у подписей квартилей.
        output_path: путь PNG. Если не задан, файл пишется как ae_sector_hist.png.
        show: показать окно графика.
    """

    required = ("MLT_bin", "AE", value_column)
    missing = [column for column in required if column not in samples.columns]
    if missing:
        raise KeyError(f"Required columns are missing: {missing}")
    if ae_max < ae_min:
        raise ValueError("ae_max must be greater than or equal to ae_min.")

    work = samples.loc[:, list(required)].copy()
    for column in required:
        work[column] = pd.to_numeric(work[column], errors="coerce")
    work = work.dropna()
    selected = work.loc[select_ae_window(work["AE"], ae_min=ae_min, ae_max=ae_max)]
    if selected.empty:
        raise ValueError(f"No data found where AE is inside [{ae_min:g}, {ae_max:g}].")

    bins_count = max(1, int(round((x_max - x_min) / bin_step)))
    hist_bins = np.linspace(x_min, x_max, bins_count + 1)
    fig, axes = plt.subplots(1, 2, figsize=(12.0, 4.8), layout="constrained", sharey=True)
    panel_tags = ("(a)", "(b)")
    for axis, tag, (sector_name, mlt_range) in zip(axes, panel_tags, SECTORS, strict=True):
        values = selected.loc[sector_mask(selected["MLT_bin"], mlt_range), value_column].to_numpy(dtype=float)
        values = values[np.isfinite(values)]
        weights = np.full(values.size, 1.0 / values.size) if values.size else None
        counts, _, _ = axis.hist(
            values,
            bins=hist_bins,
            weights=weights,
            color=HIST_COLOR,
            edgecolor="black",
            linewidth=0.4,
        )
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
        axis.set_ylabel("Fraction", size=12)
        axis.set_title(f"{tag}  {sector_name}  MLT {mlt_range[0]:02d}–{mlt_range[1]:02d} h", size=12)
        axis.yaxis.set_minor_locator(AutoMinorLocator(2))
        axis.grid(alpha=0.35, which="major")
        axis.legend(fontsize=9, loc=legend_loc)
        _, ymax = axis.get_ylim()
        axis.set_ylim(0.0, ymax * 1.22)

    fig.suptitle(
        f"{satellite_id} {title_key}, AE {ae_min:g}–{ae_max:g} nT, R = 4–16 Re",
        size=14,
    )
    resolved_output = Path(output_path) if output_path is not None else Path("ae_sector_hist.png")
    if output_path is not None:
        resolved_output.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(resolved_output, dpi=300)

    if show:
        plt.show()
    else:
        plt.close(fig)
    return resolved_output
