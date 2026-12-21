from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
from matplotlib.ticker import LogLocator, MultipleLocator, NullFormatter
import numpy as np
import pandas as pd

DEFAULT_H_THRESHOLD = 0.2
HIST_COLOR = "#F48849"
REFERENCE_COLOR = "#4c4c4c"
Q25_COLOR = "#1369b7"
MEDIAN_COLOR = "#b11b1b"
Q75_COLOR = "#2e8b57"
AE_BIN_COUNT = 24
SYMH_BIN_STEP = 3.0
SYMH_TICKS = (-80.0, -40.0, 0.0, 40.0)


def select_h_below_threshold(values: pd.Series, threshold: float) -> pd.Series:
    """
    Отбирает точки, где H не превышает порог.

    Args:
        values: значения H.
        threshold: верхняя граница H, включительно.
    """

    return values <= threshold


def _fraction_histogram(values: np.ndarray, bin_edges: np.ndarray) -> np.ndarray:
    """
    Считает долю точек в каждом бине.

    Args:
        values: конечные значения индекса.
        bin_edges: границы бинов.
    """

    counts, _ = np.histogram(values, bins=bin_edges)
    total = float(counts.sum())
    if total <= 0.0:
        return counts.astype(float)
    return counts.astype(float) / total


def _draw_index_panel(
    axis,
    *,
    selected_values: np.ndarray,
    reference_values: np.ndarray,
    bin_edges: np.ndarray,
    q25: float,
    median: float,
    q75: float,
    xlabel: str,
    title: str,
    value_digits: int,
) -> float:
    """
    Рисует выбранные события столбцами и все валидные измерения ступенькой.

    Args:
        axis: ось панели.
        selected_values: индекс в моменты малого H.
        reference_values: индекс всех валидных измерений.
        bin_edges: общие границы бинов.
        q25: первый квартиль индекса по всем валидным измерениям.
        median: медиана индекса по всем валидным измерениям.
        q75: третий квартиль индекса по всем валидным измерениям.
        xlabel: подпись горизонтальной оси.
        title: заголовок панели.
        value_digits: число знаков после запятой у подписей квартилей.

    Returns:
        Наибольшая доля среди выбранных и общих бинов.
    """

    selected_fractions = _fraction_histogram(selected_values, bin_edges)
    reference_fractions = _fraction_histogram(reference_values, bin_edges)
    centers = 0.5 * (bin_edges[:-1] + bin_edges[1:])
    widths = np.diff(bin_edges)
    axis.bar(
        centers,
        selected_fractions,
        width=widths * 0.92,
        color=HIST_COLOR,
        edgecolor="black",
        linewidth=0.4,
        zorder=2,
    )
    axis.stairs(
        reference_fractions,
        bin_edges,
        color=REFERENCE_COLOR,
        linewidth=1.5,
        zorder=3,
    )
    quartile_lines = (
        (q25, Q25_COLOR, "Q25"),
        (median, MEDIAN_COLOR, "Median"),
        (q75, Q75_COLOR, "Q75"),
    )
    for value, color, _label in quartile_lines:
        axis.axvline(
            value,
            color=color,
            linestyle="--",
            linewidth=1.4,
            zorder=4,
        )
    axis.set_xlabel(xlabel, size=12)
    axis.set_ylabel("Fraction", size=12)
    axis.set_title(title, size=12)
    axis.grid(alpha=0.35, which="both")
    peak = 0.0
    if selected_fractions.size:
        peak = max(peak, float(np.max(selected_fractions)))
    if reference_fractions.size:
        peak = max(peak, float(np.max(reference_fractions)))
    axis.legend(
        handles=[
            Patch(facecolor=HIST_COLOR, edgecolor="black", linewidth=0.4, label="Selected events"),
            Line2D([0], [0], color=REFERENCE_COLOR, linewidth=1.5, label="All valid samples"),
            Line2D(
                [0],
                [0],
                color=Q25_COLOR,
                linestyle="--",
                linewidth=1.4,
                label=f"Q25 = {q25:.{value_digits}f}",
            ),
            Line2D(
                [0],
                [0],
                color=MEDIAN_COLOR,
                linestyle="--",
                linewidth=1.4,
                label=f"Median = {median:.{value_digits}f}",
            ),
            Line2D(
                [0],
                [0],
                color=Q75_COLOR,
                linestyle="--",
                linewidth=1.4,
                label=f"Q75 = {q75:.{value_digits}f}",
            ),
        ],
        loc="upper left",
        fontsize=8,
        frameon=True,
        framealpha=0.92,
    )
    return peak


def plot_h_index_histograms(
    samples: pd.DataFrame,
    *,
    h_column: str,
    title_key: str,
    satellite_id: str,
    threshold: float = DEFAULT_H_THRESHOLD,
    output_path: str | Path | None = None,
    show: bool = True,
) -> Path:
    """
    Рисует гистограммы AE и SYM-H для моментов, где H не выше порога.

    Оранжевые столбцы — выбранные события. Серая ступенька — распределение
    всех валидных измерений.     Красная линия — медиана индекса за всё время.
    Синяя и зелёная линии — первый и третий квартили.
    Ось AE логарифмическая.

    Args:
        samples: таблица с колонками h_column, AE и SYMH.
        h_column: имя колонки H, например H_a.
        title_key: подпись компоненты, например Ha.
        satellite_id: имя спутника в заголовке.
        threshold: порог H; остаются точки с H не выше него.
        output_path: путь PNG. Если не задан, файл пишется как h_index_hist.png.
        show: показать окно графика.
    """

    required = (h_column, "AE", "SYMH")
    missing = [column for column in required if column not in samples.columns]
    if missing:
        raise KeyError(f"Required columns are missing: {missing}")

    work = samples.loc[:, list(required)].copy()
    for column in required:
        work[column] = pd.to_numeric(work[column], errors="coerce")
    work = work.dropna()
    selected = work.loc[select_h_below_threshold(work[h_column], threshold)]
    if selected.empty:
        raise ValueError(f"No AE or SYM-H data found where {h_column} <= {threshold:g}.")

    ae_selected = selected["AE"].to_numpy(dtype=float)
    ae_selected = ae_selected[ae_selected > 0.0]
    ae_all = work["AE"].to_numpy(dtype=float)
    ae_all = ae_all[ae_all > 0.0]
    if ae_selected.size == 0 or ae_all.size == 0:
        raise ValueError("No positive AE values found for logarithmic histogram.")

    symh_selected = selected["SYMH"].to_numpy(dtype=float)
    symh_all = work["SYMH"].to_numpy(dtype=float)
    ae_q25, ae_median, ae_q75 = (float(value) for value in np.quantile(ae_all, (0.25, 0.50, 0.75)))
    symh_q25, symh_median, symh_q75 = (float(value) for value in np.quantile(symh_all, (0.25, 0.50, 0.75)))

    ae_min = float(min(np.min(ae_selected), np.min(ae_all)))
    ae_max = float(max(np.max(ae_selected), np.max(ae_all)))
    ae_bins = np.logspace(np.log10(ae_min), np.log10(ae_max), AE_BIN_COUNT + 1)

    symh_min = float(np.floor(min(np.min(symh_selected), np.min(symh_all)) / 10.0) * 10.0)
    symh_max = float(np.ceil(max(np.max(symh_selected), np.max(symh_all)) / 10.0) * 10.0)
    if np.isclose(symh_min, symh_max):
        symh_max = symh_min + 10.0
    symh_bins = np.arange(symh_min, symh_max + SYMH_BIN_STEP, SYMH_BIN_STEP)

    fig, axes = plt.subplots(1, 2, figsize=(12.0, 4.8), layout="constrained")
    ae_peak = _draw_index_panel(
        axes[0],
        selected_values=ae_selected,
        reference_values=ae_all,
        bin_edges=ae_bins,
        q25=ae_q25,
        median=ae_median,
        q75=ae_q75,
        xlabel="AE (nT)",
        title="(a)  AE",
        value_digits=0,
    )
    axes[0].set_xscale("log")
    axes[0].set_xlim(ae_min, ae_max)
    axes[0].xaxis.set_major_locator(LogLocator(base=10.0))
    axes[0].xaxis.set_minor_locator(LogLocator(base=10.0, subs=np.arange(2.0, 10.0)))
    axes[0].xaxis.set_minor_formatter(NullFormatter())
    axes[0].set_ylim(0.0, ae_peak * 1.38 if ae_peak > 0.0 else 1.0)

    symh_peak = _draw_index_panel(
        axes[1],
        selected_values=symh_selected,
        reference_values=symh_all,
        bin_edges=symh_bins,
        q25=symh_q25,
        median=symh_median,
        q75=symh_q75,
        xlabel="SYM-H (nT)",
        title="(b)  SYM-H",
        value_digits=1,
    )
    axes[1].set_xlim(symh_min, symh_max)
    axes[1].set_xticks(SYMH_TICKS)
    axes[1].xaxis.set_minor_locator(MultipleLocator(10.0))
    axes[1].set_ylim(0.0, symh_peak * 1.38 if symh_peak > 0.0 else 1.0)

    fig.suptitle(
        f"{satellite_id} {title_key} ≤ {threshold:g}, R = 4–16 Re",
        size=14,
    )
    resolved_output = Path(output_path) if output_path is not None else Path("h_index_hist.png")
    if output_path is not None:
        resolved_output.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(resolved_output, dpi=300)

    if show:
        plt.show()
    else:
        plt.close(fig)
    return resolved_output
