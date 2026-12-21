from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.colors import Normalize
from matplotlib.patches import Patch
import numpy as np
import pandas as pd

from frontend.plot.satellite_plot import MISSING_CELL_COLOR, SatellitePlot

LOW_H = 0.2
HIGH_H = 1.5
EXCLUDE_H_MIN = 0.7
EXCLUDE_H_MAX = 1.3
EMPTY_CELL = -1.0
HIST_ABOVE_COLOR = "#F48849"
HIST_BELOW_COLOR = "#4C78A8"
REFERENCE_COLOR = "#c4c4c4"
REFERENCE_EDGE_COLOR = "#7a7a7a"
POLAR_CMAP = "turbo"


def select_h_mask(values: pd.Series, *, mode: str) -> pd.Series:
    """
    Отбирает точки с малым или большим H.

    Args:
        values: значения H.
        mode: ``low`` — H < 0.2, ``high`` — H > 1.5.
    """

    if mode == "low":
        return values < LOW_H
    if mode == "high":
        return values > HIGH_H
    raise ValueError("mode must be 'low' or 'high'.")


def select_h_wing(
    values: pd.Series,
    *,
    h_min: float,
    h_max: float,
    mode: str,
) -> pd.Series:
    """
    Отбирает точки вне исключённой полосы H.

    Args:
        values: значения H.
        h_min: верхняя граница нижнего крыла, включительно.
        h_max: нижняя граница верхнего крыла, включительно.
        mode: ``low`` — H ≤ h_min, ``high`` — H ≥ h_max.
    """

    if h_max < h_min:
        raise ValueError("h_max must be greater than or equal to h_min.")
    if mode == "low":
        return values <= h_min
    if mode == "high":
        return values >= h_max
    raise ValueError("mode must be 'low' or 'high'.")


def mlt_fraction(mlt_bins: pd.Series) -> np.ndarray:
    """
    Считает долю точек в каждом часе MLT.

    Args:
        mlt_bins: номер часа MLT от 0 до 23.
    """

    counts = np.bincount(mlt_bins.to_numpy(dtype=int), minlength=24).astype(float)
    total = float(counts.sum())
    if total <= 0.0:
        return counts
    return counts / total


def occurrence_matrix(
    samples: pd.DataFrame,
    selected: pd.Series,
    *,
    l_bins: int = 16,
    mlt_bins: int = 24,
) -> np.ndarray:
    """
    Строит долю отобранных точек в ячейках L–MLT.

    Args:
        samples: таблица с L_bin и MLT_bin.
        selected: маска отобранных точек той же длины.
        l_bins: число радиальных ячеек.
        mlt_bins: число ячеек MLT.
    """

    matrix = np.full((l_bins, mlt_bins), EMPTY_CELL, dtype=float)
    grouped = samples.loc[:, ["L_bin", "MLT_bin"]].copy()
    grouped["selected"] = selected.to_numpy(dtype=bool)
    stats = grouped.groupby(["L_bin", "MLT_bin"], as_index=False)["selected"].agg(["sum", "count"])
    for row in stats.itertuples(index=False):
        l_bin = int(row.L_bin)
        mlt_bin = int(row.MLT_bin)
        if 0 <= l_bin < l_bins and 0 <= mlt_bin < mlt_bins and int(row.count) > 0:
            matrix[l_bin, mlt_bin] = float(row.sum) / float(row.count)
    return matrix


def plot_h_range_mlt_histograms(
    samples: pd.DataFrame,
    *,
    h_column: str,
    title_key: str,
    satellite_id: str,
    output_path: str | Path | None = None,
    show: bool = True,
    low_mask: pd.Series | None = None,
    high_mask: pd.Series | None = None,
    low_label: str | None = None,
    high_label: str | None = None,
) -> Path:
    """
    Рисует гистограммы MLT для малого и большого H.

    Серый столбец показывает долю всех валидных измерений.
    Оранжевый сегмент — избыток выбранной области над этой долей,
    синий — дефицит до неё.

    Args:
        samples: таблица с колонками h_column и MLT_bin.
        h_column: имя колонки H, например H_a.
        title_key: подпись компоненты, например Ha.
        satellite_id: имя спутника в заголовке.
        output_path: путь PNG. Если не задан, файл пишется как h_range_hist.png.
        show: показать окно графика.
        low_mask: маска нижней области H. Если не задана, берётся H < 0.2.
        high_mask: маска верхней области H. Если не задана, берётся H > 1.5.
        low_label: подпись левой панели.
        high_label: подпись правой панели.
    """

    reference = mlt_fraction(samples["MLT_bin"])
    fig, axes = plt.subplots(1, 2, figsize=(12.0, 4.8), layout="constrained", sharey=True)
    cases = (
        (
            low_mask if low_mask is not None else select_h_mask(samples[h_column], mode="low"),
            low_label if low_label is not None else f"(a)  {title_key} < {LOW_H:g}",
        ),
        (
            high_mask if high_mask is not None else select_h_mask(samples[h_column], mode="high"),
            high_label if high_label is not None else f"(b)  {title_key} > {HIGH_H:g}",
        ),
    )
    mlt_centers = np.arange(24) + 0.5
    mlt_ticks = np.arange(0, 25, 3)
    legend_handles = [
        Patch(facecolor=HIST_ABOVE_COLOR, edgecolor="black", linewidth=0.4, label="Overrepresented"),
        Patch(facecolor=HIST_BELOW_COLOR, edgecolor="black", linewidth=0.4, label="Underrepresented"),
        Patch(facecolor=REFERENCE_COLOR, edgecolor=REFERENCE_EDGE_COLOR, linewidth=0.4, label="All valid samples"),
    ]
    for axis, (mask, label) in zip(axes, cases, strict=True):
        selected = samples.loc[mask]
        fractions = mlt_fraction(selected["MLT_bin"])
        axis.bar(
            mlt_centers,
            reference,
            width=0.9,
            color=REFERENCE_COLOR,
            edgecolor=REFERENCE_EDGE_COLOR,
            linewidth=0.4,
        )
        axis.bar(
            mlt_centers,
            np.maximum(fractions - reference, 0.0),
            width=0.9,
            bottom=reference,
            color=HIST_ABOVE_COLOR,
            edgecolor="black",
            linewidth=0.4,
        )
        axis.bar(
            mlt_centers,
            np.maximum(reference - fractions, 0.0),
            width=0.9,
            bottom=fractions,
            color=HIST_BELOW_COLOR,
            edgecolor="black",
            linewidth=0.4,
        )
        axis.set_xlim(0.0, 24.0)
        axis.set_xticks(mlt_ticks)
        axis.set_xlabel("MLT (h)", size=12)
        axis.set_ylabel("Fraction", size=12)
        axis.set_title(label, size=12)
        axis.grid(alpha=0.35)
        axis.legend(handles=legend_handles, fontsize=9, loc="upper right")

    fig.suptitle(f"{satellite_id} {title_key} MLT distribution, R = 4–16 Re", size=14)
    resolved_output = Path(output_path) if output_path is not None else Path("h_range_hist.png")
    if output_path is not None:
        resolved_output.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(resolved_output, dpi=300)

    if show:
        plt.show()
    else:
        plt.close(fig)
    return resolved_output


def plot_h_range_polar_comparison(
    low_matrix: np.ndarray,
    high_matrix: np.ndarray,
    *,
    title_key: str,
    satellite_id: str,
    output_path: str | Path | None = None,
    show: bool = True,
    vmax: float = 1.0,
    low_label: str | None = None,
    high_label: str | None = None,
) -> Path:
    """
    Рисует полярные карты доли малого и большого H.

    Args:
        low_matrix: доля точек с H < 0.2 в ячейках L–MLT.
        high_matrix: доля точек с H > 1.5 в ячейках L–MLT.
        title_key: подпись компоненты, например Ha.
        satellite_id: имя спутника в заголовке.
        output_path: путь PNG. Если не задан, файл пишется как h_range_polar.png.
        show: показать окно графика.
        vmax: верхняя граница цветовой шкалы.
        low_label: подпись левой панели.
        high_label: подпись правой панели.
    """

    plotter = SatellitePlot(min_lshell=4)
    fig, axes = plt.subplots(1, 2, figsize=(12.2, 6.6), subplot_kw={"polar": True})
    max_lshell = 16
    radial_bins = max_lshell - plotter.min_lshell
    radius = np.linspace(plotter.min_lshell, max_lshell, radial_bins + 1)
    theta = np.linspace(0, 2 * np.pi, plotter.mlt_bins + 1)
    ticks = np.linspace(0.0, vmax, 6)
    bins = (len(ticks) - 1) * 3
    norm = Normalize(0.0, vmax)
    panels = (
        (low_label if low_label is not None else f"(a)  {title_key} < {LOW_H:g}", low_matrix),
        (high_label if high_label is not None else f"(b)  {title_key} > {HIGH_H:g}", high_matrix),
    )
    color_mesh = None
    for axis, (panel_title, matrix) in zip(axes, panels, strict=True):
        clipped = np.asarray(matrix, dtype=float)[plotter.min_lshell:max_lshell]
        color_mesh = plotter._build_mesh(
            fig,
            axis,
            clipped,
            theta,
            radius,
            ticks,
            bins,
            "",
            max_lshell,
            panel_title=panel_title,
            norm=norm,
            cmap_name=POLAR_CMAP,
            draw_colorbar=False,
            annotate_scale=True,
            compact_labels=True,
        )

    fig.subplots_adjust(left=0.04, right=0.84, top=0.88, bottom=0.16, wspace=0.38)
    if color_mesh is not None:
        colorbar_axis = fig.add_axes([0.878, 0.24, 0.016, 0.56])
        colorbar = fig.colorbar(color_mesh, cax=colorbar_axis)
        colorbar.set_ticks(ticks)
        colorbar.set_label("Fraction", rotation=270, labelpad=14, size=11)
        colorbar.ax.tick_params(labelsize=10)
    fig.legend(
        handles=[
            Patch(
                facecolor=MISSING_CELL_COLOR,
                edgecolor="none",
                alpha=1.0,
                label="No data",
            )
        ],
        loc="lower left",
        bbox_to_anchor=(0.848, 0.085),
        frameon=False,
        fontsize=9,
        handlelength=1.2,
        handleheight=0.9,
        borderaxespad=0.0,
    )
    fig.suptitle(f"{satellite_id} {title_key} occurrence, R = 4–16 Re", size=13)

    resolved_output = Path(output_path) if output_path is not None else Path("h_range_polar.png")
    if output_path is not None:
        resolved_output.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(resolved_output, dpi=300, bbox_inches="tight", pad_inches=0.08)

    if show and plotter._can_show_interactive():
        plt.show(block=True)
    else:
        plt.close(fig)
    return resolved_output


def plot_h_exclusion_histogram(
    samples: pd.DataFrame,
    *,
    h_column: str,
    title_key: str,
    satellite_id: str,
    h_min: float = EXCLUDE_H_MIN,
    h_max: float = EXCLUDE_H_MAX,
    output_path: str | Path | None = None,
    show: bool = True,
) -> Path:
    """
    Рисует гистограмму H с исключённой средней полосой.

    Нижнее крыло — H ≤ h_min, верхнее — H ≥ h_max.
    Полоса h_min < H < h_max закрашена отдельно и в дальнейший отбор не входит.

    Args:
        samples: таблица с колонкой h_column.
        h_column: имя колонки H, например H_a.
        title_key: подпись компоненты, например Ha.
        satellite_id: имя спутника в заголовке.
        h_min: верхняя граница нижнего крыла.
        h_max: нижняя граница верхнего крыла.
        output_path: путь PNG. Если не задан, файл пишется как h_exclude_hist.png.
        show: показать окно графика.
    """

    if h_column not in samples.columns:
        raise KeyError(f"Required column is missing: {h_column}")
    if h_max < h_min:
        raise ValueError("h_max must be greater than or equal to h_min.")

    values = pd.to_numeric(samples[h_column], errors="coerce").dropna().to_numpy(dtype=float)
    if values.size == 0:
        raise ValueError(f"No {h_column} data found for histogram.")

    low_values = values[values <= h_min]
    excluded_values = values[(values > h_min) & (values < h_max)]
    high_values = values[values >= h_max]
    hist_bins = np.linspace(0.0, 2.0, 41)
    total = float(values.size)

    fig, axis = plt.subplots(figsize=(8.6, 4.8), layout="constrained")
    axis.hist(
        low_values,
        bins=hist_bins,
        weights=np.full(low_values.size, 1.0 / total) if low_values.size else None,
        color=HIST_ABOVE_COLOR,
        edgecolor="black",
        linewidth=0.4,
        label=f"{title_key} ≤ {h_min:g}",
    )
    axis.hist(
        excluded_values,
        bins=hist_bins,
        weights=np.full(excluded_values.size, 1.0 / total) if excluded_values.size else None,
        color=REFERENCE_COLOR,
        edgecolor=REFERENCE_EDGE_COLOR,
        linewidth=0.4,
        label=f"Excluded {h_min:g} < {title_key} < {h_max:g}",
    )
    axis.hist(
        high_values,
        bins=hist_bins,
        weights=np.full(high_values.size, 1.0 / total) if high_values.size else None,
        color=HIST_BELOW_COLOR,
        edgecolor="black",
        linewidth=0.4,
        label=f"{title_key} ≥ {h_max:g}",
    )
    axis.axvline(h_min, color="#4c4c4c", linestyle="--", linewidth=1.2)
    axis.axvline(h_max, color="#4c4c4c", linestyle="--", linewidth=1.2)
    axis.set_xlim(0.0, 2.0)
    axis.set_xlabel(title_key, size=12)
    axis.set_ylabel("Fraction", size=12)
    axis.grid(alpha=0.35)
    axis.legend(fontsize=9, loc="upper right")
    fig.suptitle(
        f"{satellite_id} {title_key}, exclude {h_min:g}–{h_max:g}, R = 4–16 Re",
        size=14,
    )

    resolved_output = Path(output_path) if output_path is not None else Path("h_exclude_hist.png")
    if output_path is not None:
        resolved_output.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(resolved_output, dpi=300)

    if show:
        plt.show()
    else:
        plt.close(fig)
    return resolved_output

