from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.ticker import LogLocator, MultipleLocator, NullFormatter
import numpy as np
import pandas as pd

H_MAX = 2.0
RANGE_WIDTH = 0.4
RANGE_STEP = 0.2
MIN_BIN_COUNT = 2000
AE_TICKS = (10.0, 25.0, 50.0, 100.0, 200.0, 500.0, 1000.0)
SYMH_BIN_STEP = 10.0
SYMH_TICKS = (-80.0, -40.0, 0.0, 40.0)
RANGE_CMAP = "turbo"


def overlapping_h_ranges(
    *,
    h_max: float = H_MAX,
    width: float = RANGE_WIDTH,
    step: float = RANGE_STEP,
) -> tuple[tuple[float, float], ...]:
    """
    Собирает перекрывающиеся диапазоны H.

    Полоса ширины width сдвигается на step: 0–0.4, 0.2–0.6 и далее до h_max.

    Args:
        h_max: верхняя граница H.
        width: ширина скользящего диапазона.
        step: сдвиг скользящего диапазона.
    """

    ranges: list[tuple[float, float]] = []
    left = 0.0
    while left + width <= h_max + 1e-12:
        ranges.append((round(left, 10), round(left + width, 10)))
        left = round(left + step, 10)
    return tuple(ranges)


def range_label(h_min: float, h_max: float) -> str:
    """
    Подпись диапазона H для легенды.

    Args:
        h_min: нижняя граница, включительно.
        h_max: верхняя граница, включительно.
    """

    return f"{h_min:g}–{h_max:g}"


def ae_bin_edges(values: np.ndarray) -> np.ndarray:
    """
    Собирает границы бинов AE по тем же опорным значениям, что и деления оси.

    Args:
        values: положительные значения AE, нТл.
    """

    finite = np.asarray(values, dtype=float)
    finite = finite[np.isfinite(finite) & (finite > 0.0)]
    if finite.size == 0:
        raise ValueError("No positive AE values found for probability bins.")

    edges = list(AE_TICKS)
    vmin = float(np.min(finite))
    vmax = float(np.max(finite))
    if vmin < edges[0]:
        edges = [vmin, *edges]
    if vmax > edges[-1]:
        edges = [*edges, float(np.nextafter(vmax, np.inf))]
    elif vmax < edges[-1]:
        edges = [edge for edge in edges if edge < vmax]
        edges.append(float(np.nextafter(vmax, np.inf)))
    return np.asarray(edges, dtype=float)


def symh_bin_edges(values: np.ndarray, *, step: float = SYMH_BIN_STEP) -> np.ndarray:
    """
    Собирает линейные границы бинов SYM-H с шагом step.

    Args:
        values: значения SYM-H, нТл.
        step: ширина бина, нТл.
    """

    finite = np.asarray(values, dtype=float)
    finite = finite[np.isfinite(finite)]
    if finite.size == 0:
        raise ValueError("No SYM-H values found for probability bins.")

    left = float(np.floor(np.min(finite) / step) * step)
    right = float(np.ceil(np.max(finite) / step) * step)
    if np.isclose(left, right):
        right = left + step
    return np.arange(left, right + step, step)


def conditional_range_probability(
    h_values: np.ndarray,
    index_values: np.ndarray,
    bin_edges: np.ndarray,
    h_ranges: tuple[tuple[float, float], ...],
    *,
    min_count: int = MIN_BIN_COUNT,
    log_centers: bool = False,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """
    Считает условные вероятности попадания H в каждый диапазон.

    В бине с центром x:
    P(h_min ≤ H ≤ h_max | x) = N(h_min ≤ H ≤ h_max, x) / N_valid(x)

    Args:
        h_values: значения H.
        index_values: значения AE или SYM-H той же длины.
        bin_edges: границы бинов индекса.
        h_ranges: пары границ диапазонов H.
        min_count: минимальное число точек в бине.
        log_centers: ставить точку в геометрический центр бина.

    Returns:
        Центры бинов, матрица вероятностей формы (диапазон, бин) и число точек.
    """

    h = np.asarray(h_values, dtype=float)
    index = np.asarray(index_values, dtype=float)
    edges = np.asarray(bin_edges, dtype=float)
    valid = np.isfinite(h) & np.isfinite(index)
    h = h[valid]
    index = index[valid]

    centers: list[float] = []
    probabilities: list[list[float]] = []
    counts: list[int] = []
    for left, right in zip(edges[:-1], edges[1:], strict=True):
        in_bin = (index >= left) & (index < right)
        count = int(np.count_nonzero(in_bin))
        if count < min_count:
            continue
        if log_centers:
            center = float(np.sqrt(left * right))
        else:
            center = 0.5 * (left + right)
        selected = h[in_bin]
        centers.append(center)
        probabilities.append(
            [float(np.mean((selected >= h_min) & (selected <= h_max))) for h_min, h_max in h_ranges]
        )
        counts.append(count)

    if not centers:
        empty = np.empty((len(h_ranges), 0), dtype=float)
        return np.asarray([], dtype=float), empty, np.asarray([], dtype=int)

    return (
        np.asarray(centers, dtype=float),
        np.asarray(probabilities, dtype=float).T,
        np.asarray(counts, dtype=int),
    )


def _range_colors(count: int) -> list:
    """
    Цвета кривых по порядку диапазонов H.

    Args:
        count: число диапазонов.
    """

    cmap = plt.get_cmap(RANGE_CMAP)
    if count <= 1:
        return [cmap(0.5)]
    return [cmap(value) for value in np.linspace(0.05, 0.95, count)]


def _draw_probability_panel(
    axis,
    *,
    centers: np.ndarray,
    probabilities: np.ndarray,
    h_ranges: tuple[tuple[float, float], ...],
    xlabel: str,
    title: str,
    draw_legend: bool,
) -> None:
    """
    Рисует кривые условной вероятности для всех диапазонов H.

    Args:
        axis: оси панели.
        centers: центры бинов индекса.
        probabilities: вероятности формы (диапазон, бин).
        h_ranges: пары границ диапазонов H.
        xlabel: подпись горизонтальной оси.
        title: заголовок панели.
        draw_legend: добавить легенду диапазонов.
    """

    colors = _range_colors(len(h_ranges))
    for row, ((h_min, h_max), color) in enumerate(zip(h_ranges, colors, strict=True)):
        axis.plot(
            centers,
            probabilities[row],
            color=color,
            marker="o",
            markersize=3.8,
            linewidth=1.5,
            label=range_label(h_min, h_max),
            zorder=3,
        )
    axis.set_xlabel(xlabel, size=12)
    axis.set_ylabel("Probability", size=12)
    axis.set_title(title, size=12)
    axis.grid(alpha=0.35, which="both")
    if draw_legend:
        axis.legend(fontsize=7, loc="upper right", ncol=2, framealpha=0.92)


def _probability_ylim(probability_blocks: list[np.ndarray]) -> tuple[float, float]:
    """
    Верхняя граница оси вероятности с небольшим запасом.

    Args:
        probability_blocks: матрицы вероятностей.
    """

    peak = 0.0
    for block in probability_blocks:
        if block.size:
            peak = max(peak, float(np.max(block)))
    upper = min(1.0, max(0.4, np.ceil((peak + 0.04) * 10.0) / 10.0))
    return 0.0, float(upper)


def _prepare_probability_series(
    samples: pd.DataFrame,
    *,
    h_column: str,
    h_ranges: tuple[tuple[float, float], ...],
    min_count: int,
) -> tuple[tuple[np.ndarray, np.ndarray], tuple[np.ndarray, np.ndarray]]:
    """
    Готовит ряды условной вероятности по AE и SYM-H.

    Args:
        samples: таблица с колонками h_column, AE и SYMH.
        h_column: имя колонки H, например H_a.
        h_ranges: пары границ диапазонов H.
        min_count: минимальное число точек в бине.
    """

    required = (h_column, "AE", "SYMH")
    missing = [column for column in required if column not in samples.columns]
    if missing:
        raise KeyError(f"Required columns are missing: {missing}")

    work = samples.loc[:, list(required)].copy()
    for column in required:
        work[column] = pd.to_numeric(work[column], errors="coerce")
    work = work.dropna()
    if work.empty:
        raise ValueError(f"No valid {h_column}, AE and SYM-H rows found.")

    h_values = work[h_column].to_numpy(dtype=float)
    ae_values = work["AE"].to_numpy(dtype=float)
    ae_positive = ae_values > 0.0
    ae_centers, ae_prob, _ = conditional_range_probability(
        h_values[ae_positive],
        ae_values[ae_positive],
        ae_bin_edges(ae_values[ae_positive]),
        h_ranges,
        min_count=min_count,
        log_centers=True,
    )
    if ae_centers.size == 0:
        raise ValueError("No AE bins reached the minimum sample count.")

    symh_values = work["SYMH"].to_numpy(dtype=float)
    symh_centers, symh_prob, _ = conditional_range_probability(
        h_values,
        symh_values,
        symh_bin_edges(symh_values),
        h_ranges,
        min_count=min_count,
        log_centers=False,
    )
    if symh_centers.size == 0:
        raise ValueError("No SYM-H bins reached the minimum sample count.")

    return (ae_centers, ae_prob), (symh_centers, symh_prob)


def _style_ae_axis(axis, centers: np.ndarray) -> None:
    """
    Ставит логарифмическую ось AE и деления как на условном примере.

    Args:
        axis: оси панели AE.
        centers: центры занятых бинов AE.
    """

    axis.set_xscale("log")
    left = min(float(np.min(centers)) / 1.15, 8.0)
    right = max(float(np.max(centers)) * 1.15, 1200.0)
    axis.set_xlim(left, right)
    axis.set_xticks(AE_TICKS)
    axis.set_xticklabels([f"{tick:g}" for tick in AE_TICKS])
    axis.xaxis.set_minor_locator(LogLocator(base=10.0, subs=np.arange(2.0, 10.0)))
    axis.xaxis.set_minor_formatter(NullFormatter())


def _style_symh_axis(axis) -> None:
    """
    Ставит линейную ось SYM-H с делениями через 40 нТл.

    Args:
        axis: оси панели SYM-H.
    """

    axis.set_xlim(-90.0, 45.0)
    axis.set_xticks(SYMH_TICKS)
    axis.xaxis.set_minor_locator(MultipleLocator(10.0))


def plot_h_probability(
    samples: pd.DataFrame,
    *,
    h_column: str,
    title_key: str,
    satellite_id: str,
    output_path: str | Path | None = None,
    show: bool = True,
    h_ranges: tuple[tuple[float, float], ...] | None = None,
    min_count: int = MIN_BIN_COUNT,
) -> Path:
    """
    Рисует условные вероятности диапазонов H от AE и SYM-H.

    Args:
        samples: таблица с колонками h_column, AE и SYMH.
        h_column: имя колонки H, например H_a.
        title_key: подпись компоненты, например Ha.
        satellite_id: имя спутника в заголовке.
        output_path: путь PNG. Если не задан, файл пишется как h_probability.png.
        show: показать окно графика.
        h_ranges: диапазоны H. Если не заданы, берутся перекрывающиеся окна.
        min_count: минимальное число точек в бине.
    """

    ranges = overlapping_h_ranges() if h_ranges is None else h_ranges
    ae_series, symh_series = _prepare_probability_series(
        samples,
        h_column=h_column,
        h_ranges=ranges,
        min_count=min_count,
    )
    fig, axes = plt.subplots(1, 2, figsize=(13.2, 6.4), sharey=True)
    _draw_probability_panel(
        axes[0],
        centers=ae_series[0],
        probabilities=ae_series[1],
        h_ranges=ranges,
        xlabel="AE (nT)",
        title="(a)  AE",
        draw_legend=False,
    )
    _style_ae_axis(axes[0], ae_series[0])
    _draw_probability_panel(
        axes[1],
        centers=symh_series[0],
        probabilities=symh_series[1],
        h_ranges=ranges,
        xlabel="SYM-H (nT)",
        title="(b)  SYM-H",
        draw_legend=False,
    )
    _style_symh_axis(axes[1])
    y_min, y_max = _probability_ylim([ae_series[1], symh_series[1]])
    axes[0].set_ylim(y_min, y_max)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(
        handles,
        labels,
        loc="lower center",
        ncol=5,
        fontsize=8,
        frameon=True,
        bbox_to_anchor=(0.5, -0.02),
    )
    fig.suptitle(f"{satellite_id} {title_key} probability, R = 4–16 Re", size=14)
    fig.tight_layout(rect=(0.0, 0.12, 1.0, 0.96))

    resolved_output = Path(output_path) if output_path is not None else Path("h_probability.png")
    if output_path is not None:
        resolved_output.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(resolved_output, dpi=300, bbox_inches="tight")

    if show:
        plt.show()
    else:
        plt.close(fig)
    return resolved_output


def plot_h_probability_overview(
    samples: pd.DataFrame,
    *,
    satellite_id: str,
    output_path: str | Path | None = None,
    show: bool = True,
    h_ranges: tuple[tuple[float, float], ...] | None = None,
    min_count: int = MIN_BIN_COUNT,
) -> Path:
    """
    Рисует условные вероятности диапазонов Ha и Hr на общей сетке панелей.

    Args:
        samples: таблица с колонками H_a, H_r, AE и SYMH.
        satellite_id: имя спутника в заголовке.
        output_path: путь PNG. Если не задан, файл пишется как h_probability_overview.png.
        show: показать окно графика.
        h_ranges: диапазоны H. Если не заданы, берутся перекрывающиеся окна.
        min_count: минимальное число точек в бине.
    """

    ranges = overlapping_h_ranges() if h_ranges is None else h_ranges
    fig, axes = plt.subplots(2, 2, figsize=(13.2, 10.2), sharey=True)
    cases = (("H_a", "Ha"), ("H_r", "Hr"))
    panel_tags = ((" (a)", " (b)"), (" (c)", " (d)"))
    probability_blocks: list[np.ndarray] = []
    for row, ((h_column, title_key), tags) in enumerate(zip(cases, panel_tags, strict=True)):
        ae_series, symh_series = _prepare_probability_series(
            samples,
            h_column=h_column,
            h_ranges=ranges,
            min_count=min_count,
        )
        probability_blocks.extend((ae_series[1], symh_series[1]))
        _draw_probability_panel(
            axes[row, 0],
            centers=ae_series[0],
            probabilities=ae_series[1],
            h_ranges=ranges,
            xlabel="AE (nT)",
            title=f"{tags[0]}  {title_key}, AE",
            draw_legend=False,
        )
        _style_ae_axis(axes[row, 0], ae_series[0])
        _draw_probability_panel(
            axes[row, 1],
            centers=symh_series[0],
            probabilities=symh_series[1],
            h_ranges=ranges,
            xlabel="SYM-H (nT)",
            title=f"{tags[1]}  {title_key}, SYM-H",
            draw_legend=False,
        )
        _style_symh_axis(axes[row, 1])

    y_min, y_max = _probability_ylim(probability_blocks)
    axes[0, 0].set_ylim(y_min, y_max)
    handles, labels = axes[0, 0].get_legend_handles_labels()
    fig.legend(
        handles,
        labels,
        loc="lower center",
        ncol=5,
        fontsize=8,
        frameon=True,
        bbox_to_anchor=(0.5, -0.01),
    )
    fig.suptitle(f"{satellite_id} H probability, R = 4–16 Re", size=14)
    fig.tight_layout(rect=(0.0, 0.08, 1.0, 0.96))

    resolved_output = Path(output_path) if output_path is not None else Path("h_probability_overview.png")
    if output_path is not None:
        resolved_output.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(resolved_output, dpi=300, bbox_inches="tight")

    if show:
        plt.show()
    else:
        plt.close(fig)
    return resolved_output
