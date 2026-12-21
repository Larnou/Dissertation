from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.colors import LogNorm
from matplotlib.image import AxesImage
import numpy as np

CURVE_G = np.linspace(0.0, 0.999, 400)
POS_CURVE_COLOR = "#111111"
NEG_CURVE_COLOR = "#1d4e89"
EMPTY_COLOR = "#f4f4f4"


def h_branches_from_g(g_values: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """
    Теоретические ветви H(G) для одного и того же отношения E/X.

    Args:
        g_values: значения G в диапазоне [0, 1).
    """

    g_safe = np.clip(np.asarray(g_values, dtype=float), 0.0, 0.999999)
    ratio = g_safe / np.sqrt(1.0 - g_safe**2)
    h_positive = (ratio - 1.0) ** 2 / (ratio**2 + 1.0)
    h_negative = (-ratio - 1.0) ** 2 / (ratio**2 + 1.0)
    return h_positive, h_negative


def _draw_hg_heatmap(
    axis: plt.Axes,
    counts: np.ndarray,
    x_edges: np.ndarray,
    y_edges: np.ndarray,
    *,
    xlabel: str,
    ylabel: str,
    title: str,
    norm: LogNorm,
) -> AxesImage:
    """
    Рисует одну тепловую карту H–G и теоретические ветви.

    Args:
        axis: оси рисунка.
        counts: счётчики формы (G, H).
        x_edges: границы бинов G.
        y_edges: границы бинов H.
        xlabel: подпись горизонтальной оси.
        ylabel: подпись вертикальной оси.
        title: заголовок панели.
        norm: логарифмическая нормировка цвета.
    """

    masked = np.ma.masked_where(np.asarray(counts, dtype=float).T <= 0.0, np.asarray(counts, dtype=float).T)
    cmap = plt.get_cmap("magma").copy()
    cmap.set_bad(EMPTY_COLOR)
    image = axis.imshow(
        masked,
        origin="lower",
        aspect="auto",
        interpolation="nearest",
        extent=[float(x_edges[0]), float(x_edges[-1]), float(y_edges[0]), float(y_edges[-1])],
        cmap=cmap,
        norm=norm,
    )
    h_positive, h_negative = h_branches_from_g(CURVE_G)
    axis.plot(CURVE_G, h_positive, color=POS_CURVE_COLOR, linewidth=1.4, label=r"$E_i X_i > 0$")
    axis.plot(CURVE_G, h_negative, color=NEG_CURVE_COLOR, linewidth=1.4, label=r"$E_i X_i < 0$")
    axis.set_xlim(float(x_edges[0]), float(x_edges[-1]))
    axis.set_ylim(float(y_edges[0]), float(y_edges[-1]))
    axis.set_xlabel(xlabel, size=12)
    axis.set_ylabel(ylabel, size=12)
    axis.set_title(title, size=12)
    axis.legend(fontsize=9, loc="center")
    return image


def plot_hg_count_heatmap(
    counts: np.ndarray,
    x_edges: np.ndarray,
    y_edges: np.ndarray,
    *,
    xlabel: str,
    ylabel: str,
    title: str,
    output_path: str | Path | None = None,
    show: bool = True,
) -> Path:
    """
    Рисует тепловую карту зависимости H от G.

    Args:
        counts: счётчики формы (G, H).
        x_edges: границы бинов G.
        y_edges: границы бинов H.
        xlabel: подпись горизонтальной оси.
        ylabel: подпись вертикальной оси.
        title: заголовок рисунка.
        output_path: путь PNG. Если не задан, файл пишется как hg_heatmap.png.
        show: показать окно графика.
    """

    positive = np.asarray(counts, dtype=float)
    vmax = float(np.max(positive)) if positive.size else 1.0
    norm = LogNorm(vmin=1.0, vmax=max(vmax, 1.0))
    fig, axis = plt.subplots(figsize=(8.4, 6.4), layout="constrained")
    image = _draw_hg_heatmap(
        axis,
        counts,
        x_edges,
        y_edges,
        xlabel=xlabel,
        ylabel=ylabel,
        title=title,
        norm=norm,
    )
    colorbar = fig.colorbar(image, ax=axis, pad=0.02)
    colorbar.set_label("Counts", size=11)

    resolved_output = Path(output_path) if output_path is not None else Path("hg_heatmap.png")
    if output_path is not None:
        resolved_output.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(resolved_output, dpi=300)

    if show:
        plt.show()
    else:
        plt.close(fig)
    return resolved_output


def plot_hg_count_heatmap_overview(
    panels: list[tuple[str, np.ndarray, np.ndarray, np.ndarray, str, str]],
    *,
    title: str,
    output_path: str | Path | None = None,
    show: bool = True,
) -> Path:
    """
    Рисует сводку тепловых карт H–G для нескольких компонент.

    Args:
        panels: список (заголовок, counts, x_edges, y_edges, xlabel, ylabel).
        title: общий заголовок.
        output_path: путь PNG. Если не задан, файл пишется как hg_overview.png.
        show: показать окно графика.
    """

    vmax = max(float(np.max(counts)) for _, counts, *_ in panels)
    norm = LogNorm(vmin=1.0, vmax=max(vmax, 1.0))
    fig, axes = plt.subplots(1, len(panels), figsize=(12.4, 5.8), layout="constrained")
    if len(panels) == 1:
        axes = [axes]
    image = None
    for axis, (panel_title, counts, x_edges, y_edges, xlabel, ylabel) in zip(axes, panels, strict=True):
        image = _draw_hg_heatmap(
            axis,
            counts,
            x_edges,
            y_edges,
            xlabel=xlabel,
            ylabel=ylabel,
            title=panel_title,
            norm=norm,
        )
    if image is not None:
        colorbar = fig.colorbar(image, ax=axes, pad=0.02)
        colorbar.set_label("Counts", size=11)
    fig.suptitle(title, size=14)

    resolved_output = Path(output_path) if output_path is not None else Path("hg_overview.png")
    if output_path is not None:
        resolved_output.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(resolved_output, dpi=300)

    if show:
        plt.show()
    else:
        plt.close(fig)
    return resolved_output
