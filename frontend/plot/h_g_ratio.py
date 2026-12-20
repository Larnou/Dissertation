from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.ticker import AutoMinorLocator, MultipleLocator
import numpy as np

RATIO_MIN = -7.0
RATIO_MAX = 7.0
CURVE_COLOR = "#1f4e79"
MARK_COLOR = "#c0392b"


def frozen_in_ratio(e_component: np.ndarray, x_component: np.ndarray) -> np.ndarray:
    """
    Отношение t = E / X для одной оси базиса.

    Args:
        e_component: проекция измеренного поля E.
        x_component: проекция конвективного поля X = −V×B.
    """

    x_safe = np.where(np.abs(x_component) > 0.0, x_component, np.nan)
    return e_component / x_safe


def h_from_ratio(ratio: np.ndarray) -> np.ndarray:
    """
    H(t) = (t − 1)² / (t² + 1), где t = E / X.

    Args:
        ratio: отношение проекций E и X.
    """

    return (ratio - 1.0) ** 2 / (ratio**2 + 1.0)


def g_from_ratio(ratio: np.ndarray) -> np.ndarray:
    """
    G(t) = |t| / sqrt(t² + 1), где t = E / X.

    Args:
        ratio: отношение проекций E и X.
    """

    return np.abs(ratio) / np.sqrt(ratio**2 + 1.0)


def _style_ratio_axes(ax, *, ylabel: str) -> None:
    ax.set_xlim(RATIO_MIN, RATIO_MAX)
    ax.set_xlabel(r"$E_i / X_i$", size=14)
    ax.set_ylabel(ylabel, size=14)
    ax.xaxis.set_major_locator(MultipleLocator(1))
    ax.xaxis.set_minor_locator(AutoMinorLocator(2))
    ax.yaxis.set_minor_locator(AutoMinorLocator(2))
    ax.grid(alpha=0.55, which="major")
    ax.grid(alpha=0.25, which="minor", linestyle=":")
    ax.axhline(0.0, color="black", linewidth=0.6)
    ax.axvline(0.0, color="black", linewidth=0.6)
    ax.tick_params(axis="both", which="major", labelsize=12)
    ax.axvspan(RATIO_MIN, 0.0, color="#f4d6d6", alpha=0.35, zorder=0)
    ax.axvspan(0.0, RATIO_MAX, color="#d6e6f4", alpha=0.35, zorder=0)
    ax.text(-3.6, 0.08, r"$E_i X_i < 0$", color="#7b241c", fontsize=12, ha="center")
    ax.text(3.6, 0.08, r"$E_i X_i > 0$", color="#1a5276", fontsize=12, ha="center")


def _mark_point(
    ax,
    x_value: float,
    y_value: float,
    label: str,
    *,
    dx: float = 0.0,
    dy: float = 0.08,
) -> None:
    ax.scatter([x_value], [y_value], s=46, color=MARK_COLOR, zorder=4)
    ax.annotate(
        label,
        xy=(x_value, y_value),
        xytext=(x_value + dx, y_value + dy),
        ha="left" if dx > 0 else ("right" if dx < 0 else "center"),
        va="bottom" if dy >= 0 else "top",
        fontsize=11,
        color=MARK_COLOR,
    )


def plot_h_ratio(
    *,
    output_path: str | Path | None = None,
    show: bool = True,
) -> None:
    """
    Рисует H как функцию отношения E/X и сохраняет рисунок.

    Args:
        output_path: путь PNG. Если не задан, файл не пишется.
        show: показать окно графика.
    """

    ratio = np.linspace(RATIO_MIN, RATIO_MAX, 800)
    fig, ax = plt.subplots(figsize=(9.2, 6.2))
    _style_ratio_axes(ax, ylabel=r"$H_i$")
    ax.plot(ratio, h_from_ratio(ratio), color=CURVE_COLOR, linewidth=2.2, label=r"$H(t),\ t=E_i/X_i$")
    ax.axhline(1.0, color="black", linestyle="--", linewidth=1.1)
    ax.set_ylim(-0.08, 2.25)
    _mark_point(ax, -1.0, 2.0, "H = 2", dy=0.08)
    _mark_point(ax, 0.0, 1.0, "H = 1", dx=0.25, dy=0.08)
    _mark_point(ax, 1.0, 0.0, "H = 0", dx=0.25, dy=0.08)
    ax.legend(loc="upper right", fontsize=11)
    fig.tight_layout()
    _save_or_show(fig, output_path=output_path, show=show)


def plot_g_ratio(
    *,
    output_path: str | Path | None = None,
    show: bool = True,
) -> None:
    """
    Рисует G как функцию отношения E/X и сохраняет рисунок.

    Args:
        output_path: путь PNG. Если не задан, файл не пишется.
        show: показать окно графика.
    """

    ratio = np.linspace(RATIO_MIN, RATIO_MAX, 800)
    fig, ax = plt.subplots(figsize=(9.2, 6.2))
    _style_ratio_axes(ax, ylabel=r"$G_i$")
    ax.plot(ratio, g_from_ratio(ratio), color=CURVE_COLOR, linewidth=2.2, label=r"$G(t),\ t=E_i/X_i$")
    ax.axhline(1.0, color="black", linestyle="--", linewidth=1.1)
    ax.set_ylim(-0.05, 1.18)
    half = 1.0 / np.sqrt(2.0)
    _mark_point(ax, 0.0, 0.0, "G = 0", dx=0.25, dy=0.05)
    _mark_point(ax, -1.0, half, r"$G = 1/\sqrt{2}$", dx=-0.15, dy=0.06)
    _mark_point(ax, 1.0, half, r"$G = 1/\sqrt{2}$", dx=0.15, dy=0.06)
    ax.legend(loc="lower right", fontsize=11)
    fig.tight_layout()
    _save_or_show(fig, output_path=output_path, show=show)


def plot_h_g_ratio_overview(
    *,
    output_path: str | Path | None = None,
    show: bool = True,
) -> None:
    """
    Рисует H и G рядом как функции отношения E/X.

    Args:
        output_path: путь PNG. Если не задан, файл не пишется.
        show: показать окно графика.
    """

    ratio = np.linspace(RATIO_MIN, RATIO_MAX, 800)
    fig, (ax_h, ax_g) = plt.subplots(1, 2, figsize=(14.5, 6.0))

    _style_ratio_axes(ax_h, ylabel=r"$H_i$")
    ax_h.plot(ratio, h_from_ratio(ratio), color=CURVE_COLOR, linewidth=2.2)
    ax_h.axhline(1.0, color="black", linestyle="--", linewidth=1.1)
    ax_h.set_ylim(-0.08, 2.25)
    ax_h.set_title("H", size=14)
    _mark_point(ax_h, -1.0, 2.0, "H = 2", dy=0.08)
    _mark_point(ax_h, 0.0, 1.0, "H = 1", dx=0.25, dy=0.08)
    _mark_point(ax_h, 1.0, 0.0, "H = 0", dx=0.25, dy=0.08)

    _style_ratio_axes(ax_g, ylabel=r"$G_i$")
    ax_g.plot(ratio, g_from_ratio(ratio), color=CURVE_COLOR, linewidth=2.2)
    ax_g.axhline(1.0, color="black", linestyle="--", linewidth=1.1)
    ax_g.set_ylim(-0.05, 1.18)
    ax_g.set_title("G", size=14)
    half = 1.0 / np.sqrt(2.0)
    _mark_point(ax_g, 0.0, 0.0, "G = 0", dx=0.25, dy=0.05)
    _mark_point(ax_g, 1.0, half, r"$G = 1/\sqrt{2}$", dx=0.15, dy=0.06)

    fig.tight_layout()
    _save_or_show(fig, output_path=output_path, show=show)


def _save_or_show(fig, *, output_path: str | Path | None, show: bool) -> None:
    if output_path is not None:
        resolved = Path(output_path)
        resolved.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(resolved, dpi=300)
    if show:
        plt.show(block=True)
    else:
        plt.close(fig)
