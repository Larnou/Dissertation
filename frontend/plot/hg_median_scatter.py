from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np

EMPTY_CELL = -1.0
ANGLE_GUIDES_DEG = (30.0, 45.0, 60.0)
IDEAL_ANGLE_DEG = 45.0
SCATTER_COLOR = "#d95f02"
GUIDE_COLOR = "#4c4c4c"
IDEAL_COLOR = "#1d4e89"


def g_from_field_angle(angle_deg: float) -> float:
    """
    Переводит угол на плоскости |E|–|X| в значение G.

    Args:
        angle_deg: угол линии |E| = tan(angle) · |X|, градусы.
    """

    return float(np.sin(np.radians(angle_deg)))


def cell_median_pairs(
    h_median: np.ndarray,
    g_median: np.ndarray,
    *,
    l_min: int = 4,
    l_max: int = 16,
) -> tuple[np.ndarray, np.ndarray]:
    """
    Собирает пары медиан H и G по ячейкам L–MLT.

    Args:
        h_median: сетка медиан H, пустая ячейка равна −1.
        g_median: сетка медиан G той же формы.
        l_min: нижняя граница L, включительно.
        l_max: верхняя граница L, исключительно.
    """

    h_cells = np.asarray(h_median, dtype=float)[l_min:l_max]
    g_cells = np.asarray(g_median, dtype=float)[l_min:l_max]
    valid = (
        np.isfinite(h_cells)
        & np.isfinite(g_cells)
        & (h_cells != EMPTY_CELL)
        & (g_cells != EMPTY_CELL)
    )
    return g_cells[valid], h_cells[valid]


def plot_hg_median_scatter(
    h_median: np.ndarray,
    g_median: np.ndarray,
    *,
    xlabel: str,
    ylabel: str,
    title: str,
    output_path: str | Path | None = None,
    show: bool = True,
    l_min: int = 4,
    l_max: int = 16,
) -> Path:
    """
    Рисует scatter медиан H и G по ячейкам магнитосферы.

    Вертикальные линии отмечают углы 30°, 45° и 60° плоскости |E|–|X|.
    Линия 45° и уровень H = 0 соответствуют идеальной вмороженности.

    Args:
        h_median: сетка медиан H.
        g_median: сетка медиан G.
        xlabel: подпись горизонтальной оси.
        ylabel: подпись вертикальной оси.
        title: заголовок рисунка.
        output_path: путь PNG. Если не задан, файл пишется как hg_median_scatter.png.
        show: показать окно графика.
        l_min: нижняя граница L, включительно.
        l_max: верхняя граница L, исключительно.
    """

    g_values, h_values = cell_median_pairs(h_median, g_median, l_min=l_min, l_max=l_max)
    fig, axis = plt.subplots(figsize=(8.2, 6.6), layout="constrained")
    axis.scatter(
        g_values,
        h_values,
        s=28,
        color=SCATTER_COLOR,
        alpha=0.8,
        edgecolors="none",
        label=f"Cell median, N = {g_values.size}",
        zorder=3,
    )

    for angle_deg in ANGLE_GUIDES_DEG:
        g_line = g_from_field_angle(angle_deg)
        is_ideal = np.isclose(angle_deg, IDEAL_ANGLE_DEG)
        axis.axvline(
            g_line,
            color=IDEAL_COLOR if is_ideal else GUIDE_COLOR,
            linestyle="--" if is_ideal else ":",
            linewidth=1.6 if is_ideal else 1.2,
            label=f"{angle_deg:.0f}°  G = {g_line:.3f}",
            zorder=2,
        )

    axis.axhline(0.0, color=IDEAL_COLOR, linestyle="--", linewidth=1.4, label="Ideal frozen-in, H = 0", zorder=2)
    axis.scatter(
        [g_from_field_angle(IDEAL_ANGLE_DEG)],
        [0.0],
        s=46,
        marker="x",
        color=IDEAL_COLOR,
        linewidths=1.8,
        label="Ideal frozen-in point",
        zorder=4,
    )

    axis.set_xlim(0.0, 1.0)
    axis.set_ylim(0.0, 2.0)
    axis.set_xlabel(xlabel, size=12)
    axis.set_ylabel(ylabel, size=12)
    axis.set_title(title, size=13)
    axis.grid(alpha=0.35)
    axis.legend(fontsize=9, loc="upper right")

    resolved_output = Path(output_path) if output_path is not None else Path("hg_median_scatter.png")
    if output_path is not None:
        resolved_output.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(resolved_output, dpi=300)

    if show:
        plt.show()
    else:
        plt.close(fig)
    return resolved_output
