from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.colors import LogNorm, Normalize
from matplotlib.patches import Patch
from matplotlib.ticker import ScalarFormatter
import numpy as np
import pandas as pd

from frontend.plot.h_index_histogram import DEFAULT_H_THRESHOLD, select_h_below_threshold
from frontend.plot.satellite_plot import MISSING_CELL_COLOR, SatellitePlot

EMPTY_CELL = -1.0
AE_CMAP = "turbo"
SYMH_CMAP = "coolwarm"
AE_VMIN = 10.0
AE_VMAX = 800.0
AE_TICKS = np.array([20.0, 50.0, 100.0, 200.0, 500.0])
SYMH_VMIN = -40.0
SYMH_VMAX = 15.0
SYMH_TICKS = np.array([-40.0, -20.0, 0.0, 15.0])


def median_index_matrix(
    samples: pd.DataFrame,
    selected: pd.Series,
    value_column: str,
    *,
    l_bins: int = 16,
    mlt_bins: int = 24,
) -> np.ndarray:
    """
    Считает медиану индекса в ячейках L–MLT по отобранным точкам.

    Args:
        samples: таблица с L_bin, MLT_bin и колонкой индекса.
        selected: маска отобранных точек той же длины.
        value_column: имя колонки индекса, AE или SYMH.
        l_bins: число радиальных ячеек.
        mlt_bins: число ячеек MLT.
    """

    matrix = np.full((l_bins, mlt_bins), EMPTY_CELL, dtype=float)
    work = samples.loc[selected.to_numpy(dtype=bool), ["L_bin", "MLT_bin", value_column]]
    if work.empty:
        return matrix

    grouped = work.groupby(["L_bin", "MLT_bin"], as_index=False)[value_column].median()
    for row in grouped.itertuples(index=False):
        l_bin = int(row.L_bin)
        mlt_bin = int(row.MLT_bin)
        value = float(getattr(row, value_column))
        if 0 <= l_bin < l_bins and 0 <= mlt_bin < mlt_bins and np.isfinite(value):
            matrix[l_bin, mlt_bin] = value
    return matrix


def plot_h_index_polar_medians(
    ae_matrix: np.ndarray,
    symh_matrix: np.ndarray,
    *,
    title_key: str,
    satellite_id: str,
    threshold: float = DEFAULT_H_THRESHOLD,
    output_path: str | Path | None = None,
    show: bool = True,
) -> Path:
    """
    Рисует полярные карты медиан AE и SYM-H в ячейках L–MLT.

    Args:
        ae_matrix: медиана AE в ячейках.
        symh_matrix: медиана SYM-H в ячейках.
        title_key: подпись компоненты, например Ha.
        satellite_id: имя спутника в заголовке.
        threshold: порог H, указанный в заголовке.
        output_path: путь PNG. Если не задан, файл пишется как h_index_polar.png.
        show: показать окно графика.
    """

    plotter = SatellitePlot(min_lshell=4)
    fig, axes = plt.subplots(1, 2, figsize=(14.4, 6.6), subplot_kw={"polar": True})
    max_lshell = 16
    radial_bins = max_lshell - plotter.min_lshell
    radius = np.linspace(plotter.min_lshell, max_lshell, radial_bins + 1)
    theta = np.linspace(0, 2 * np.pi, plotter.mlt_bins + 1)
    panels = (
        (
            "(a)  AE median",
            ae_matrix,
            AE_TICKS,
            LogNorm(AE_VMIN, AE_VMAX),
            AE_CMAP,
            "AE (nT)",
        ),
        (
            "(b)  SYM-H median",
            symh_matrix,
            SYMH_TICKS,
            Normalize(SYMH_VMIN, SYMH_VMAX),
            SYMH_CMAP,
            "SYM-H (nT)",
        ),
    )

    meshes = []
    for axis, (panel_title, matrix, ticks, norm, cmap_name, _label) in zip(axes, panels, strict=True):
        clipped = np.asarray(matrix, dtype=float)[plotter.min_lshell:max_lshell]
        mesh = plotter._build_mesh(
            fig,
            axis,
            clipped,
            theta,
            radius,
            ticks,
            15,
            "",
            max_lshell,
            panel_title=panel_title,
            norm=norm,
            cmap_name=cmap_name,
            draw_colorbar=False,
            annotate_scale=True,
            compact_labels=True,
        )
        meshes.append(mesh)

    fig.subplots_adjust(left=0.035, right=0.90, top=0.84, bottom=0.16, wspace=0.55)
    colorbar_slots = (0.455, 0.915)
    for mesh, slot, (_title, _matrix, ticks, _norm, _cmap, label) in zip(
        meshes,
        colorbar_slots,
        panels,
        strict=True,
    ):
        colorbar_axis = fig.add_axes([slot, 0.24, 0.014, 0.56])
        colorbar = fig.colorbar(mesh, cax=colorbar_axis)
        colorbar.set_ticks(ticks)
        colorbar.ax.yaxis.set_major_formatter(ScalarFormatter())
        colorbar.set_label(label, rotation=270, labelpad=14, size=11)
        colorbar.ax.tick_params(labelsize=9)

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
        bbox_to_anchor=(0.90, 0.085),
        frameon=False,
        fontsize=9,
        handlelength=1.2,
        handleheight=0.9,
        borderaxespad=0.0,
    )
    fig.suptitle(f"{satellite_id} {title_key} ≤ {threshold:g}, R = 4–16 Re", size=13, y=0.98)

    resolved_output = Path(output_path) if output_path is not None else Path("h_index_polar.png")
    if output_path is not None:
        resolved_output.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(resolved_output, dpi=300, bbox_inches="tight", pad_inches=0.08)

    if show and plotter._can_show_interactive():
        plt.show(block=True)
    else:
        plt.close(fig)
    return resolved_output
