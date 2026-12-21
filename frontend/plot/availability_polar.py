from pathlib import Path

from matplotlib.colors import Normalize
import matplotlib.pyplot as plt
import numpy as np

from frontend.plot.satellite_plot import SatellitePlot

AVAILABILITY_VMIN = 0.0
AVAILABILITY_VMAX = 1.0
AVAILABILITY_TICKS = np.linspace(AVAILABILITY_VMIN, AVAILABILITY_VMAX, 6)
AVAILABILITY_CMAP = "viridis"


def plot_availability_polar(
    matrix: np.ndarray,
    *,
    title: str,
    output_path: str | Path | None = None,
    show: bool = True,
    min_lshell: int = 4,
) -> None:
    SatellitePlot(min_lshell=min_lshell).draw_polar_plot(
        matrix,
        max_lshell=16,
        title=title,
        output_path=output_path,
        show=show,
        vmin=AVAILABILITY_VMIN,
        vmax=AVAILABILITY_VMAX,
        cmap_name=AVAILABILITY_CMAP,
        annotate_scale=True,
        missing_legend=True,
        figure_size=(9.8, 9.0),
    )


def plot_availability_overview(
    matrices: list[tuple[str, np.ndarray]],
    *,
    output_path: str | Path | None = None,
    show: bool = True,
    min_lshell: int = 4,
) -> Path:
    plotter = SatellitePlot(min_lshell=min_lshell)
    columns = 4
    rows = int(np.ceil(len(matrices) / columns))
    fig, axes = plt.subplots(rows, columns, figsize=(22, 6.0 * rows), subplot_kw={"polar": True})
    axes_flat = np.atleast_1d(axes).ravel()

    max_lshell = 16
    radial_bins = max_lshell - plotter.min_lshell
    radius = np.linspace(plotter.min_lshell, max_lshell, radial_bins + 1)
    theta = np.linspace(0, 2 * np.pi, plotter.mlt_bins + 1)
    bins = (len(AVAILABILITY_TICKS) - 1) * 3
    norm = Normalize(AVAILABILITY_VMIN, AVAILABILITY_VMAX)

    color_mesh = None
    for axis, (title, matrix) in zip(axes_flat, matrices, strict=False):
        clipped = np.asarray(matrix, dtype=float)[plotter.min_lshell:max_lshell]
        color_mesh = plotter._build_mesh(
            fig,
            axis,
            clipped,
            theta,
            radius,
            AVAILABILITY_TICKS,
            bins,
            "",
            max_lshell,
            panel_title=title,
            norm=norm,
            cmap_name=AVAILABILITY_CMAP,
            draw_colorbar=False,
        )

    for axis in axes_flat[len(matrices) :]:
        axis.set_visible(False)

    fig.subplots_adjust(left=0.03, right=0.90, top=0.94, bottom=0.08, wspace=0.28, hspace=0.32)
    if color_mesh is not None:
        colorbar_axis = fig.add_axes([0.92, 0.18, 0.015, 0.64])
        colorbar = fig.colorbar(color_mesh, cax=colorbar_axis)
        colorbar.set_ticks(AVAILABILITY_TICKS)
        colorbar.ax.tick_params(labelsize=12)
        colorbar.set_label("THEMIS-A data availability", rotation=270, labelpad=18, size=12)

    plotter.add_missing_data_legend(fig, compact=True)
    resolved_output = Path(output_path) if output_path is not None else Path("availability_overview.png")
    if output_path is not None:
        resolved_output.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(resolved_output, dpi=300, bbox_inches="tight")

    if show and plotter._can_show_interactive():
        plt.show(block=True)
    else:
        plt.close(fig)
    return resolved_output
