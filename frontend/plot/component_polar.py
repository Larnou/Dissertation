from pathlib import Path

from matplotlib.colors import Normalize
import matplotlib.pyplot as plt
import numpy as np

from frontend.plot.satellite_plot import SatellitePlot

COMPONENT_CMAP = "turbo"
COMPONENT_MISSING_LABEL = "No data"
REDUCER_TITLES = {
    "mean": "mean",
    "median": "median",
    "q25": "Q25",
    "q75": "Q75",
}


def plot_component_polar(
    matrix: np.ndarray,
    *,
    title: str,
    vmin: float,
    vmax: float,
    output_path: str | Path | None = None,
    show: bool = True,
    min_lshell: int = 4,
) -> None:
    """
    Рисует одну полярную карту компоненты на общей шкале параметра.

    Args:
        matrix: сетка L-MLT.
        title: подпись цветовой шкалы.
        vmin: нижняя граница шкалы.
        vmax: верхняя граница шкалы.
        output_path: путь PNG. Если не задан, файл не пишется.
        show: показать окно графика.
        min_lshell: внутренняя граница L, Re.
    """

    SatellitePlot(min_lshell=min_lshell).draw_polar_plot(
        matrix,
        max_lshell=16,
        title=title,
        output_path=output_path,
        show=show,
        vmin=vmin,
        vmax=vmax,
        cmap_name=COMPONENT_CMAP,
        annotate_scale=True,
        missing_legend=True,
        missing_label=COMPONENT_MISSING_LABEL,
        figure_size=(9.8, 9.0),
    )


def plot_component_reducer_overview(
    matrices: list[tuple[str, np.ndarray]],
    *,
    colorbar_label: str,
    vmin: float,
    vmax: float,
    output_path: str | Path | None = None,
    show: bool = True,
    min_lshell: int = 4,
) -> Path:
    """
    Рисует mean, median, Q25 и Q75 одной величины на общей шкале.

    Args:
        matrices: пары (подпись редюсера, матрица).
        colorbar_label: подпись общей цветовой шкалы.
        vmin: нижняя граница шкалы.
        vmax: верхняя граница шкалы.
        output_path: путь PNG. Если не задан, файл пишется как component_overview.png.
        show: показать окно графика.
        min_lshell: внутренняя граница L, Re.
    """

    plotter = SatellitePlot(min_lshell=min_lshell)
    fig, axes = plt.subplots(2, 2, figsize=(12.4, 11.2), subplot_kw={"polar": True})
    axes_flat = np.atleast_1d(axes).ravel()

    max_lshell = 16
    radial_bins = max_lshell - plotter.min_lshell
    radius = np.linspace(plotter.min_lshell, max_lshell, radial_bins + 1)
    theta = np.linspace(0, 2 * np.pi, plotter.mlt_bins + 1)
    ticks = np.linspace(vmin, vmax, 6)
    bins = (len(ticks) - 1) * 3
    norm = Normalize(vmin, vmax)

    color_mesh = None
    for axis, (title, matrix) in zip(axes_flat, matrices, strict=False):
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
            panel_title=title,
            norm=norm,
            cmap_name=COMPONENT_CMAP,
            draw_colorbar=False,
        )

    fig.subplots_adjust(left=0.04, right=0.88, top=0.94, bottom=0.08, wspace=0.28, hspace=0.28)
    if color_mesh is not None:
        colorbar_axis = fig.add_axes([0.90, 0.18, 0.018, 0.64])
        colorbar = fig.colorbar(color_mesh, cax=colorbar_axis)
        colorbar.set_ticks(ticks)
        colorbar.ax.tick_params(labelsize=12)
        colorbar.set_label(colorbar_label, rotation=270, labelpad=18, size=12)

    plotter.add_missing_data_legend(fig, compact=True, label=COMPONENT_MISSING_LABEL)
    resolved_output = Path(output_path) if output_path is not None else Path("component_overview.png")
    if output_path is not None:
        resolved_output.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(resolved_output, dpi=300, bbox_inches="tight")

    if show and plotter._can_show_interactive():
        plt.show(block=True)
    else:
        plt.close(fig)
    return resolved_output
