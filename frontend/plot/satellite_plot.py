from dataclasses import dataclass
import math
from pathlib import Path

from matplotlib.colors import AsinhNorm, Normalize
from matplotlib.patches import Circle, Patch, Wedge
import matplotlib.pyplot as plt
import numpy as np

MISSING_CELL_COLOR = "#808080"
MISSING_CELL_ALPHA = 1.0
MISSING_CELL_LABEL = "Not visited"
GRID_COLOR = "#383838"
GRID_ALPHA = 0.30
GRID_LINEWIDTH = 0.45


@dataclass(slots=True)
class SatellitePlot:
    lshell_range: int = 16
    mlt_bins: int = 24
    min_lshell: int = 4

    @staticmethod
    def _round_up(value: float, decimals: int = 0) -> float:
        multiplier = 10**decimals
        return math.ceil(value * multiplier) / multiplier

    @staticmethod
    def _realign_polar_xticks(ax) -> None:
        for theta, label in zip(ax.get_xticks(), ax.get_xticklabels(), strict=False):
            theta = theta * ax.get_theta_direction() + ax.get_theta_offset()
            theta = np.pi / 2 - theta
            y_pos, x_pos = np.cos(theta), np.sin(theta)
            if x_pos >= 0.1:
                label.set_horizontalalignment("left")
            if x_pos <= -0.1:
                label.set_horizontalalignment("right")
            if y_pos >= 0.5:
                label.set_verticalalignment("bottom")
            if y_pos <= -0.5:
                label.set_verticalalignment("top")

    def _colorbar_ticks(self, matrix: np.ndarray, bins_multiplier: int) -> tuple[np.ndarray, int]:
        valid = matrix[~np.isnan(matrix)]
        tick_count = 5
        if valid.size == 0:
            ticks = np.linspace(0.0, 1.0, tick_count + 1)
            return ticks, (len(ticks) - 1) * bins_multiplier

        min_val = float(np.min(valid))
        max_val = float(np.max(valid))
        if min_val >= 0:
            min_val = 0.0

        if min_val < 0:
            bound = max(abs(min_val), abs(max_val))
            if bound > 10:
                bound = self._round_up(bound, -1)
            elif bound > 1:
                bound = round(bound, 1)
            elif bound > 0.01:
                bound = round(bound, 2)
            else:
                decimals = max(0, -int(np.floor(np.log10(bound))) + 1) if bound > 0 else 2
                bound = round(bound, decimals)
            ticks = np.linspace(-bound, bound, tick_count + 1)
            decimals = 0 if bound >= 10 else (1 if bound >= 1 else 2)
            ticks = np.round(ticks, decimals)
        elif max_val > 10:
            ticks = np.linspace(min_val, self._round_up(max_val, -1), tick_count + 1)
            ticks = np.round(ticks, 0)
        elif max_val > 1:
            ticks = np.linspace(min_val, round(max_val, 1), tick_count + 1)
            ticks = np.round(ticks, 1)
        elif max_val > 0.01:
            ticks = np.linspace(min_val, round(max_val, 2), tick_count + 1)
            ticks = np.round(ticks, 2)
        else:
            decimals = max(0, -int(np.floor(np.log10(max_val))) + 1) if max_val > 0 else 2
            ticks = np.linspace(min_val, round(max_val, decimals), tick_count + 1)
            ticks = np.round(ticks, decimals)

        bins = (len(ticks) - 1) * bins_multiplier
        return ticks, bins

    def _robust_symmetric_bound(self, valid: np.ndarray, percentile: float = 99) -> float:
        bound = float(np.percentile(np.abs(valid), percentile))
        if bound <= 0:
            bound = float(np.max(np.abs(valid))) or 1.0
        if bound > 10:
            return self._round_up(bound, -1)
        if bound > 1:
            return math.ceil(bound * 10) / 10
        if bound > 0.1:
            return math.ceil(bound * 100) / 100
        decimals = max(0, -int(np.floor(np.log10(bound))) + 1)
        return math.ceil(bound * 10**decimals) / 10**decimals

    def _asinh_norm(self, matrix: np.ndarray) -> AsinhNorm:
        valid = matrix[~np.isnan(matrix)]
        bound = self._robust_symmetric_bound(valid)
        linear_width = max(float(np.percentile(np.abs(valid), 75)), 0.05)
        return AsinhNorm(vmin=-bound, vmax=bound, linear_width=linear_width)

    def _build_mesh(
        self,
        fig,
        ax,
        data_matrix: np.ndarray,
        theta: np.ndarray,
        radius: np.ndarray,
        ticks: np.ndarray | None,
        bins: int,
        title: str,
        max_lshell: int,
        *,
        panel_title: str = "",
        norm: Normalize | AsinhNorm | None = None,
        cmap_name: str = "turbo",
        annotate_scale: bool = False,
        compact_labels: bool = False,
        draw_colorbar: bool = True,
    ):
        cmap = plt.get_cmap(cmap_name, bins).copy()
        matrix = np.array(data_matrix, copy=True, dtype=float)
        matrix[matrix == -1] = np.nan  # sentinel for cells without data

        if norm is None:
            norm = Normalize(np.nanmin(ticks), np.nanmax(ticks))
        cmap.set_bad(color=MISSING_CELL_COLOR, alpha=MISSING_CELL_ALPHA)
        color_mesh = ax.pcolormesh(theta, radius, matrix, cmap=cmap, norm=norm)

        extend = "both" if isinstance(norm, AsinhNorm) else "neither"
        if draw_colorbar:
            colorbar = fig.colorbar(color_mesh, ax=ax, orientation="vertical", pad=0.08, shrink=0.72, extend=extend)
            colorbar.ax.tick_params(labelsize=12)
            if ticks is not None:
                colorbar.set_ticks(ticks)
            if title:
                colorbar.set_label(title, rotation=270, labelpad=20, size=12)
        if panel_title:
            ax.set_title(panel_title, size=14, pad=12)

        samples_per_sector = max(int(360 / self.mlt_bins), 2)
        for r_index in range(len(radius) - 1):
            for theta_index in range(len(theta) - 1):
                t1, t2 = theta[theta_index], theta[theta_index + 1]
                r1, r2 = radius[r_index], radius[r_index + 1]
                t_values = np.linspace(t1, t2, samples_per_sector)
                value = matrix[r_index, theta_index]
                cell_color = MISSING_CELL_COLOR if np.isnan(value) else cmap(norm(value))
                ax.fill_between(t_values, r1, r2, color=cell_color, alpha=1.0)

        ax.set_xticks(np.arange(0, 2.0 * np.pi, np.pi / 12.0))
        ax.set_yticks(np.arange(0, max_lshell, 1))
        ax.set_theta_zero_location("E")
        ax.set_xticklabels(
            ["0", "", "", "3", "", "", "6", "", "", "9", "", "", "12", "", "", "15", "", "", "18", "", "", "21", "", ""],
            size=14,
        )
        ax.set_yticklabels([])
        ax.grid(color=GRID_COLOR, linestyle="--", linewidth=GRID_LINEWIDTH, alpha=GRID_ALPHA)
        self._realign_polar_xticks(ax)

        center_circle = Circle(
            (0.0, 0.0),
            self.min_lshell,
            transform=ax.transData._b,
            color="white",
            alpha=1,
            zorder=2,
        )
        ax.add_artist(center_circle)
        self._draw_day_night_marker(ax)
        if annotate_scale:
            self._annotate_polar_scale(ax, max_lshell, compact=compact_labels)
        return color_mesh

    def _annotate_polar_scale(self, ax, max_lshell: int, *, compact: bool = False) -> None:
        """
        Подписывает шкалы полярного графика: MLT по кругу и границы в Re.

        Args:
            ax: полярные оси.
            max_lshell: внешняя граница L, Re.
            compact: меньший шрифт для сводного рисунка.
        """

        font = 9 if compact else 12
        ax.text(
            1.5 * np.pi,
            self.min_lshell * 0.72,
            f"{self.min_lshell} Re",
            ha="center",
            va="center",
            fontsize=font,
            zorder=5,
            clip_on=False,
        )
        ax.text(
            1.5 * np.pi + 0.42,
            max_lshell + (1.35 if compact else 1.85),
            f"{max_lshell} Re",
            ha="center",
            va="center",
            fontsize=font,
            clip_on=False,
        )
        ax.text(
            0.5,
            -0.16 if compact else -0.055,
            "MLT (h)",
            transform=ax.transAxes,
            ha="center",
            va="top",
            fontsize=font + 1,
            clip_on=False,
        )

    @staticmethod
    def add_missing_data_legend(fig, *, compact: bool = False, label: str = MISSING_CELL_LABEL) -> None:
        """
        Добавляет обозначение серой ячейки: в ней нет данных.

        Args:
            fig: фигура, на которую ставится легенда.
            compact: меньший шрифт для сводного рисунка.
            label: текст легенды серой ячейки.
        """

        fig.legend(
            handles=[
                Patch(
                    facecolor=MISSING_CELL_COLOR,
                    edgecolor="none",
                    alpha=1.0,
                    label=label,
                )
            ],
            loc="lower left",
            bbox_to_anchor=(0.02, 0.01),
            frameon=False,
            fontsize=9 if compact else 12,
        )

    def _draw_day_night_marker(self, ax) -> None:
        """
        Рисует в центре полузакрашенный круг дня и ночи.

        Светлая половина смотрит на полдень, 12 MLT, тёмная — на полночь, 00 MLT.
        """

        radius = self.min_lshell * 0.40
        day_side = Circle(
            (0.0, 0.0),
            radius,
            transform=ax.transData._b,
            facecolor="white",
            edgecolor="black",
            linewidth=1.1,
            zorder=3,
        )
        night_side = Wedge(
            (0.0, 0.0),
            radius,
            270,
            90,
            transform=ax.transData._b,
            facecolor="black",
            edgecolor="black",
            linewidth=1.1,
            zorder=4,
        )
        ax.add_artist(day_side)
        ax.add_artist(night_side)

    def _plot_single(
        self,
        matrix: np.ndarray,
        *,
        title: str = "",
        max_lshell: int = 16,
        bins_multiplier: int = 3,
        figure_size: tuple[float, float] = (9, 8),
        value_scale: float = 1.0,
        color_norm: str = "linear",
        vmin: float | None = None,
        vmax: float | None = None,
        cmap_name: str = "turbo",
        annotate_scale: bool = False,
    ):
        max_lshell = min(max_lshell, self.lshell_range)
        radial_bins = max_lshell - self.min_lshell
        radius = np.linspace(self.min_lshell, max_lshell, radial_bins + 1)
        theta = np.linspace(0, 2 * np.pi, self.mlt_bins + 1)
        clipped = np.asarray(matrix, dtype=float)[self.min_lshell:max_lshell]
        clipped[clipped == -1] = np.nan
        clipped = clipped * value_scale

        if color_norm == "asinh":
            norm = self._asinh_norm(clipped)
            ticks = None
            bins = 256
            cmap_name = "coolwarm"
        elif vmin is not None and vmax is not None:
            ticks = np.linspace(vmin, vmax, 6)
            bins = (len(ticks) - 1) * bins_multiplier
            norm = Normalize(vmin, vmax)
        else:
            norm = None
            ticks, bins = self._colorbar_ticks(clipped, bins_multiplier=bins_multiplier)

        fig = plt.figure(figsize=figure_size, layout="constrained")
        ax = fig.add_subplot(111, polar=True)
        self._build_mesh(
            fig,
            ax,
            clipped,
            theta,
            radius,
            ticks,
            bins,
            title,
            max_lshell,
            norm=norm,
            cmap_name=cmap_name,
            annotate_scale=annotate_scale,
        )
        return fig

    @staticmethod
    def _can_show_interactive() -> bool:
        backend = plt.get_backend().lower()
        non_interactive_backends = {"agg", "pdf", "pgf", "ps", "svg", "template", "cairo"}
        # TkAgg/QtAgg/WebAgg are interactive backends despite containing "agg".
        return backend not in non_interactive_backends

    def draw_polar_plot(
        self,
        matrix: np.ndarray,
        *,
        max_lshell: int = 16,
        title: str = "",
        output_path: str | Path | None = None,
        show: bool = True,
        figure_size: tuple[float, float] = (9, 8),
        value_scale: float = 1.0,
        color_norm: str = "linear",
        vmin: float | None = None,
        vmax: float | None = None,
        cmap_name: str = "turbo",
        annotate_scale: bool = False,
        missing_legend: bool = False,
        missing_label: str = MISSING_CELL_LABEL,
    ) -> None:
        fig = self._plot_single(
            np.asarray(matrix),
            title=title,
            max_lshell=max_lshell,
            bins_multiplier=3,
            figure_size=figure_size,
            value_scale=value_scale,
            color_norm=color_norm,
            vmin=vmin,
            vmax=vmax,
            cmap_name=cmap_name,
            annotate_scale=annotate_scale,
        )
        if missing_legend:
            self.add_missing_data_legend(fig, label=missing_label)
        if output_path is not None:
            resolved_output = Path(output_path)
            resolved_output.parent.mkdir(parents=True, exist_ok=True)
            fig.savefig(resolved_output, dpi=300, bbox_inches="tight")
        if show and self._can_show_interactive():
            plt.show(block=True)
        else:
            plt.close(fig)

    def draw_quantity_plot(
        self,
        matrix: list[list[list]] | np.ndarray,
        *,
        max_lshell: int = 16,
        title: str = "",
        output_path: str | Path | None = None,
        show: bool = True,
    ) -> None:
        quantity = np.zeros((self.lshell_range, self.mlt_bins), dtype=int)
        for lshell_index in range(len(matrix)):
            for mlt_index in range(len(matrix[lshell_index])):
                quantity[lshell_index, mlt_index] = len(matrix[lshell_index][mlt_index])

        fig = self._plot_single(quantity, title=title, max_lshell=max_lshell, bins_multiplier=3)
        if output_path is not None:
            fig.savefig(output_path, dpi=300)
        if show and self._can_show_interactive():
            plt.show(block=True)
        else:
            plt.close(fig)

    def draw_hparam_plots(
        self,
        mean_matrix: np.ndarray,
        median_matrix: np.ndarray,
        *,
        max_lshell: int = 16,
        save_image: bool = False,
        component: str = "",
        first_title: str = "Mean",
        second_title: str = "Median",
        output_path: str | Path | None = None,
        show: bool = True,
    ) -> None:
        max_lshell = min(max_lshell, self.lshell_range)
        radial_bins = max_lshell - self.min_lshell
        radius = np.linspace(self.min_lshell, max_lshell, radial_bins + 1)
        theta = np.linspace(0, 2 * np.pi, self.mlt_bins + 1)

        mean_clipped = np.asarray(mean_matrix)[self.min_lshell:max_lshell]
        median_clipped = np.asarray(median_matrix)[self.min_lshell:max_lshell]
        mean_ticks, mean_bins = self._colorbar_ticks(mean_clipped, bins_multiplier=4)
        median_ticks, median_bins = self._colorbar_ticks(median_clipped, bins_multiplier=4)

        fig, (ax_mean, ax_median) = plt.subplots(1, 2, figsize=(24, 8), subplot_kw={"polar": True})
        self._build_mesh(
            fig,
            ax_mean,
            mean_clipped,
            theta,
            radius,
            mean_ticks,
            mean_bins,
            f"{first_title} H{component} param".strip(),
            max_lshell,
        )
        self._build_mesh(
            fig,
            ax_median,
            median_clipped,
            theta,
            radius,
            median_ticks,
            median_bins,
            f"{second_title} H{component} param".strip(),
            max_lshell,
        )

        if save_image:
            resolved_output = Path(output_path) if output_path is not None else Path(f"h_{component}_mean_median.png")
            fig.savefig(resolved_output, dpi=300)

        if show and self._can_show_interactive():
            plt.show(block=True)
        else:
            plt.close(fig)

    def draw_hparam_four_plots(
        self,
        mean_matrix: np.ndarray,
        median_matrix: np.ndarray,
        q1_matrix: np.ndarray,
        q3_matrix: np.ndarray,
        *,
        max_lshell: int = 16,
        save_image: bool = False,
        component: str = "",
        mean_title: str = "Mean",
        median_title: str = "Median",
        q1_title: str = "Q1",
        q3_title: str = "Q3",
        output_path: str | Path | None = None,
        show: bool = True,
    ) -> None:
        max_lshell = min(max_lshell, self.lshell_range)
        radial_bins = max_lshell - self.min_lshell
        radius = np.linspace(self.min_lshell, max_lshell, radial_bins + 1)
        theta = np.linspace(0, 2 * np.pi, self.mlt_bins + 1)

        matrices = [
            (np.asarray(mean_matrix)[self.min_lshell:max_lshell], mean_title),
            (np.asarray(median_matrix)[self.min_lshell:max_lshell], median_title),
            (np.asarray(q1_matrix)[self.min_lshell:max_lshell], q1_title),
            (np.asarray(q3_matrix)[self.min_lshell:max_lshell], q3_title),
        ]

        fig, axes = plt.subplots(2, 2, figsize=(24, 14), subplot_kw={"polar": True})
        axes_flat = axes.flatten()

        for axis, (matrix, title_text) in zip(axes_flat, matrices, strict=False):
            ticks, bins = self._colorbar_ticks(matrix, bins_multiplier=4)
            plot_title = f"{title_text} H{component} param".strip()
            self._build_mesh(fig, axis, matrix, theta, radius, ticks, bins, plot_title, max_lshell)

        if save_image:
            resolved_output = Path(output_path) if output_path is not None else Path(f"h_{component}_mean_median_q1_q3.png")
            fig.savefig(resolved_output, dpi=300)

        if show and self._can_show_interactive():
            plt.show(block=True)
        else:
            plt.close(fig)


def plot_satellite_matrix(
    matrix: np.ndarray,
    *,
    title: str = "",
    max_lshell: int = 16,
    output_path: str | Path | None = None,
    show: bool = True,
) -> None:
    SatellitePlot().draw_polar_plot(matrix, max_lshell=max_lshell, title=title, output_path=output_path, show=show)
