from pathlib import Path
import sys

import matplotlib

from backend.src.config import get_config
from backend.src.config.schemas import AppConfig
from backend.src.io.paths import paths
from backend.src.processing.heatmap_grid import load_heatmap_grid

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

matplotlib.use("TkAgg", force=True)

from frontend.plot.hg_heatmap import plot_hg_count_heatmap, plot_hg_count_heatmap_overview

HG_CASES: tuple[tuple[str, str, str], ...] = (
    ("a", "Ga", "Ha"),
    ("r", "Gr", "Hr"),
)


def save_hg_heatmaps(config: AppConfig, *, show: bool = False) -> list[Path]:
    """
    Сохраняет тепловые карты зависимости Ha от Ga и Hr от Gr.

    Args:
        config: событие, спутник и пути данных.
        show: показать окна графиков.
    """

    resolver = paths(config)
    saved: list[Path] = []
    overview_panels = []
    for component, g_label, h_label in HG_CASES:
        grid = load_heatmap_grid(
            resolver.heatmap_counts(f"G_{component}", f"H_{component}"),
            resolver.heatmap_edges(f"G_{component}", f"H_{component}"),
        )
        title = f"{resolver.satellite_id} {h_label} vs {g_label}, R = 4–16 Re"
        output_path = resolver.h_vs_g_image(f"{h_label}_{g_label}")
        plot_hg_count_heatmap(
            grid.counts,
            grid.x_edges,
            grid.y_edges,
            xlabel=g_label,
            ylabel=h_label,
            title=title,
            output_path=output_path,
            show=show,
        )
        saved.append(output_path)
        overview_panels.append((f"{h_label} vs {g_label}", grid.counts, grid.x_edges, grid.y_edges, g_label, h_label))

    overview_path = resolver.h_vs_g_image("overview")
    plot_hg_count_heatmap_overview(
        overview_panels,
        title=f"{resolver.satellite_id} H vs G, R = 4–16 Re",
        output_path=overview_path,
        show=show,
    )
    saved.append(overview_path)
    return saved


def main() -> None:
    save_hg_heatmaps(get_config(), show=False)


if __name__ == "__main__":
    main()
