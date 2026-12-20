from pathlib import Path
import sys

import matplotlib

from backend.src.config import get_config
from backend.src.config.schemas import AppConfig
from backend.src.io.paths import paths
from backend.src.processing.heatmap_grid import load_heatmap_grid

PROJECT_ROOT = Path(__file__).resolve().parents[3]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

matplotlib.use("TkAgg", force=True)

from frontend.plot import plot_count_heatmap_from_grid


def show_plots(
    config: AppConfig,
    components: tuple[str, ...],
    save_image: bool = False,
    show: bool = True,
) -> list[Path]:
    resolver = paths(config)
    output_paths: list[Path] = []

    for component in components:
        x_key = f"abs_X_{component}_conv"
        y_key = f"abs_E_{component}_meas"
        grid = load_heatmap_grid(
            resolver.heatmap_counts(x_key, y_key),
            resolver.heatmap_edges(x_key, y_key),
        )
        output_path = None
        if save_image:
            output_path = resolver.image(f"heatmap_ex_{component}_counts")

        result_path = plot_count_heatmap_from_grid(
            counts=grid.counts,
            x_edges=grid.x_edges,
            y_edges=grid.y_edges,
            xlabel=f"|X_{component}_conv|",
            ylabel=f"|E_{component}_meas|",
            title=f"Counts per |E_{component}|-|X_{component}| cell",
            cmap="viridis",
            output_path=output_path,
            show=show,
        )
        output_paths.append(result_path)

    return output_paths


def main() -> None:
    config = get_config()
    show_plots(
        config=config,
        components=("f", "a", "r"),
        save_image=True,
        show=True,
    )


if __name__ == "__main__":
    main()
