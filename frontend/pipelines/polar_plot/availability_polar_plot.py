from pathlib import Path
import sys

import matplotlib
import pandas as pd

from backend.src.config import get_config
from backend.src.config.schemas import AppConfig
from backend.src.io.paths import paths
from backend.src.pipelines.get_availability_maps import AVAILABILITY_SOURCES, run_get_availability_maps

PROJECT_ROOT = Path(__file__).resolve().parents[3]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

matplotlib.use("TkAgg", force=True)

from frontend.plot.availability_polar import plot_availability_overview, plot_availability_polar


def read_matrix(path: str | Path):
    resolved_path = Path(path).expanduser().resolve()
    if not resolved_path.exists():
        raise FileNotFoundError(f"Availability map not found: {resolved_path}")
    return pd.read_csv(resolved_path).to_numpy(dtype=float)


def show_plot(
    config: AppConfig,
    source: str = "intersections",
    save_image: bool = False,
    show: bool = True,
    rebuild: bool = False,
) -> None:
    resolver = paths(config)
    matrix_path = resolver.availability_map(source)
    if rebuild or not matrix_path.exists():
        run_get_availability_maps(config)

    labels = dict(AVAILABILITY_SOURCES)
    matrix = read_matrix(matrix_path)
    output_path = resolver.availability_image(source) if save_image else None
    plot_availability_polar(
        matrix,
        title=f"{resolver.satellite_id} {labels.get(source, source)} data availability",
        output_path=output_path,
        show=show,
    )


def show_overview(
    config: AppConfig,
    save_image: bool = False,
    show: bool = True,
    rebuild: bool = False,
) -> Path:
    resolver = paths(config)
    first_map = resolver.availability_map(AVAILABILITY_SOURCES[0][0])
    if rebuild or not first_map.exists():
        run_get_availability_maps(config)

    matrices = []
    for source, label in AVAILABILITY_SOURCES:
        matrices.append((label, read_matrix(resolver.availability_map(source))))

    output_path = resolver.availability_image("overview") if save_image else None
    return plot_availability_overview(
        matrices,
        output_path=output_path,
        show=show,
    )


def main() -> None:
    config = get_config()
    show_overview(config=config, save_image=True, show=True, rebuild=False)
    for source, _label in AVAILABILITY_SOURCES:
        show_plot(config=config, source=source, save_image=True, show=False, rebuild=False)


if __name__ == "__main__":
    main()
