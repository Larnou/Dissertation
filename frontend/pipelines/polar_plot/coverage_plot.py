from pathlib import Path
import sys

import matplotlib
import pandas as pd

from backend.src.config import get_config
from backend.src.config.schemas import AppConfig
from backend.src.io.names import distribution_parameter_key
from backend.src.io.paths import Component, DistributionParameter, paths

PROJECT_ROOT = Path(__file__).resolve().parents[3]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

matplotlib.use("TkAgg", force=True)

from frontend.plot import SatellitePlot


def read_matrix(path: str | Path):
    resolved_path = Path(path).expanduser().resolve()
    if not resolved_path.exists():
        raise FileNotFoundError(f"Distribution file not found: {resolved_path}")
    return pd.read_csv(resolved_path).to_numpy(dtype=float)


def show_plot(
    config: AppConfig,
    kind: str = "dwell",
    parameter: str = "H",
    component: str = "a",
    save_image: bool = False,
    show: bool = True,
) -> None:
    resolver = paths(config)
    if kind == "dwell":
        matrix_path = resolver.distribution_dwell_map()
        title = f"{resolver.satellite_id} dwell hours"
        image_stem = "polar_dwell_hours"
    elif kind == "samples":
        matrix_path = resolver.distribution_sample_count_map()
        title = f"{resolver.satellite_id} sample count"
        image_stem = "polar_sample_count"
    elif kind == "count":
        distribution_parameter = DistributionParameter(parameter)
        resolved_component = None if distribution_parameter is DistributionParameter.BETA else Component(component)
        parameter_key = distribution_parameter_key(distribution_parameter, resolved_component)
        matrix_path = resolver.distribution_count_map(distribution_parameter, resolved_component)
        title = f"{resolver.satellite_id} {parameter_key} count"
        image_stem = f"polar_{parameter_key}_count"
    else:
        raise ValueError("kind must be one of: 'dwell', 'samples', 'count'.")

    matrix = read_matrix(matrix_path)
    output_path = resolver.image(image_stem) if save_image else None
    SatellitePlot(min_lshell=4).draw_polar_plot(
        matrix,
        max_lshell=min(16, matrix.shape[0]),
        title=title,
        output_path=output_path,
        show=show,
    )


def main() -> None:
    config = get_config()
    show_plot(
        config=config,
        kind="dwell",
        save_image=True,
        show=True,
    )


if __name__ == "__main__":
    main()
