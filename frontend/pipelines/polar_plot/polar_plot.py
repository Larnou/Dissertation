from pathlib import Path
import sys

import matplotlib
import pandas as pd

from backend.src.config import get_config
from backend.src.config.schemas import AppConfig
from backend.src.io.paths import Component, DistributionParameter, Reducer, paths

PROJECT_ROOT = Path(__file__).resolve().parents[3]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

matplotlib.use("TkAgg", force=True)

from frontend.plot import SatellitePlot


def read_distribution_matrix(path: str | Path):
    resolved_path = Path(path).expanduser().resolve()
    if not resolved_path.exists():
        raise FileNotFoundError(f"Distribution file not found: {resolved_path}")
    return pd.read_csv(resolved_path).to_numpy(dtype=float)


def build_path(config: AppConfig, parameter: str, component: str, reducer: str) -> Path:
    resolver = paths(config)
    distribution_parameter = DistributionParameter(parameter)
    resolved_reducer = Reducer(reducer)
    if distribution_parameter is DistributionParameter.BETA:
        return resolver.distribution_map(distribution_parameter, resolved_reducer)
    return resolver.distribution_map(
        distribution_parameter,
        resolved_reducer,
        component=Component(component),
    )


def show_plot(
    config: AppConfig,
    parameter: str,
    component: str,
    reducer: str,
    save_image: bool = False,
    show: bool = True,
) -> None:
    resolver = paths(config)
    matrix_path = build_path(config, parameter, component, reducer)
    matrix = read_distribution_matrix(matrix_path)
    output_path = None
    if save_image and parameter != "Beta":
        output_path = resolver.image(f"polar_{parameter}_{component}_{reducer}")
    elif save_image and parameter == "Beta":
        output_path = resolver.image(f"polar_{parameter}_{reducer}")

    plotter = SatellitePlot(min_lshell=4)
    title_key = parameter if parameter == "Beta" else f"{parameter}_{component}"
    plotter.draw_polar_plot(
        matrix,
        max_lshell=min(16, matrix.shape[0]),
        title=f"{resolver.satellite_id} {title_key}_{reducer}",
        output_path=output_path,
        show=show,
    )


def main() -> None:
    config = get_config()
    show_plot(
        config=config,
        parameter="H",
        component="a",
        reducer="mean",
        save_image=True,
    )


if __name__ == "__main__":
    main()
