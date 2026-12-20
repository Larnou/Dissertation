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

from frontend.plot.global_histogram import show_hist_sectors_from_long


def show_plot(
    config: AppConfig,
    parameter: str,
    component: str,
    lfrom: int,
    lto: int,
    save_image: bool = False,
    show: bool = True,
) -> Path:
    resolver = paths(config)
    distribution_parameter = DistributionParameter(parameter)
    resolved_component = None if distribution_parameter is DistributionParameter.BETA else Component(component)
    parameter_key = distribution_parameter_key(distribution_parameter, resolved_component)
    matrix_path = resolver.distribution_raw_long(distribution_parameter, resolved_component)
    distribution_data = pd.read_parquet(matrix_path)

    output_path = None
    if save_image:
        suffix = parameter if distribution_parameter is DistributionParameter.BETA else f"{parameter}_{component}"
        output_path = resolver.image(f"hist_{suffix}_l{lfrom}-l{lto}")

    show_hist_sectors_from_long(
        raw_long=distribution_data,
        parameter_name=parameter_key,
        parameter=parameter,
        component="" if distribution_parameter is DistributionParameter.BETA else component,
        lfrom=lfrom,
        lto=lto,
        output_path=output_path,
        show=show,
    )
    return Path(output_path) if output_path is not None else Path(f"hist_{parameter_key}_l{lfrom}-l{lto}.png")


def main() -> None:
    config = get_config()
    show_plot(
        config=config,
        parameter="H",
        component="a",
        lfrom=4,
        lto=12,
        save_image=True,
        show=True,
    )


if __name__ == "__main__":
    main()
