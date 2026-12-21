from pathlib import Path
import sys

import matplotlib
import pandas as pd

from backend.src.config import get_config
from backend.src.config.schemas import AppConfig
from backend.src.io.paths import Component, DistributionParameter, paths

PROJECT_ROOT = Path(__file__).resolve().parents[3]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

matplotlib.use("TkAgg", force=True)

from frontend.plot.component_histogram import plot_component_sector_histograms

HISTOGRAM_CASES: tuple[
    tuple[DistributionParameter, Component, str, float, float, float, float, str, int],
    ...,
] = (
    (DistributionParameter.H, Component.A, "Ha", 0.0, 2.0, 0.05, 0.25, "upper right", 2),
    (DistributionParameter.H, Component.R, "Hr", 0.0, 2.0, 0.05, 0.25, "upper right", 2),
    (DistributionParameter.G, Component.A, "Ga", 0.0, 1.0, 0.025, 0.10, "upper left", 3),
    (DistributionParameter.G, Component.R, "Gr", 0.0, 1.0, 0.025, 0.10, "upper left", 3),
)


def save_component_histograms(config: AppConfig, *, show: bool = False) -> list[Path]:
    """
    Сохраняет гистограммы всех значений Ha, Hr, Ga и Gr по секторам MLT.

    Args:
        config: событие, спутник и пути данных.
        show: показать окна графиков.
    """

    resolver = paths(config)
    saved: list[Path] = []
    for (
        parameter,
        component,
        title_key,
        x_min,
        x_max,
        bin_step,
        major_tick,
        legend_loc,
        quartile_digits,
    ) in HISTOGRAM_CASES:
        raw_long = pd.read_parquet(resolver.distribution_raw_long(parameter, component))
        output_path = resolver.histogram_image(f"{title_key}_sectors")
        plot_component_sector_histograms(
            raw_long,
            title_key=title_key,
            satellite_id=resolver.satellite_id,
            output_path=output_path,
            show=show,
            l_min=4,
            l_max=16,
            x_min=x_min,
            x_max=x_max,
            bin_step=bin_step,
            major_tick=major_tick,
            legend_loc=legend_loc,
            quartile_digits=quartile_digits,
        )
        saved.append(output_path)
    return saved


def main() -> None:
    save_component_histograms(get_config(), show=False)


if __name__ == "__main__":
    main()
