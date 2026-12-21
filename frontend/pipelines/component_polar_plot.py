from pathlib import Path
import sys

import matplotlib
import numpy as np
import pandas as pd

from backend.src.config import get_config
from backend.src.config.schemas import AppConfig
from backend.src.io.paths import Component, DistributionParameter, Reducer, paths

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

matplotlib.use("TkAgg", force=True)

from frontend.plot.component_polar import (
    REDUCER_TITLES,
    plot_component_polar,
    plot_component_reducer_overview,
)

COMPONENT_CASES: tuple[tuple[DistributionParameter, Component | None, str], ...] = (
    (DistributionParameter.H, Component.A, "Ha"),
    (DistributionParameter.H, Component.R, "Hr"),
    (DistributionParameter.G, Component.A, "Ga"),
    (DistributionParameter.G, Component.R, "Gr"),
    (DistributionParameter.BETA, None, "Beta"),
)
REDUCERS: tuple[Reducer, ...] = (Reducer.MEAN, Reducer.MEDIAN, Reducer.Q25, Reducer.Q75)
COLOR_LIMITS = {
    "Ha": (0.0, 2.0),
    "Hr": (0.0, 2.0),
    "Ga": (0.0, 1.0),
    "Gr": (0.0, 1.0),
    "Beta": (0.0, 3.0),
}


def read_matrix(path: str | Path) -> np.ndarray:
    resolved_path = Path(path).expanduser().resolve()
    if not resolved_path.exists():
        raise FileNotFoundError(f"Distribution file not found: {resolved_path}")
    return pd.read_csv(resolved_path).to_numpy(dtype=float)


def save_component_plots(config: AppConfig, *, show: bool = False) -> list[Path]:
    """
    Сохраняет полярные карты Ha, Hr, Ga, Gr и Beta по всем редюсерам.

    Продольные H_f и G_f не строятся: для формулы вмороженности эта ось
    неинформативна.

    Args:
        config: событие, спутник и пути данных.
        show: показать окна графиков.
    """

    resolver = paths(config)
    saved: list[Path] = []
    for parameter, component, stem in COMPONENT_CASES:
        vmin, vmax = COLOR_LIMITS[stem]
        overview_matrices = []
        for reducer in REDUCERS:
            matrix = read_matrix(
                resolver.distribution_map(parameter, reducer, component=component)
            )
            reducer_title = REDUCER_TITLES[str(reducer)]
            output_path = resolver.component_image(f"{stem}_{reducer}")
            plot_component_polar(
                matrix,
                title=f"{resolver.satellite_id} {stem} {reducer_title}",
                vmin=vmin,
                vmax=vmax,
                output_path=output_path,
                show=show,
            )
            saved.append(output_path)
            overview_matrices.append((reducer_title, matrix))

        overview_path = resolver.component_image(f"{stem}_overview")
        plot_component_reducer_overview(
            overview_matrices,
            colorbar_label=f"{resolver.satellite_id} {stem}",
            vmin=vmin,
            vmax=vmax,
            output_path=overview_path,
            show=show,
        )
        saved.append(overview_path)
    return saved


def main() -> None:
    save_component_plots(get_config(), show=False)


if __name__ == "__main__":
    main()
