from pathlib import Path
import sys

import matplotlib
import pandas as pd

from backend.src.config import get_config
from backend.src.config.schemas import AppConfig
from backend.src.io.names import Reducer
from backend.src.io.paths import DistributionParameter, paths

PROJECT_ROOT = Path(__file__).resolve().parents[3]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

matplotlib.use("TkAgg", force=True)

from frontend.plot import plot_beta_heatmap_from_matrix


def show_plot(
    config: AppConfig,
    lfrom: int,
    lto: int,
    reducer: str = "mean",
    save_image: bool = False,
    show: bool = True,
) -> Path:
    resolver = paths(config)
    matrix_path = resolver.distribution_map(DistributionParameter.BETA, Reducer(reducer))
    matrix = pd.read_csv(matrix_path).to_numpy(dtype=float)

    output_path = None
    if save_image:
        output_path = resolver.image(f"heatmap_beta_l{lfrom}-l{lto}")

    return plot_beta_heatmap_from_matrix(
        matrix=matrix,
        lfrom=lfrom,
        lto=lto,
        output_path=output_path,
        show=show,
    )


def main() -> None:
    config = get_config()
    show_plot(
        config=config,
        lfrom=4,
        lto=12,
        reducer="mean",
        save_image=True,
        show=True,
    )


if __name__ == "__main__":
    main()
