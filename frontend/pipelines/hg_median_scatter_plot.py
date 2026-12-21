from pathlib import Path
import sys

import matplotlib
import pandas as pd

from backend.src.config import get_config
from backend.src.config.schemas import AppConfig
from backend.src.io.paths import Component, DistributionParameter, Reducer, paths

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

matplotlib.use("TkAgg", force=True)

from frontend.plot.hg_median_scatter import plot_hg_median_scatter

SCATTER_CASES: tuple[tuple[Component, str, str], ...] = (
    (Component.A, "Ga", "Ha"),
    (Component.R, "Gr", "Hr"),
)


def read_median_map(path: str | Path) -> pd.DataFrame:
    resolved_path = Path(path).expanduser().resolve()
    if not resolved_path.exists():
        raise FileNotFoundError(f"Distribution file not found: {resolved_path}")
    return pd.read_csv(resolved_path)


def save_hg_median_scatters(config: AppConfig, *, show: bool = False) -> list[Path]:
    """
    Сохраняет scatter медиан H и G по ячейкам L–MLT.

    Args:
        config: событие, спутник и пути данных.
        show: показать окна графиков.
    """

    resolver = paths(config)
    saved: list[Path] = []
    for component, g_label, h_label in SCATTER_CASES:
        h_median = read_median_map(
            resolver.distribution_map(DistributionParameter.H, Reducer.MEDIAN, component=component)
        ).to_numpy(dtype=float)
        g_median = read_median_map(
            resolver.distribution_map(DistributionParameter.G, Reducer.MEDIAN, component=component)
        ).to_numpy(dtype=float)
        output_path = resolver.h_vs_g_image(f"{h_label}_{g_label}_median_scatter")
        plot_hg_median_scatter(
            h_median,
            g_median,
            xlabel=g_label,
            ylabel=h_label,
            title=f"{resolver.satellite_id} {h_label} vs {g_label} cell medians, R = 4–16 Re",
            output_path=output_path,
            show=show,
        )
        saved.append(output_path)
    return saved


def main() -> None:
    save_hg_median_scatters(get_config(), show=False)


if __name__ == "__main__":
    main()
