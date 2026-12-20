from pathlib import Path
import sys

import matplotlib
import pandas as pd

from backend.src.config import get_config
from backend.src.config.schemas import AppConfig
from backend.src.io.paths import paths

PROJECT_ROOT = Path(__file__).resolve().parents[3]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

matplotlib.use("TkAgg", force=True)

from frontend.plot import plot_h_vs_g_components_scatter


def show_plot(
    config: AppConfig,
    components: tuple[str, ...] = ("f", "a", "r"),
    save_image: bool = False,
    show: bool = True,
) -> Path:
    resolver = paths(config)
    columns = [f"{prefix}_{component}" for component in components for prefix in ("H", "G")]
    samples = pd.read_parquet(resolver.distribution_samples(), columns=columns)
    output_path = None
    if save_image:
        suffix = "".join(components)
        output_path = resolver.image(f"scatter_h_vs_g_{suffix}")
    return plot_h_vs_g_components_scatter(
        data=samples,
        components=components,
        output_path=output_path,
        show=show,
    )


def main() -> None:
    config = get_config()
    show_plot(config=config, components=("f", "a", "r"), save_image=True, show=True)


if __name__ == "__main__":
    main()
