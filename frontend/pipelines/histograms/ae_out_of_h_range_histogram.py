from collections.abc import Sequence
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

from frontend.plot import plot_ae_histogram_inside_h_range


def _format_number_for_filename(value: float) -> str:
    return f"{value:g}".replace("-", "m").replace(".", "-")


def show_plot(
    config: AppConfig,
    component: str,
    h_range: Sequence[float],
    bins: int = 40,
    smooth_window: int = 5,
    log_scale: bool = False,
    normalize: bool = True,
    y_log_scale: bool = True,
    weight_mode: str = "log_value",
    save_image: bool = False,
    show: bool = True,
) -> Path:
    resolver = paths(config)
    h_column = f"H_{component.lower()}"
    samples = pd.read_parquet(resolver.distribution_samples(), columns=[h_column, "AE"])

    output_path = None
    if save_image:
        normalized_component = component.lower()
        lower_part = _format_number_for_filename(float(h_range[0]))
        upper_part = _format_number_for_filename(float(h_range[1]))
        suffix = (
            ("_normalized" if normalize else "")
            + (f"_weighted_{weight_mode}" if weight_mode != "none" else "")
            + ("_log" if log_scale else "")
            + ("_log_y" if y_log_scale else "")
        )
        output_path = resolver.image(f"hist_ae_inside_H_{normalized_component}_{lower_part}_{upper_part}{suffix}")

    return plot_ae_histogram_inside_h_range(
        data=samples,
        component=component,
        h_range=h_range,
        bins=bins,
        smooth_window=smooth_window,
        log_scale=log_scale,
        normalize=normalize,
        y_log_scale=y_log_scale,
        weight_mode=weight_mode,
        output_path=output_path,
        show=show,
    )


def main() -> None:
    config = get_config()
    show_plot(
        config=config,
        component="a",
        h_range=[0.8, 1.2],
        bins=40,
        smooth_window=5,
        log_scale=True,
        normalize=False,
        y_log_scale=True,
        weight_mode="log_value",
        save_image=True,
        show=True,
    )


if __name__ == "__main__":
    main()
