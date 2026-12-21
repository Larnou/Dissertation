from pathlib import Path
import sys

import matplotlib
import pandas as pd

from backend.src.config import get_config
from backend.src.config.schemas import AppConfig
from backend.src.io.paths import paths

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

matplotlib.use("TkAgg", force=True)

from frontend.plot.ae_sector_histogram import (
    DEFAULT_AE_MAX,
    DEFAULT_AE_MIN,
    plot_ae_sector_histograms,
)

AE_SECTOR_CASES: tuple[tuple[str, str, float, float, float, float, str, int], ...] = (
    ("H_a", "Ha", 0.0, 2.0, 0.05, 0.25, "upper right", 2),
    ("H_r", "Hr", 0.0, 2.0, 0.05, 0.25, "upper right", 2),
    ("G_a", "Ga", 0.0, 1.0, 0.025, 0.10, "upper left", 3),
    ("G_r", "Gr", 0.0, 1.0, 0.025, 0.10, "upper left", 3),
)


def _bound_stem(value: float) -> str:
    """
    Готовит границу AE для имени файла: 200 → 200.
    """

    return f"{value:g}".replace("-", "m").replace(".", "-")


def save_ae_sector_histograms(
    config: AppConfig,
    *,
    ae_min: float = DEFAULT_AE_MIN,
    ae_max: float = DEFAULT_AE_MAX,
    show: bool = False,
) -> list[Path]:
    """
    Сохраняет гистограммы Ha, Hr, Ga и Gr в утреннем и вечернем секторах
    для моментов с AE внутри заданного окна.

    Args:
        config: событие, спутник и пути данных.
        ae_min: нижняя граница AE, нТл; по умолчанию 200.
        ae_max: верхняя граница AE, нТл; по умолчанию 400.
        show: показать окна графиков.
    """

    resolver = paths(config)
    samples = pd.read_parquet(
        resolver.distribution_samples(),
        columns=["MLT_bin", "AE", "H_a", "H_r", "G_a", "G_r"],
    )
    saved: list[Path] = []
    window = f"{_bound_stem(ae_min)}_{_bound_stem(ae_max)}"
    for (
        value_column,
        title_key,
        x_min,
        x_max,
        bin_step,
        major_tick,
        legend_loc,
        quartile_digits,
    ) in AE_SECTOR_CASES:
        output_path = resolver.ae_sector_image(f"{title_key}_morning_evening_AE_{window}")
        plot_ae_sector_histograms(
            samples,
            value_column=value_column,
            title_key=title_key,
            satellite_id=resolver.satellite_id,
            ae_min=ae_min,
            ae_max=ae_max,
            x_min=x_min,
            x_max=x_max,
            bin_step=bin_step,
            major_tick=major_tick,
            legend_loc=legend_loc,
            quartile_digits=quartile_digits,
            output_path=output_path,
            show=show,
        )
        saved.append(output_path)
    return saved


def main() -> None:
    save_ae_sector_histograms(
        get_config(),
        ae_min=DEFAULT_AE_MIN,
        ae_max=DEFAULT_AE_MAX,
        show=False,
    )


if __name__ == "__main__":
    main()
