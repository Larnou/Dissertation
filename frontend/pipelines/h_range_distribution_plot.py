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

from frontend.plot.h_range_distribution import (
    EXCLUDE_H_MAX,
    EXCLUDE_H_MIN,
    occurrence_matrix,
    plot_h_exclusion_histogram,
    plot_h_range_mlt_histograms,
    plot_h_range_polar_comparison,
    select_h_mask,
    select_h_wing,
)

H_RANGE_CASES: tuple[tuple[str, str], ...] = (
    ("H_a", "Ha"),
    ("H_r", "Hr"),
)


def _bound_stem(value: float) -> str:
    """
    Готовит границу H для имени файла: 0.7 → 0-7.
    """

    return f"{value:g}".replace("-", "m").replace(".", "-")


def save_h_range_distributions(
    config: AppConfig,
    *,
    show: bool = False,
    h_min: float = EXCLUDE_H_MIN,
    h_max: float = EXCLUDE_H_MAX,
) -> list[Path]:
    """
    Сохраняет гистограммы и полярные карты для малого и большого H,
    а также рисунки с исключённой средней полосой H.

    Args:
        config: событие, спутник и пути данных.
        show: показать окна графиков.
        h_min: верхняя граница нижнего крыла; по умолчанию 0.7.
        h_max: нижняя граница верхнего крыла; по умолчанию 1.3.
    """

    resolver = paths(config)
    samples = pd.read_parquet(
        resolver.distribution_samples(),
        columns=["L_bin", "MLT_bin", "H_a", "H_r"],
    )
    saved: list[Path] = []
    for h_column, title_key in H_RANGE_CASES:
        hist_path = resolver.h_range_image(f"{title_key}_low_high_hist")
        plot_h_range_mlt_histograms(
            samples,
            h_column=h_column,
            title_key=title_key,
            satellite_id=resolver.satellite_id,
            output_path=hist_path,
            show=show,
        )
        saved.append(hist_path)

        low_matrix = occurrence_matrix(samples, select_h_mask(samples[h_column], mode="low"))
        high_matrix = occurrence_matrix(samples, select_h_mask(samples[h_column], mode="high"))
        polar_path = resolver.h_range_image(f"{title_key}_low_high_polar")
        plot_h_range_polar_comparison(
            low_matrix,
            high_matrix,
            title_key=title_key,
            satellite_id=resolver.satellite_id,
            output_path=polar_path,
            show=show,
            vmax=1.0,
        )
        saved.append(polar_path)

        bound_part = f"{_bound_stem(h_min)}_{_bound_stem(h_max)}"
        exclude_path = resolver.h_range_image(f"{title_key}_exclude_{bound_part}_hist")
        plot_h_exclusion_histogram(
            samples,
            h_column=h_column,
            title_key=title_key,
            satellite_id=resolver.satellite_id,
            h_min=h_min,
            h_max=h_max,
            output_path=exclude_path,
            show=show,
        )
        saved.append(exclude_path)

        low_mask = select_h_wing(samples[h_column], h_min=h_min, h_max=h_max, mode="low")
        high_mask = select_h_wing(samples[h_column], h_min=h_min, h_max=h_max, mode="high")
        wing_hist_path = resolver.h_range_image(f"{title_key}_wings_{bound_part}_hist")
        plot_h_range_mlt_histograms(
            samples,
            h_column=h_column,
            title_key=title_key,
            satellite_id=resolver.satellite_id,
            output_path=wing_hist_path,
            show=show,
            low_mask=low_mask,
            high_mask=high_mask,
            low_label=f"(a)  {title_key} ≤ {h_min:g}",
            high_label=f"(b)  {title_key} ≥ {h_max:g}",
        )
        saved.append(wing_hist_path)

        wing_polar_path = resolver.h_range_image(f"{title_key}_wings_{bound_part}_polar")
        plot_h_range_polar_comparison(
            occurrence_matrix(samples, low_mask),
            occurrence_matrix(samples, high_mask),
            title_key=title_key,
            satellite_id=resolver.satellite_id,
            output_path=wing_polar_path,
            show=show,
            vmax=1.0,
            low_label=f"(a)  {title_key} ≤ {h_min:g}",
            high_label=f"(b)  {title_key} ≥ {h_max:g}",
        )
        saved.append(wing_polar_path)
    return saved


def main() -> None:
    save_h_range_distributions(get_config(), show=False)


if __name__ == "__main__":
    main()
