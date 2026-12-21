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

from frontend.plot.h_index_histogram import (
    DEFAULT_H_THRESHOLD,
    plot_h_index_histograms,
    select_h_below_threshold,
)
from frontend.plot.h_index_polar import median_index_matrix, plot_h_index_polar_medians

H_INDEX_CASES: tuple[tuple[str, str], ...] = (
    ("H_a", "Ha"),
    ("H_r", "Hr"),
)


def _threshold_stem(threshold: float) -> str:
    """
    Готовит порог для имени файла: 0.2 → 0-2.
    """

    return f"{threshold:g}".replace("-", "m").replace(".", "-")


def save_h_index_histograms(
    config: AppConfig,
    *,
    threshold: float = DEFAULT_H_THRESHOLD,
    show: bool = False,
) -> list[Path]:
    """
    Сохраняет гистограммы и полярные карты медиан AE и SYM-H
    для моментов, где H не выше порога.

    Args:
        config: событие, спутник и пути данных.
        threshold: порог H; по умолчанию 0.2.
        show: показать окна графиков.
    """

    resolver = paths(config)
    samples = pd.read_parquet(
        resolver.distribution_samples(),
        columns=["L_bin", "MLT_bin", "H_a", "H_r", "AE", "SYMH"],
    )
    saved: list[Path] = []
    threshold_part = _threshold_stem(threshold)
    for h_column, title_key in H_INDEX_CASES:
        output_path = resolver.h_index_image(f"{title_key}_le_{threshold_part}_indices")
        plot_h_index_histograms(
            samples,
            h_column=h_column,
            title_key=title_key,
            satellite_id=resolver.satellite_id,
            threshold=threshold,
            output_path=output_path,
            show=show,
        )
        saved.append(output_path)

        selected = select_h_below_threshold(samples[h_column], threshold)
        polar_path = resolver.h_index_image(f"{title_key}_le_{threshold_part}_indices_polar")
        plot_h_index_polar_medians(
            median_index_matrix(samples, selected, "AE"),
            median_index_matrix(samples, selected, "SYMH"),
            title_key=title_key,
            satellite_id=resolver.satellite_id,
            threshold=threshold,
            output_path=polar_path,
            show=show,
        )
        saved.append(polar_path)
    return saved


def main() -> None:
    save_h_index_histograms(get_config(), threshold=DEFAULT_H_THRESHOLD, show=False)


if __name__ == "__main__":
    main()
