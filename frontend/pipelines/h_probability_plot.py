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

from frontend.plot.h_probability import (
    plot_h_probability,
    plot_h_probability_overview,
)

H_PROB_CASES: tuple[tuple[str, str], ...] = (
    ("H_a", "Ha"),
    ("H_r", "Hr"),
)


def save_h_probability_plots(
    config: AppConfig,
    *,
    show: bool = False,
) -> list[Path]:
    """
    Сохраняет графики условной вероятности диапазонов H
    в зависимости от AE и SYM-H.

    Args:
        config: событие, спутник и пути данных.
        show: показать окна графиков.
    """

    resolver = paths(config)
    samples = pd.read_parquet(
        resolver.distribution_samples(),
        columns=["H_a", "H_r", "AE", "SYMH"],
    )
    saved: list[Path] = []
    for h_column, title_key in H_PROB_CASES:
        output_path = resolver.h_prob_image(f"{title_key}_probability")
        plot_h_probability(
            samples,
            h_column=h_column,
            title_key=title_key,
            satellite_id=resolver.satellite_id,
            output_path=output_path,
            show=show,
        )
        saved.append(output_path)

    overview_path = resolver.h_prob_image("overview")
    plot_h_probability_overview(
        samples,
        satellite_id=resolver.satellite_id,
        output_path=overview_path,
        show=show,
    )
    saved.append(overview_path)
    return saved


def main() -> None:
    save_h_probability_plots(get_config(), show=False)


if __name__ == "__main__":
    main()
