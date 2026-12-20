from pathlib import Path
import sys

import matplotlib

from backend.src.config import get_config
from backend.src.io.paths import paths

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

matplotlib.use("TkAgg", force=True)

from frontend.plot.h_g_ratio import plot_g_ratio, plot_h_g_ratio_overview, plot_h_ratio


def save_h_and_g_plots(*, show: bool = False) -> dict[str, Path]:
    """
    Сохраняет теоретические графики H и G в images/h_and_g_plot/.

    Args:
        show: показать окна графиков.
    """

    resolver = paths(get_config())
    saved = {
        "h": resolver.h_and_g_image("h_ratio"),
        "g": resolver.h_and_g_image("g_ratio"),
        "overview": resolver.h_and_g_image("overview"),
    }
    plot_h_ratio(output_path=saved["h"], show=show)
    plot_g_ratio(output_path=saved["g"], show=show)
    plot_h_g_ratio_overview(output_path=saved["overview"], show=show)
    return saved


def main() -> None:
    save_h_and_g_plots(show=False)


if __name__ == "__main__":
    main()
