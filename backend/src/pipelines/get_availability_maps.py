"""
Пайплайн полярных карт доступности инструментов.

Берёт орбиту SSC и CSV интервалов доступности, затем для каждой ячейки L-MLT
считает долю времени с данными: часы с данными делятся на всё время спутника
в этой ячейке.

Этапы:
1. Загрузить SSC.
2. Прочитать периоды SSC, STA, FGM, EFI, ESA, MOM, OMNI и общее пересечение.
3. Для каждого источника посчитать долю доступности в ячейках L-MLT.
4. Сохранить CSV карт в distributions/.

Запуск:
    python -m backend.src.pipelines.get_availability_maps
"""

from backend.src.config import get_config
from backend.src.config.schemas import AppConfig
from backend.src.io.matrices import save_named_matrix
from backend.src.io.names import Instrument
from backend.src.io.parquet import read_data_from_parquet
from backend.src.io.paths import paths
from backend.src.log import get_logger
from backend.src.processing.availability_matrix import availability_fraction_matrix, read_period_table

logger = get_logger()

AVAILABILITY_SOURCES: tuple[tuple[str, str], ...] = (
    (Instrument.SSC, "SSC"),
    (Instrument.STA, "STA"),
    (Instrument.FGM, "FGM"),
    (Instrument.EFI, "EFI"),
    (Instrument.ESA_ION, "ESA"),
    (Instrument.MOM, "MOM"),
    (Instrument.OMNI, "OMNI"),
    ("intersections", "Overall"),
)


def run_get_availability_maps(config: AppConfig) -> dict[str, str]:
    """
    Считает и сохраняет полярные карты доступности.

    Args:
        config: интервал, спутник и каталоги данных.

    Returns:
        Пути сохранённых CSV по ключу источника.
    """

    resolver = paths(config)
    logger.info("Этап 1. Загрузка орбиты SSC:")
    orbit = read_data_from_parquet(config, Instrument.SSC)
    logger.info(f"Строк SSC: {len(orbit)}")

    saved: dict[str, str] = {}
    logger.info("Этап 2-4. Расчёт и сохранение карт доступности:")
    for source, _label in AVAILABILITY_SOURCES:
        periods_path = resolver.intersection_periods() if source == "intersections" else resolver.availability_periods(source)
        periods = read_period_table(periods_path)
        matrix = availability_fraction_matrix(orbit, periods)
        output_path = save_named_matrix(resolver.availability_map(source), matrix)
        visited = matrix[matrix >= 0]
        mean_fraction = float(visited.mean()) if visited.size else 0.0
        logger.info(
            f"{source}: интервалов {len(periods)}, средняя доля {mean_fraction:.3f}, файл {output_path}"
        )
        saved[source] = str(output_path)
    return saved


def main() -> None:
    run_get_availability_maps(get_config())


if __name__ == "__main__":
    main()
