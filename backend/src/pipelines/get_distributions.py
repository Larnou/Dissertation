"""
Пайплайн распределений по prepared_data.

Читает один датасет prepared_data, где уже есть все параметры точки,
и собирает заранее посчитанные продукты для отрисовки.

Этапы:
1. Загрузить prepared_data.parquet.
2. Разделить таблицу на промежутки по временным дырам.
3. Накопить сырые значения H, G и beta в ячейках сетки L–MLT.
4. Сохранить long-таблицы сырых значений и узкую выборку distribution_samples.
5. Посчитать mean, median, q25, q75 и число точек в каждой ячейке.
6. Посчитать время пребывания и число строк в ячейках L–MLT.
7. Посчитать парные сетки H–G, beta–H и |E|–|X| для компонент f, a, r.
8. Удалить устаревшие файлы J_*.

Выходные файлы:
- distributions/distribution_{H|G}_{f|a|r}_{mean|median|q25|q75}.csv
- distributions/distribution_Beta_{mean|median|q25|q75}.csv
- distributions/distribution_{H|G}_{f|a|r}_count.csv и distribution_Beta_count.csv
- distributions/distribution_N.csv: число строк prepared_data в ячейке
- distributions/distribution_dwell_hours.csv: время пребывания в ячейке, часы
- matrices/distribution_raw_long_{H|G}_{f|a|r}.parquet и distribution_raw_long_Beta.parquet
- matrices/distribution_samples.parquet: L, MLT, H, G, beta, AE, SYMH, E, X, V
- matrices/heatmap_counts_{x}__{y}.parquet и heatmap_edges_{x}__{y}.json

Пустая ячейка карт L–MLT помечена −1.

Запуск:
    python -m backend.src.pipelines.get_distributions
"""

from backend.src.config import get_config
from backend.src.config.schemas import AppConfig
from backend.src.io.matrices import (
    remove_legacy_current_distributions,
    save_count_matrices,
    save_distribution_matrices,
    save_distribution_samples,
    save_heatmap_grids,
    save_named_matrix,
    save_raw_distribution_long,
)
from backend.src.io.names import Reducer
from backend.src.io.parquet import read_data_from_parquet
from backend.src.io.paths import EventDataset, paths
from backend.src.log import get_logger
from backend.src.processing.distribution import Distributions
from backend.src.processing.heatmap_grid import build_prepared_heatmaps
from backend.src.processing.satellite_matrix import SatelliteMatrix
from backend.src.processing.utils.time_gaps import split_dataframe_by_time_gaps

logger = get_logger()


def run_get_distributions(config: AppConfig) -> None:
    """
    Собирает распределения и парные сетки из prepared_data.

    Args:
        config: интервал, спутник и каталоги данных.
    """

    resolver = paths(config)

    logger.info("Этап 1. Загрузка prepared_data.parquet:")
    prepared = read_data_from_parquet(config=config, source=EventDataset.PREPARED)
    logger.info(f"Строк в prepared_data: {len(prepared)}")

    logger.info("Этап 2. Разделение prepared_data на непрерывные промежутки:")
    prepared_datasets = split_dataframe_by_time_gaps(prepared)
    logger.info(f"Загружено датасетов: {len(prepared_datasets)}")

    logger.info("Этап 3. Накопление сырых значений на сетке L–MLT:")
    distribution_calculator = Distributions()
    param_distr = distribution_calculator.collect(prepared_datasets)

    logger.info("Этап 4. Сохранение long-таблиц и узкой выборки:")
    raw_long_paths = save_raw_distribution_long(
        config,
        frames=distribution_calculator.to_long_frames(prepared),
    )
    for parameter_name, raw_long_path in raw_long_paths.items():
        logger.info(f"Сохранены сырые распределения (long) для {parameter_name}: {raw_long_path}")
    samples_path = save_distribution_samples(config, distribution_calculator.samples_frame(prepared))
    logger.info(f"Сохранена узкая выборка: {samples_path}")

    logger.info("Этап 5. Расчёт и сохранение сводных карт:")
    reducers = [Reducer.MEAN, Reducer.MEDIAN, Reducer.Q25, Reducer.Q75]
    for reducer in reducers:
        distribution_maps = distribution_calculator.build_maps(param_distr, reducer=reducer)
        saved_paths = save_distribution_matrices(config, distribution_maps, reducer=reducer)
        for parameter_name, path in saved_paths.items():
            logger.info(f"Сохранено распределение {parameter_name}: {path}")

    count_paths = save_count_matrices(config, distribution_calculator.build_count_maps(param_distr))
    for parameter_name, path in count_paths.items():
        logger.info(f"Сохранено число точек {parameter_name}: {path}")

    logger.info("Этап 6. Карты покрытия выборки:")
    sample_count_path = save_named_matrix(
        resolver.distribution_sample_count_map(),
        distribution_calculator.sample_count_map(prepared),
    )
    logger.info(f"Сохранено число строк в ячейках: {sample_count_path}")
    dwell_path = save_named_matrix(
        resolver.distribution_dwell_map(),
        SatelliteMatrix(prepared, "prepared_data").dwell_matrix_from_mlt(prepared_datasets),
    )
    logger.info(f"Сохранено время пребывания: {dwell_path}")

    logger.info("Этап 7. Парные сетки H–G, beta–H и |E|–|X|:")
    heatmap_paths = save_heatmap_grids(config, build_prepared_heatmaps(prepared))
    for counts_path, edges_path in heatmap_paths:
        logger.info(f"Сохранена парная сетка: {counts_path.name}, {edges_path.name}")

    logger.info("Этап 8. Удаление устаревших файлов J_*:")
    removed = remove_legacy_current_distributions(config)
    if removed:
        for path in removed:
            logger.info(f"Удалён устаревший файл: {path}")
    else:
        logger.info("Устаревших файлов J_* не найдено.")


def main() -> None:
    run_get_distributions(get_config())


if __name__ == "__main__":
    main()
