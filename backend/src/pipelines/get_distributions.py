"""
Пайплайн распределений L–MLT по prepared_data.

Читает prepared_data, режет его на непрерывные промежутки и собирает
полярные распределения H, G и beta.

Этапы:
1. Загрузить prepared_data.parquet.
2. Разделить таблицу на промежутки по временным дырам.
3. Накопить сырые значения в ячейках сетки L–MLT.
4. Сохранить long-таблицы сырых значений.
5. Посчитать mean, median, q25 и q75 в каждой ячейке и сохранить карты.

Запуск:
    python -m backend.src.pipelines.get_distributions
"""

from backend.src.config import get_config
from backend.src.io.matrices import save_distribution_matrices, save_raw_distribution_long
from backend.src.io.names import Reducer
from backend.src.io.parquet import read_data_from_parquet
from backend.src.io.paths import EventDataset
from backend.src.log import get_logger
from backend.src.processing.distribution import Distributions
from backend.src.processing.utils.time_gaps import split_dataframe_by_time_gaps

logger = get_logger()
config = get_config()

logger.info("Этап 1. Загрузка prepared_data.parquet:")
prepared = read_data_from_parquet(config=config, source=EventDataset.PREPARED)
logger.info(f"Строк в prepared_data: {len(prepared)}")

logger.info("Этап 2. Разделение prepared_data на непрерывные промежутки:")
prepared_datasets = split_dataframe_by_time_gaps(prepared)
logger.info(f"Загружено датасетов: {len(prepared_datasets)}")

logger.info("Этап 3. Накопление сырых значений на сетке L–MLT:")
distribution_calculator = Distributions()
param_distr = distribution_calculator.collect(prepared_datasets)

logger.info("Этап 4. Сохранение long-таблиц сырых распределений:")
raw_long_paths = save_raw_distribution_long(config, param_distr.as_grids())
for parameter_name, raw_long_path in raw_long_paths.items():
    logger.info(f"Сохранены сырые распределения (long) для {parameter_name}: {raw_long_path}")

logger.info("Этап 5. Расчёт и сохранение сводных карт:")
reducers = [Reducer.MEAN, Reducer.MEDIAN, Reducer.Q25, Reducer.Q75]
for reducer in reducers:
    distribution_maps = distribution_calculator.build_maps(param_distr, reducer=reducer)
    saved_paths = save_distribution_matrices(config, distribution_maps, reducer=reducer)

    for parameter_name, path in saved_paths.items():
        logger.info(f"Сохранено распределение {parameter_name}: {path}")
