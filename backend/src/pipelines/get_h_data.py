"""
Пайплайн prepared_data: H, G, проекции E, X и V.

Читает available_data, режет его на непрерывные промежутки, считает
параметры каждого промежутка отдельно и склеивает результат в prepared_data.

Этапы:
1. Загрузить available_data. При interpolate=True сначала заново собрать его
   через get_available_data.
2. Разделить таблицу на промежутки по временным дырам: фильтр и тренд B
   нельзя считать через разрыв.
3. Для каждого промежутка отфильтровать E и V, построить field-aligned базис
   по тренду B, спроецировать измеренное E, конвективное поле X = −V×B и
   скорость V, затем посчитать H и G.
4. Склеить обработанные промежутки и сохранить prepared_data.parquet.

Колонки prepared_data.parquet:
Все колонки available_data сохраняются. GSM_Ex/Ey/Ez и GSM_Vix/Viy/Viz
здесь уже полосовой фильтр: края окна без полного фильтра отбрасываются,
поэтому строк меньше, чем в available_data.

Базис (f, a, r) строится по тренду B: f вдоль B, a в плоскости (r × B),
r = f × a наружу от Земли.

- H_f, H_a, H_r: параметр замороженности (E − X)² / (E² + X²) по осям
  базиса; диапазон [0, 2].
- G_f, G_a, G_r: доля измеренного поля |E| / sqrt(E² + X²) по осям
  базиса; диапазон [0, 1].
- E_f_meas, E_a_meas, E_r_meas: проекции отфильтрованного измеренного E
  на базис, мВ/м.
- X_f_conv, X_a_conv, X_r_conv: проекции конвективного поля X = −V×B
  на базис, мВ/м. V — отфильтрованная скорость ионов, B — измеренное FGM.
- V_f_meas, V_a_meas, V_r_meas: проекции отфильтрованной скорости ионов
  на базис, км/с.

Запуск:
    python -m backend.src.pipelines.get_h_data
"""

import pandas as pd

from backend.src.config import get_config
from backend.src.config.schemas import AppConfig
from backend.src.io.parquet import read_data_from_parquet, save_data_to_parquet
from backend.src.io.paths import EventDataset
from backend.src.log import get_logger
from backend.src.pipelines.get_available_data import run_get_available_data
from backend.src.processing import build_prepared_datasets
from backend.src.processing.utils.time_gaps import split_dataframe_by_time_gaps

logger = get_logger()


def run_get_h_data(
    config: AppConfig,
    *,
    interpolate: bool = False,
    use_noise_mask: bool = False,
    min_minutes: float = 25.0,
) -> pd.DataFrame:
    """
    Собирает prepared_data из available_data.

    Args:
        config: интервал, спутник, окна фильтра, пороги шума.
        interpolate: True — сначала пересобрать available_data;
            False — читать уже готовый available_data.parquet.
        use_noise_mask: True — маскировать H и G ниже порога шума.
        min_minutes: порог длительности, если available_data пересобирается.
    """

    logger.info("Этап 1. Загрузка available_data:")
    if interpolate:
        logger.info("Сначала пересобирается available_data.")
        run_get_available_data(
            config,
            interpolate=True,
            min_minutes=min_minutes,
        )

    available_data = read_data_from_parquet(config, EventDataset.AVAILABLE)
    logger.info(f"Строк в available_data: {len(available_data)}")

    logger.info("Этап 2. Разделение available_data на непрерывные промежутки:")
    intervals = split_dataframe_by_time_gaps(available_data)
    logger.info(f"Промежутков после разделения: {len(intervals)}")

    logger.info("Этап 3. Расчёт H, G, проекций E, X=−V×B и V по каждому промежутку:")
    prepared_datasets = build_prepared_datasets(
        intervals,
        config,
        use_noise=use_noise_mask,
    )
    logger.info(f"Подготовлено промежутков: {len(prepared_datasets)}")

    if not prepared_datasets:
        logger.info("После расчёта промежутков не осталось, prepared_data не записан.")
        return pd.DataFrame()

    logger.info("Этап 4. Склейка промежутков и сохранение prepared_data:")
    combined_prepared = pd.concat(prepared_datasets, ignore_index=True)
    output_path = save_data_to_parquet(config, combined_prepared, EventDataset.PREPARED)
    logger.info(f"prepared_data сохранён: {output_path}")
    logger.info(f"Строк: {len(combined_prepared)}")
    logger.info(f"Колонки: {list(combined_prepared.columns)}")
    return combined_prepared


def main() -> None:
    run_get_h_data(
        get_config(),
        interpolate=False,
        use_noise_mask=False,
    )


if __name__ == "__main__":
    main()
