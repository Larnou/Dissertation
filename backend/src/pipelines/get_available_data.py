"""
Пайплайн available_data: общая интерполированная таблица измерений.

Собирает сырые ряды THEMIS, OMNI и индексы Kyoto в один датасет, где каждая
строка лежит внутри окна с полным набором нужных измерений.

Этапы:
1. Прочитать сырые parquet инструментов и сырой OMNI.
2. Закрыть короткие внутренние дыры OMNI и сохранить omn_interpolated.
   Сырой omn не перезаписывается.
3. Найти интервалы доступности SSC, STA, EFI, FGM, ESA, OMNI и MOM
   и взять их общее пересечение.
4. В каждом общем окне склеить измерения и добавить FP и Bz_GSM
   из omn_interpolated.
5. Интерполировать поля по времени внутри окна.
6. Посчитать радиус магнетопаузы r.
7. Оставить строки с L >= 4 и L <= r.
8. Дописать AE и SYM-H. На отбор окон индексы не влияют.
9. Посчитать beta и density.
10. Склеить окна и сохранить available_data.parquet.

Колонки available_data.parquet:
- Time: метка времени UTC.
- Latitude, Longitude: широта и долгота аппарата в GSM, градусы.
- L: параметр Мак-Илвейна.
- GSM_X, GSM_Y, GSM_Z: координаты аппарата в GSM, км.
- GSM_Bx, GSM_By, GSM_Bz: магнитное поле FGM в GSM, нТл.
- GSM_Vix, GSM_Viy, GSM_Viz: скорость ионов ESA в GSM, км/с.
- GSM_Ex, GSM_Ey, GSM_Ez: электрическое поле EFI в GSM, мВ/м.
- GSM_Vsx, GSM_Vsy, GSM_Vsz: скорость аппарата в GSM, км/с.
- FP: динамическое давление солнечного ветра OMNI, нПа.
- Bz_GSM: Bz солнечного ветра OMNI в GSM, нТл.
- Ion_pressure: полное ионное давление MOM, эВ/см³.
- Ion_density: концентрация ионов MOM, см⁻³.
- MLT: магнитное местное время, часы; считается из Longitude.
- r: радиус магнетопаузы Shue в направлении аппарата, R_E.
- AE: индекс Kyoto AE, нТл; интерполирован на сетку Time.
- SYMH: индекс Kyoto SYM-H, нТл; интерполирован на сетку Time.
- density: копия Ion_density, см⁻³.
- beta: плазменный параметр P_kin / P_mag.

Запуск:
    python -m backend.src.pipelines.get_available_data
"""

from datetime import timedelta

import numpy as np
import pandas as pd

from backend.src.config import get_config
from backend.src.config.schemas import AppConfig
from backend.src.io import DataDownloading
from backend.src.io.parquet import read_data_from_parquet, save_data_to_parquet
from backend.src.io.paths import DerivedDataset, EventDataset, Instrument, KyotoIndex, paths
from backend.src.log import get_logger
from backend.src.log.progress import progress_bar
from backend.src.processing import AvailabilityIntervals
from backend.src.processing.core import intersect_many, summarize_intervals
from backend.src.processing.interpolation.add_ae_index import interpolate_ae_index
from backend.src.processing.interpolation.add_symh_index import interpolate_symh_index
from backend.src.processing.interpolation.df_interpolator import DFInterpolator
from backend.src.processing.interpolation.interpolate_omn_dataset import interpolate_omn_dataset
from backend.src.processing.io.intervals_storage import save_intersections_periods
from backend.src.processing.services.build_beta_dataset import add_beta_and_density
from backend.src.processing.services.build_shue_dataset import (
    add_magnetopause_radius,
    filter_inside_magnetosphere,
)
from backend.src.processing.services.filter_by_min_duration import filter_datasets_by_min_duration
from backend.src.processing.utils.time_gaps import split_dataframe_by_time_gaps

logger = get_logger()

REQUIRED_MEASUREMENT_COLUMNS: tuple[str, ...] = (
    "GSM_X",
    "GSM_Y",
    "GSM_Z",
    "L",
    "Longitude",
    "GSM_Bx",
    "GSM_By",
    "GSM_Bz",
    "GSM_Ex",
    "GSM_Ey",
    "GSM_Ez",
    "GSM_Vix",
    "GSM_Viy",
    "GSM_Viz",
    "GSM_Vsx",
    "GSM_Vsy",
    "GSM_Vsz",
    "FP",
    "Bz_GSM",
    "Ion_pressure",
    "Ion_density",
)


def drop_incomplete_measurements(dataframe: pd.DataFrame) -> pd.DataFrame:
    """
    Удаляет строки, где после интерполяции нет полного набора измерений.

    Args:
        dataframe: окно после склейки и интерполяции по времени.
    """

    missing = [column for column in REQUIRED_MEASUREMENT_COLUMNS if column not in dataframe.columns]
    if missing:
        raise KeyError(f"В окне нет обязательных колонок: {missing}")

    finite = np.ones(len(dataframe), dtype=bool)
    for column in REQUIRED_MEASUREMENT_COLUMNS:
        finite &= np.isfinite(pd.to_numeric(dataframe[column], errors="coerce").to_numpy(dtype=float))
    return dataframe.loc[finite].reset_index(drop=True)


def _load_kyoto_index(config: AppConfig, index: KyotoIndex) -> pd.DataFrame:
    """
    Читает parquet индекса Kyoto для текущего набора данных.
    """

    path = paths(config).kyoto.index_parquet(index)
    if not path.exists():
        raise FileNotFoundError(f"Не найден индекс Kyoto: {path}")
    return pd.read_parquet(path)


def _process_overlap(
    interpolator: DFInterpolator,
    overlap: tuple,
    *,
    ae_data: pd.DataFrame,
    symh_data: pd.DataFrame,
    min_minutes: float,
) -> list[pd.DataFrame]:
    """
    Собирает одно общее окно: склейка, интерполяция, r, фильтр, индексы и β.
    """

    window = interpolator.interpolate(overlap=overlap)
    window = drop_incomplete_measurements(window)
    if window.empty:
        return []

    window = add_magnetopause_radius(window)
    window = filter_inside_magnetosphere(window)
    if window.empty:
        return []

    pieces = split_dataframe_by_time_gaps(window)
    pieces = filter_datasets_by_min_duration(pieces, min_minutes=min_minutes)

    processed: list[pd.DataFrame] = []
    for piece in pieces:
        with_indices = interpolate_ae_index(available_data=piece, ae_data=ae_data)
        with_indices = interpolate_symh_index(available_data=with_indices, symh_data=symh_data)
        processed.append(add_beta_and_density(with_indices))
    return processed


def run_get_available_data(
    config: AppConfig,
    *,
    load_from_cdaweb: bool = False,
    interpolate: bool = True,
    min_overlap: timedelta = timedelta(hours=1),
    min_minutes: float = 25.0,
) -> list[pd.DataFrame]:
    """
    Собирает available_data из сырых измерений по согласованному порядку шагов.

    Args:
        config: интервал, спутник, каталоги.
        load_from_cdaweb: True — качать с CDAWeb; False — читать parquet события.
        interpolate: True — заново собрать и записать available_data;
            False — прочитать уже готовый parquet.
        min_overlap: минимальная длина общего окна источников.
        min_minutes: отбросить куски короче этого порога после фильтра L и r.
    """

    if not interpolate:
        loaded = split_dataframe_by_time_gaps(read_data_from_parquet(config, EventDataset.AVAILABLE))
        logger.info("Данные загружены с диска без повторной сборки.")
        return loaded

    loader = DataDownloading(config, load_from_cdaweb=load_from_cdaweb)
    source = "CDAweb" if load_from_cdaweb else "диска"
    logger.info(f"Загрузка данных с {source}:")

    ssc_data = loader.get_ssc_data()
    fgm_data = loader.get_fgm_data()
    esa_ion_data = loader.get_esa_data(particle="ion")
    efi_data = loader.get_efi_data()
    sta_data = loader.get_sta_data()
    mom_data = loader.get_mom_data()
    omn_raw = loader.get_omn_data()
    omn_interpolated = interpolate_omn_dataset(omn_data=omn_raw)
    omn_interpolated_path = save_data_to_parquet(config, omn_interpolated, DerivedDataset.OMNI_INTERPOLATED)
    logger.info(f"OMNI с короткими дырами сохранён: {omn_interpolated_path}")

    availability = AvailabilityIntervals(config, show_progress=False)
    logger.info("Получение интервалов доступности:")
    sources = (
        (Instrument.SSC, ssc_data),
        (Instrument.STA, sta_data),
        (Instrument.EFI, efi_data),
        (Instrument.FGM, fgm_data),
        (Instrument.ESA_ION, esa_ion_data),
        (Instrument.OMNI, omn_interpolated),
        (Instrument.MOM, mom_data),
    )
    interval_groups = []
    for source, dataframe in sources:
        intervals = availability.from_dataframe(dataframe, source)
        interval_groups.append(intervals)
        logger.info(f"{source}: интервалов доступности {len(intervals)}")

    logger.info("Получение общего набора доступных периодов:")
    overlaps = intersect_many(interval_groups=interval_groups, min_duration=min_overlap)
    save_intersections_periods(intervals=overlaps, config=config)
    summary = summarize_intervals(overlaps)
    if summary["count"]:
        first_start, first_end = summary["first"]
        last_start, last_end = summary["last"]
        logger.info(
            f"Общих окон: {summary['count']}; "
            f"первое {first_start} — {first_end}; "
            f"последнее {last_start} — {last_end}"
        )
    else:
        logger.info("Общих окон: 0")

    if not overlaps:
        logger.info("Общих окон нет, available_data не записан.")
        return []

    ae_data = _load_kyoto_index(config, KyotoIndex.AE)
    symh_data = _load_kyoto_index(config, KyotoIndex.SYMH)
    interpolator = DFInterpolator(
        dataframes=[
            ssc_data,
            fgm_data,
            esa_ion_data,
            efi_data,
            sta_data,
            omn_interpolated,
            mom_data,
        ]
    )

    windows: list[pd.DataFrame] = []
    logger.info("Склейка, интерполяция и расчёт производных по окнам:")
    for overlap in progress_bar(overlaps, desc="[available] окна доступности"):
        windows.extend(
            _process_overlap(
                interpolator,
                overlap,
                ae_data=ae_data,
                symh_data=symh_data,
                min_minutes=min_minutes,
            )
        )

    logger.info(f"Количество доступных окон: {len(windows)}")
    if not windows:
        logger.info("После фильтрации окон не осталось, available_data не записан.")
        return []

    combined = pd.concat(windows, ignore_index=True)
    output_path = save_data_to_parquet(config, combined, EventDataset.AVAILABLE)
    logger.info(f"available_data сохранён: {output_path}")
    logger.info(f"Колонки: {list(combined.columns)}")
    return windows


def main() -> None:
    run_get_available_data(
        get_config(),
        load_from_cdaweb=False,
        interpolate=True,
    )


if __name__ == "__main__":
    main()
