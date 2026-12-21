"""
Правила имён файлов и каталогов данных.

Событие и спутник читаются из конфига. Методам достаточно того,
что отличает файл: датасет, индекс, параметр распределения.
"""

from dataclasses import dataclass
from pathlib import Path

from backend.src.config.root import project_root
from backend.src.config.schemas import AppConfig
from backend.src.io.names import (
    Component,
    DerivedDataset,
    DistributionParameter,
    EventDataset,
    Instrument,
    KyotoIndex,
    Reducer,
    distribution_parameter_key,
)

__all__ = [
    "Component",
    "DerivedDataset",
    "DistributionParameter",
    "EventDataset",
    "Instrument",
    "KyotoIndex",
    "KyotoPaths",
    "PathResolver",
    "Reducer",
    "paths",
]

THEMIS_PREFIX = "THEMIS"
KYOTO_DIRNAME = "kyoto"
DYNAMICS_DIRNAME = "dynamics"
DATA_DIRNAME = "data"
EVENTS_DIRNAME = "events"
PERIODS_DIRNAME = "periods"
MATRICES_DIRNAME = "matrices"
DISTRIBUTIONS_DIRNAME = "distributions"
IMAGES_DIRNAME = "images"
AVAILABILITY_IMAGES_DIRNAME = "availability"
H_AND_G_IMAGES_DIRNAME = "h_and_g_plot"
COMPONENTS_IMAGES_DIRNAME = "components"
HISTOGRAM_IMAGES_DIRNAME = "histogram"
H_VS_G_IMAGES_DIRNAME = "h_vs_g"
H_RANGE_IMAGES_DIRNAME = "h_range"
H_INDEX_IMAGES_DIRNAME = "h_index"
AE_SECTOR_IMAGES_DIRNAME = "ae_sector"
H_PROB_IMAGES_DIRNAME = "h_prob"
INTERSECTIONS_STEM = "intersections"


def paths(config: AppConfig, *, root: Path | None = None) -> "PathResolver":
    """
    Собирает резолвер путей для текущего события и спутника.

    Args:
        config: параметры reading и каталогов данных.
        root: явный корень репозитория. Если не задан, определяется через project_root().
    """

    return PathResolver(config, root=root)


@dataclass(frozen=True, slots=True)
class KyotoPaths:
    """
    Пути индексов Kyoto WDC вне дерева события: backend/data/kyoto/{индекс}_index/.
    """

    _resolver: "PathResolver"

    def root_dir(self) -> Path:
        """
        Корень каталогов Kyoto: backend/data/kyoto/.
        """

        return (self._resolver.data_root_dir / KYOTO_DIRNAME).resolve()

    def index_dir(self, index: KyotoIndex) -> Path:
        """
        Каталог индекса: backend/data/kyoto/{index}_index/.

        Args:
            index: AE или SYM-H; в имя каталога подставляется значение enum.
        """

        return (self.root_dir() / f"{index}_index").resolve()

    def index_parquet(self, index: KyotoIndex) -> Path:
        """
        Готовый parquet индекса: .../{index}_index/{index}.parquet.

        Args:
            index: AE или SYM-H.
        """

        return (self.index_dir(index) / f"{index}.parquet").resolve()

    def source_dir(self, index: KyotoIndex) -> Path:
        """
        Каталог исходников индекса. Это тот же каталог, где лежит parquet.

        Args:
            index: AE или SYM-H.
        """

        return self.index_dir(index)

    def dynamics_dir(self) -> Path:
        """
        Каталог PNG динамики индексов: backend/data/kyoto/dynamics/.
        """

        return (self.root_dir() / DYNAMICS_DIRNAME).resolve()

    def dynamics_file(self, file_name: str) -> Path:
        """
        PNG-файл в каталоге динамики индексов.

        Args:
            file_name: имя файла, включая расширение.
        """

        return (self.dynamics_dir() / file_name).resolve()


@dataclass(frozen=True, slots=True)
class PathResolver:
    """
    Собирает пути артефактов текущего события и спутника.

    Интервал и спутник читаются из конфига. Методам достаточно того,
    что отличает файл: датасет, индекс, параметр распределения.

    Attributes:
        config: конфигурация приложения (интервал, спутник, каталоги данных).
        root: явный корень репозитория; иначе используется project_root().
    """

    config: AppConfig
    root: Path | None = None

    @property
    def project_root(self) -> Path:
        """
        Корень репозитория: явный root или результат project_root().
        """

        return (self.root or project_root()).resolve()

    @property
    def data_root_dir(self) -> Path:
        """
        Корень данных из конфига, обычно backend/data/.
        """

        return (self.project_root / self.config.paths.data_root).resolve()

    @property
    def events_root_dir(self) -> Path:
        """
        Каталог событий THEMIS: {data_root}/events/.
        """

        return (self.data_root_dir / EVENTS_DIRNAME).resolve()

    @property
    def event_id(self) -> str:
        """
        Идентификатор события YYYY-MM-DD_YYYY-MM-DD по reading.time_start и time_end.
        """

        start = self.config.reading.time_start
        end = self.config.reading.time_end
        return f"{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}"

    @property
    def satellite_id(self) -> str:
        """
        Идентификатор спутника THEMIS-X по reading.satellite.
        """

        return f"{THEMIS_PREFIX}-{self.config.reading.satellite.strip().upper()}"

    @property
    def event_dir(self) -> Path:
        """
        Корень артефактов события: .../events/{event_id}/{satellite_id}/.
        """

        return (self.events_root_dir / self.event_id / self.satellite_id).resolve()

    @property
    def data_dir(self) -> Path:
        """
        Каталог parquet датасетов события: .../data/.
        """

        return (self.event_dir / DATA_DIRNAME).resolve()

    @property
    def periods_dir(self) -> Path:
        """
        Каталог CSV интервалов доступности: .../periods/.
        """

        return (self.event_dir / PERIODS_DIRNAME).resolve()

    @property
    def matrices_dir(self) -> Path:
        """
        Каталог long-матриц распределений: .../matrices/.
        """

        return (self.event_dir / MATRICES_DIRNAME).resolve()

    @property
    def distributions_dir(self) -> Path:
        """
        Каталог сводных CSV распределений: .../distributions/.
        """

        return (self.event_dir / DISTRIBUTIONS_DIRNAME).resolve()

    @property
    def images_dir(self) -> Path:
        """
        Каталог PNG-графиков события: .../images/.
        """

        return (self.event_dir / IMAGES_DIRNAME).resolve()

    @property
    def availability_images_dir(self) -> Path:
        """
        Каталог полярных графиков доступности: .../images/availability/.
        """

        return (self.images_dir / AVAILABILITY_IMAGES_DIRNAME).resolve()

    @property
    def h_and_g_images_dir(self) -> Path:
        """
        Каталог теоретических графиков H и G: .../images/h_and_g_plot/.
        """

        return (self.images_dir / H_AND_G_IMAGES_DIRNAME).resolve()

    @property
    def components_images_dir(self) -> Path:
        """
        Каталог полярных карт компонент: .../images/components/.
        """

        return (self.images_dir / COMPONENTS_IMAGES_DIRNAME).resolve()

    @property
    def histogram_images_dir(self) -> Path:
        """
        Каталог гистограмм компонент: .../images/histogram/.
        """

        return (self.images_dir / HISTOGRAM_IMAGES_DIRNAME).resolve()

    @property
    def h_vs_g_images_dir(self) -> Path:
        """
        Каталог графиков зависимости H от G: .../images/h_vs_g/.
        """

        return (self.images_dir / H_VS_G_IMAGES_DIRNAME).resolve()

    @property
    def h_range_images_dir(self) -> Path:
        """
        Каталог сравнений малых и больших H: .../images/h_range/.
        """

        return (self.images_dir / H_RANGE_IMAGES_DIRNAME).resolve()

    @property
    def h_index_images_dir(self) -> Path:
        """
        Каталог гистограмм и полярных карт AE и SYM-H при малом H: .../images/h_index/.
        """

        return (self.images_dir / H_INDEX_IMAGES_DIRNAME).resolve()

    @property
    def ae_sector_images_dir(self) -> Path:
        """
        Каталог гистограмм H и G при заданном AE: .../images/ae_sector/.
        """

        return (self.images_dir / AE_SECTOR_IMAGES_DIRNAME).resolve()

    @property
    def h_prob_images_dir(self) -> Path:
        """
        Каталог условных вероятностей H по AE и SYM-H: .../images/h_prob/.
        """

        return (self.images_dir / H_PROB_IMAGES_DIRNAME).resolve()

    @property
    def kyoto(self) -> KyotoPaths:
        """
        Пути Kyoto WDC; не привязаны к событию.
        """

        return KyotoPaths(self)

    def dataset(self, name: str) -> Path:
        """
        Parquet датасета события: .../data/{name}.parquet.

        Args:
            name: стем файла, например EventDataset.AVAILABLE или Instrument.FGM.
        """

        return (self.data_dir / f"{name}.parquet").resolve()

    def availability_periods(self, source: str) -> Path:
        """
        CSV интервалов доступности: .../periods/{source}_availability_periods.csv.

        Args:
            source: стем источника, например Instrument.FGM или DerivedDataset.SHUE.
        """

        return (self.periods_dir / f"{source}_availability_periods.csv").resolve()

    def availability_map(self, source: str) -> Path:
        """
        CSV карты доступности источника на сетке L-MLT, доля от 0 до 1.

        Args:
            source: стем источника или intersections.
        """

        return (self.distributions_dir / f"availability_{source}.csv").resolve()

    def intersection_periods(self) -> Path:
        """
        CSV пересечения интервалов всех источников: .../periods/intersections_availability_periods.csv.
        """

        return (self.periods_dir / f"{INTERSECTIONS_STEM}_availability_periods.csv").resolve()

    def distribution_raw_long(
        self,
        parameter: DistributionParameter,
        component: Component | None = None,
    ) -> Path:
        """
        Long-parquet сырых значений в ячейках сетки.

        Для H и G имя файла — distribution_raw_long_{parameter}_{component}.parquet.
        Для Beta компонента не нужна: distribution_raw_long_Beta.parquet.

        Args:
            parameter: величина на сетке (H, G, Beta).
            component: ось field-aligned базиса; обязательна для H и G.

        Raises:
            ValueError: для H или G не передана component.
        """

        return self.distribution_raw_long_by_key(distribution_parameter_key(parameter, component))

    def distribution_raw_long_by_key(self, parameter_key: str) -> Path:
        """
        Long-parquet сырых значений по ключу колонки: H_f, Beta.

        Args:
            parameter_key: имя колонки из Distributions.build_maps.
        """

        return (self.matrices_dir / f"distribution_raw_long_{parameter_key}.parquet").resolve()

    def distribution_map(
        self,
        parameter: DistributionParameter,
        reducer: Reducer,
        *,
        component: Component | None = None,
    ) -> Path:
        """
        CSV сводного распределения на сетке L-MLT.

        Для H и G имя файла — distribution_{parameter}_{component}_{reducer}.csv.
        Для Beta компонента не нужна: distribution_Beta_{reducer}.csv.

        Args:
            parameter: величина на сетке.
            reducer: способ агрегации в ячейке.
            component: ось базиса; обязательна для H и G.

        Raises:
            ValueError: для H или G не передана component.
        """

        return self.distribution_map_by_key(distribution_parameter_key(parameter, component), reducer)

    def distribution_map_by_key(self, parameter_key: str, reducer: Reducer) -> Path:
        """
        CSV распределения по ключу колонки из Distributions.build_maps.

        Args:
            parameter_key: имя колонки, например H_f, Beta.
            reducer: способ агрегации в ячейке.
        """

        return (self.distributions_dir / f"distribution_{parameter_key}_{reducer}.csv").resolve()

    def distribution_count_map(
        self,
        parameter: DistributionParameter,
        component: Component | None = None,
    ) -> Path:
        """
        CSV числа точек в ячейках L-MLT для выбранной величины.

        Args:
            parameter: величина на сетке.
            component: ось базиса; обязательна для H и G.
        """

        return self.distribution_count_map_by_key(distribution_parameter_key(parameter, component))

    def distribution_count_map_by_key(self, parameter_key: str) -> Path:
        """
        CSV числа точек по ключу колонки: distribution_{key}_count.csv.

        Args:
            parameter_key: имя колонки, например H_f, Beta.
        """

        return (self.distributions_dir / f"distribution_{parameter_key}_count.csv").resolve()

    def distribution_sample_count_map(self) -> Path:
        """
        CSV числа строк prepared_data в ячейках L-MLT: distribution_N.csv.
        """

        return (self.distributions_dir / "distribution_N.csv").resolve()

    def distribution_dwell_map(self) -> Path:
        """
        CSV времени пребывания prepared_data в ячейках L-MLT, часы.
        """

        return (self.distributions_dir / "distribution_dwell_hours.csv").resolve()

    def distribution_samples(self) -> Path:
        """
        Узкая таблица prepared_data для гистограмм, фильтров по H и scatter.
        """

        return (self.matrices_dir / "distribution_samples.parquet").resolve()

    def heatmap_counts(self, x_key: str, y_key: str) -> Path:
        """
        Parquet сетки счётчиков парной тепловой карты.

        Args:
            x_key: величина по горизонтали, например G_a или beta.
            y_key: величина по вертикали, например H_a.
        """

        return (self.matrices_dir / f"heatmap_counts_{x_key}__{y_key}.parquet").resolve()

    def heatmap_edges(self, x_key: str, y_key: str) -> Path:
        """
        JSON границ бинов парной тепловой карты.

        Args:
            x_key: величина по горизонтали.
            y_key: величина по вертикали.
        """

        return (self.matrices_dir / f"heatmap_edges_{x_key}__{y_key}.json").resolve()

    def image(self, stem: str, *, suffix: str = ".png") -> Path:
        """
        PNG-график события: .../images/{stem}{suffix}.

        Args:
            stem: имя файла без расширения.
            suffix: расширение, по умолчанию .png.
        """

        return (self.images_dir / f"{stem}{suffix}").resolve()

    def availability_image(self, stem: str, *, suffix: str = ".png") -> Path:
        """
        PNG графика доступности: .../images/availability/{stem}{suffix}.

        Args:
            stem: имя файла без расширения.
            suffix: расширение, по умолчанию .png.
        """

        return (self.availability_images_dir / f"{stem}{suffix}").resolve()

    def h_and_g_image(self, stem: str, *, suffix: str = ".png") -> Path:
        """
        PNG теоретического графика H или G: .../images/h_and_g_plot/{stem}{suffix}.

        Args:
            stem: имя файла без расширения.
            suffix: расширение, по умолчанию .png.
        """

        return (self.h_and_g_images_dir / f"{stem}{suffix}").resolve()

    def component_image(self, stem: str, *, suffix: str = ".png") -> Path:
        """
        PNG полярной карты компоненты: .../images/components/{stem}{suffix}.

        Args:
            stem: имя файла без расширения.
            suffix: расширение, по умолчанию .png.
        """

        return (self.components_images_dir / f"{stem}{suffix}").resolve()

    def histogram_image(self, stem: str, *, suffix: str = ".png") -> Path:
        """
        PNG гистограммы: .../images/histogram/{stem}{suffix}.

        Args:
            stem: имя файла без расширения.
            suffix: расширение, по умолчанию .png.
        """

        return (self.histogram_images_dir / f"{stem}{suffix}").resolve()

    def h_vs_g_image(self, stem: str, *, suffix: str = ".png") -> Path:
        """
        PNG зависимости H от G: .../images/h_vs_g/{stem}{suffix}.

        Args:
            stem: имя файла без расширения.
            suffix: расширение, по умолчанию .png.
        """

        return (self.h_vs_g_images_dir / f"{stem}{suffix}").resolve()

    def h_range_image(self, stem: str, *, suffix: str = ".png") -> Path:
        """
        PNG сравнения областей H: .../images/h_range/{stem}{suffix}.

        Args:
            stem: имя файла без расширения.
            suffix: расширение, по умолчанию .png.
        """

        return (self.h_range_images_dir / f"{stem}{suffix}").resolve()

    def h_index_image(self, stem: str, *, suffix: str = ".png") -> Path:
        """
        PNG гистограммы или полярной карты индексов при малом H: .../images/h_index/{stem}{suffix}.

        Args:
            stem: имя файла без расширения.
            suffix: расширение, по умолчанию .png.
        """

        return (self.h_index_images_dir / f"{stem}{suffix}").resolve()

    def ae_sector_image(self, stem: str, *, suffix: str = ".png") -> Path:
        """
        PNG гистограммы H или G при заданном AE: .../images/ae_sector/{stem}{suffix}.

        Args:
            stem: имя файла без расширения.
            suffix: расширение, по умолчанию .png.
        """

        return (self.ae_sector_images_dir / f"{stem}{suffix}").resolve()

    def h_prob_image(self, stem: str, *, suffix: str = ".png") -> Path:
        """
        PNG условной вероятности H по индексу: .../images/h_prob/{stem}{suffix}.

        Args:
            stem: имя файла без расширения.
            suffix: расширение, по умолчанию .png.
        """

        return (self.h_prob_images_dir / f"{stem}{suffix}").resolve()
