from enum import StrEnum


class Instrument(StrEnum):
    """
    Стем parquet сырого инструмента THEMIS/OMNI в каталоге data/ события.
    """

    EFI = "efi"
    FGM = "fgm"
    ESA_ION = "esa_ion"
    ESA_ELECTRON = "esa_electron"
    SSC = "ssc"
    STA = "sta"
    OMNI = "omn"
    MOM = "mom"


class DerivedDataset(StrEnum):
    """
    Стем производного parquet события (OMNI после короткой интерполяции, Shue, β).
    """

    OMNI_INTERPOLATED = "omn_interpolated"
    SHUE = "shue"
    BETA = "beta"


class EventDataset(StrEnum):
    """
    Стем итогового parquet события после интерполяции и подготовки H/G.
    """

    AVAILABLE = "available_data"
    PREPARED = "prepared_data"


class KyotoIndex(StrEnum):
    """
    Индекс Kyoto WDC.

    Каталог — backend/data/kyoto/{имя}_index/, parquet — {имя}.parquet.
    """

    AE = "ae"
    SYMH = "symh"


class DistributionParameter(StrEnum):
    """
    Величина полярного распределения на сетке L-MLT; входит в имя файла.
    """

    H = "H"
    G = "G"
    BETA = "Beta"


class Component(StrEnum):
    """
    Ось field-aligned базиса: f — вдоль поля, a — азимутальная, r — радиальная.
    """

    F = "f"
    A = "a"
    R = "r"


def distribution_parameter_key(
    parameter: DistributionParameter | str,
    component: Component | str | None = None,
) -> str:
    """
    Ключ колонки распределения: H_a, G_f или Beta.

    Args:
        parameter: величина H, G или Beta.
        component: ось базиса; для Beta не нужна.

    Returns:
        Ключ вида H_f или Beta.

    Raises:
        ValueError: для H или G не передана компонента.
    """

    resolved = DistributionParameter(parameter)
    if resolved is DistributionParameter.BETA:
        return "Beta"
    if component is None:
        raise ValueError(f"component is required for parameter {resolved}")
    return f"{resolved}_{Component(component)}"


class Reducer(StrEnum):
    """
    Способ агрегации значений в ячейке распределения L-MLT.
    """

    MEAN = "mean"
    MEDIAN = "median"
    Q25 = "q25"
    Q75 = "q75"
    STD = "std"
