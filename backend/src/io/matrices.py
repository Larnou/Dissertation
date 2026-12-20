from collections.abc import Mapping
from pathlib import Path

import numpy as np
import pandas as pd

from backend.src.config.schemas import AppConfig
from backend.src.io.names import Reducer
from backend.src.io.paths import paths
from backend.src.processing.heatmap_grid import HeatmapGrid, save_heatmap_grid


def save_distribution_matrix(
    config: AppConfig,
    matrix: np.ndarray,
    parameter_key: str,
    reducer: Reducer | str,
) -> Path:
    """
    Сохраняет одну матрицу распределения в CSV в каталоге distributions/.
    """

    resolved_reducer = Reducer(reducer) if isinstance(reducer, str) else reducer
    path = paths(config).distribution_map_by_key(parameter_key, resolved_reducer)
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(matrix).to_csv(path, index=False)
    return path


def save_distribution_matrices(
    config: AppConfig,
    distributions: dict[str, np.ndarray],
    reducer: Reducer | str,
) -> dict[str, Path]:
    """
    Сохраняет набор матриц распределений и возвращает пути к файлам.
    """

    saved_paths: dict[str, Path] = {}
    for parameter_key, matrix in distributions.items():
        saved_paths[parameter_key] = save_distribution_matrix(
            config=config,
            matrix=matrix,
            parameter_key=parameter_key,
            reducer=reducer,
        )
    return saved_paths


def save_count_matrices(config: AppConfig, counts: dict[str, np.ndarray]) -> dict[str, Path]:
    """
    Сохраняет карты числа точек в ячейках L–MLT.

    Args:
        config: конфиг с путями события.
        counts: матрицы по ключу колонки, например H_f или Beta.
    """

    resolver = paths(config)
    saved_paths: dict[str, Path] = {}
    for parameter_key, matrix in counts.items():
        path = resolver.distribution_count_map_by_key(parameter_key)
        path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(matrix).to_csv(path, index=False)
        saved_paths[parameter_key] = path
    return saved_paths


def save_named_matrix(path: Path, matrix: np.ndarray) -> Path:
    """
    Сохраняет произвольную матрицу L–MLT в CSV.

    Args:
        path: полный путь выходного файла.
        matrix: сетка 16×24.
    """

    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(matrix).to_csv(path, index=False)
    return path


def save_raw_distribution_long(
    config: AppConfig,
    grids: Mapping[str, list] | None = None,
    frames: Mapping[str, pd.DataFrame] | None = None,
) -> dict[str, Path]:
    """
    Сохраняет исходные значения распределений в long-формате.

    Args:
        config: конфиг с путями события.
        grids: сетки по ключу колонки (H_f, Beta, ...).
        frames: уже собранные long-таблицы по тем же ключам.
    """

    if frames is None and grids is None:
        raise ValueError("Need grids or frames to save raw distributions.")

    resolver = paths(config)
    saved_paths: dict[str, Path] = {}
    if frames is not None:
        for parameter_key, frame in frames.items():
            path = resolver.distribution_raw_long_by_key(parameter_key)
            path.parent.mkdir(parents=True, exist_ok=True)
            frame.to_parquet(path, index=False)
            saved_paths[parameter_key] = path
        return saved_paths

    for parameter_key, grid in grids.items():
        path = resolver.distribution_raw_long_by_key(parameter_key)
        path.parent.mkdir(parents=True, exist_ok=True)
        rows: list[dict[str, float | int | str]] = []
        for l_index, l_row in enumerate(grid):
            for mlt_index, values in enumerate(l_row):
                for value in values:
                    rows.append(
                        {
                            "parameter": parameter_key,
                            "L_bin": l_index,
                            "MLT_bin": mlt_index,
                            "value": float(value),
                        }
                    )
        pd.DataFrame(rows, columns=["parameter", "L_bin", "MLT_bin", "value"]).to_parquet(path, index=False)
        saved_paths[parameter_key] = path
    return saved_paths


def save_distribution_samples(config: AppConfig, samples: pd.DataFrame) -> Path:
    """
    Сохраняет узкую таблицу параметров для фронтенда.

    Args:
        config: конфиг с путями события.
        samples: таблица SAMPLE_COLUMNS с L_bin и MLT_bin.
    """

    path = paths(config).distribution_samples()
    path.parent.mkdir(parents=True, exist_ok=True)
    samples.to_parquet(path, index=False)
    return path


def save_heatmap_grids(config: AppConfig, grids: list[HeatmapGrid]) -> list[tuple[Path, Path]]:
    """
    Сохраняет парные сетки счётчиков и границы бинов.

    Args:
        config: конфиг с путями события.
        grids: сетки H–G, beta–H и |E|–|X|.
    """

    resolver = paths(config)
    saved: list[tuple[Path, Path]] = []
    for grid in grids:
        counts_path = resolver.heatmap_counts(grid.x_key, grid.y_key)
        edges_path = resolver.heatmap_edges(grid.x_key, grid.y_key)
        save_heatmap_grid(grid, counts_path, edges_path)
        saved.append((counts_path, edges_path))
    return saved


def remove_legacy_current_distributions(config: AppConfig) -> list[Path]:
    """
    Удаляет устаревшие карты и long-таблицы J_*.

    Args:
        config: конфиг с путями события.

    Returns:
        Список удалённых файлов.
    """

    resolver = paths(config)
    removed: list[Path] = []
    for directory in (resolver.distributions_dir, resolver.matrices_dir):
        if not directory.exists():
            continue
        for path in directory.glob("*J_*"):
            if path.is_file():
                path.unlink()
                removed.append(path)
    return removed
