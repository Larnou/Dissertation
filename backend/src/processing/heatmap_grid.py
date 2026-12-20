from dataclasses import dataclass
import json
from pathlib import Path

import numpy as np
import pandas as pd

COMPONENTS: tuple[str, ...] = ("f", "a", "r")
H_EDGES = np.linspace(0.0, 2.0, 41)
G_EDGES = np.linspace(0.0, 1.0, 21)
BETA_EDGES = np.linspace(0.0, 1.5, 31)
FIELD_PERCENTILE = 99.5
FIELD_BINS = 40


@dataclass(frozen=True, slots=True)
class HeatmapGrid:
    """
    Парная сетка счётчиков для тепловой карты.

    Attributes:
        x_key: величина по горизонтали.
        y_key: величина по вертикали.
        x_edges: границы бинов по горизонтали.
        y_edges: границы бинов по вертикали.
        counts: счётчики формы (len(x_edges)-1, len(y_edges)-1).
    """

    x_key: str
    y_key: str
    x_edges: np.ndarray
    y_edges: np.ndarray
    counts: np.ndarray


def _finite_pair(x_values: np.ndarray, y_values: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    mask = np.isfinite(x_values) & np.isfinite(y_values)
    return x_values[mask], y_values[mask]


def _clip_to_edges(values: np.ndarray, edges: np.ndarray) -> np.ndarray:
    if values.size == 0:
        return values
    upper = np.nextafter(edges[-1], edges[0])
    return np.clip(values, edges[0], upper)


def field_edges(values: np.ndarray, *, bins: int = FIELD_BINS, percentile: float = FIELD_PERCENTILE) -> np.ndarray:
    """
    Линейные границы бинов от 0 до устойчивого верхнего края |E| или |X|.

    Args:
        values: абсолютные значения поля, мВ/м.
        bins: число интервалов.
        percentile: процентиль верхней границы, чтобы редкие выбросы не растягивали сетку.

    Returns:
        Массив границ длины bins + 1.
    """

    finite = values[np.isfinite(values)]
    if finite.size == 0:
        return np.linspace(0.0, 1.0, bins + 1)
    upper = float(np.percentile(finite, percentile))
    if upper <= 0.0:
        upper = float(np.max(finite)) or 1.0
    return np.linspace(0.0, upper, bins + 1)


def build_heatmap_grid(
    x_values: np.ndarray,
    y_values: np.ndarray,
    *,
    x_key: str,
    y_key: str,
    x_edges: np.ndarray,
    y_edges: np.ndarray,
) -> HeatmapGrid:
    """
    Считает двумерную гистограмму пары величин.

    Args:
        x_values: значения горизонтальной оси.
        y_values: значения вертикальной оси.
        x_key: имя горизонтальной величины.
        y_key: имя вертикальной величины.
        x_edges: границы бинов X.
        y_edges: границы бинов Y.

    Returns:
        Сетка счётчиков и границы бинов.
    """

    x_finite, y_finite = _finite_pair(np.asarray(x_values, dtype=float), np.asarray(y_values, dtype=float))
    counts, _, _ = np.histogram2d(
        _clip_to_edges(x_finite, x_edges),
        _clip_to_edges(y_finite, y_edges),
        bins=(x_edges, y_edges),
    )
    return HeatmapGrid(
        x_key=x_key,
        y_key=y_key,
        x_edges=np.asarray(x_edges, dtype=float),
        y_edges=np.asarray(y_edges, dtype=float),
        counts=counts.astype(float),
    )


def build_prepared_heatmaps(dataset: pd.DataFrame) -> list[HeatmapGrid]:
    """
    Строит парные сетки H–G, beta–H и |E|–|X| для компонент f, a, r.

    Args:
        dataset: prepared_data с колонками H_*, G_*, beta, E_*_meas, X_*_conv.

    Returns:
        Список сеток по всем компонентам.
    """

    grids: list[HeatmapGrid] = []
    for component in COMPONENTS:
        h_column = f"H_{component}"
        g_column = f"G_{component}"
        e_column = f"E_{component}_meas"
        x_column = f"X_{component}_conv"
        required = (h_column, g_column, "beta", e_column, x_column)
        missing = [column for column in required if column not in dataset.columns]
        if missing:
            missing_str = ", ".join(missing)
            raise ValueError(f"Prepared dataset missing heatmap columns: {missing_str}")

        h_values = dataset[h_column].to_numpy(dtype=float)
        g_values = dataset[g_column].to_numpy(dtype=float)
        beta_values = dataset["beta"].to_numpy(dtype=float)
        abs_e = np.abs(dataset[e_column].to_numpy(dtype=float))
        abs_x = np.abs(dataset[x_column].to_numpy(dtype=float))

        grids.append(
            build_heatmap_grid(
                g_values,
                h_values,
                x_key=g_column,
                y_key=h_column,
                x_edges=G_EDGES,
                y_edges=H_EDGES,
            )
        )

        beta_mask = np.isfinite(beta_values) & (beta_values >= BETA_EDGES[0]) & (beta_values <= BETA_EDGES[-1])
        grids.append(
            build_heatmap_grid(
                beta_values[beta_mask],
                h_values[beta_mask],
                x_key="beta",
                y_key=h_column,
                x_edges=BETA_EDGES,
                y_edges=H_EDGES,
            )
        )

        x_edges = field_edges(abs_x)
        y_edges = field_edges(abs_e)
        grids.append(
            build_heatmap_grid(
                abs_x,
                abs_e,
                x_key=f"abs_{x_column}",
                y_key=f"abs_{e_column}",
                x_edges=x_edges,
                y_edges=y_edges,
            )
        )
    return grids


def save_heatmap_grid(grid: HeatmapGrid, counts_path: Path, edges_path: Path) -> None:
    """
    Сохраняет сетку счётчиков и границы бинов.

    Args:
        grid: посчитанная парная сетка.
        counts_path: parquet матрицы счётчиков.
        edges_path: JSON границ и имён осей.
    """

    counts_path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(grid.counts).to_parquet(counts_path, index=False)
    edges_path.write_text(
        json.dumps(
            {
                "x_key": grid.x_key,
                "y_key": grid.y_key,
                "x_edges": grid.x_edges.tolist(),
                "y_edges": grid.y_edges.tolist(),
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )


def load_heatmap_grid(counts_path: Path, edges_path: Path) -> HeatmapGrid:
    """
    Читает сохранённую парную сетку.

    Args:
        counts_path: parquet матрицы счётчиков.
        edges_path: JSON границ и имён осей.

    Returns:
        Сетка счётчиков для отрисовки.
    """

    payload = json.loads(edges_path.read_text(encoding="utf-8"))
    counts = pd.read_parquet(counts_path).to_numpy(dtype=float)
    return HeatmapGrid(
        x_key=str(payload["x_key"]),
        y_key=str(payload["y_key"]),
        x_edges=np.asarray(payload["x_edges"], dtype=float),
        y_edges=np.asarray(payload["y_edges"], dtype=float),
        counts=counts,
    )
