# Воспроизведение графиков

Этот файл описывает, как заново получить рисунки текущего события THEMIS-A, 2017-01-01 — 2018-03-01.

Все команды запускаются из корня репозитория. Параметры события читаются из `config.json`. Готовые PNG пишутся в

```
backend/data/events/2017-01-01_2018-03-01/THEMIS-A/images/
```

Каталог события хранится локально и в git не коммитится. Примеры ниже ссылаются на уже построенные файлы этого каталога.

На Windows удобно вызывать интерпретатор окружения:

```powershell
.\.venv\Scripts\python.exe -m <модуль>
```

Ниже для краткости команды записаны как `python -m ...`.

## Что должно быть на диске до запуска

1. Сырые parquet события в `backend/data/events/2017-01-01_2018-03-01/THEMIS-A/data/`:
   `ssc`, `sta`, `fgm`, `efi`, `esa_ion`, `mom`, `omn`.
2. Индексы Kyoto:
   `backend/data/kyoto/ae_index/ae.parquet` и `backend/data/kyoto/symh_index/symh.parquet`.

По умолчанию `get_available_data` читает сырые ряды с диска и на CDAWeb не ходит.

Если обновились исходные файлы Kyoto, сначала пересоберите parquet индексов:

```powershell
python -m backend.src.pipelines.get_kyoto_ae_index
python -m backend.src.pipelines.get_kyoto_symh_index
```

## Порядок пайплайнов backend

Запускать строго в этом порядке. Каждый следующий шаг читает результат предыдущего.

1. Собрать общую выборку измерений:

```powershell
python -m backend.src.pipelines.get_available_data
```

Пайплайн закрывает короткие дыры OMNI, находит интервалы доступности SSC, STA, EFI, FGM, ESA, OMNI и MOM, берёт их общее пересечение, считает радиус магнетопаузы `r` и оставляет точки с `L >= 4` и `L <= r`. Затем дописывает AE, SYM-H и beta.

Результат:
- `data/available_data.parquet`
- `data/omn_interpolated.parquet`
- `periods/*_availability_periods.csv`
- `periods/intersections_availability_periods.csv`

2. Посчитать H, G и проекции полей:

```powershell
python -m backend.src.pipelines.get_h_data
```

Читает `available_data.parquet`, фильтрует E и V, строит field-aligned базис и сохраняет `data/prepared_data.parquet`.

3. Посчитать распределения и парные сетки:

```powershell
python -m backend.src.pipelines.get_distributions
```

Читает `prepared_data.parquet` и пишет карты, long-таблицы, выборку `matrices/distribution_samples.parquet` и сетки тепловых карт в `distributions/` и `matrices/`.

4. Посчитать карты доступности:

```powershell
python -m backend.src.pipelines.get_availability_maps
```

Этот шаг можно запускать сразу после `get_available_data`: ему нужны орбита SSC и CSV периодов. От `prepared_data` он не зависит.

Результат: CSV карт доступности в `distributions/`.

## Пайплайны frontend

После backend можно строить рисунки. Теоретические кривые H и G данных события не требуют и могут быть построены в любой момент.

| Что получить | Команда | Куда пишутся PNG |
| --- | --- | --- |
| Теоретические кривые H и G | `python -m frontend.pipelines.h_g_ratio_plot` | `images/h_and_g_plot/` |
| Доступность инструментов | `python -m frontend.pipelines.polar_plot.availability_polar_plot` | `images/availability/` |
| Полярные карты Ha, Hr, Ga, Gr, Beta | `python -m frontend.pipelines.component_polar_plot` | `images/components/` |
| Гистограммы по секторам MLT | `python -m frontend.pipelines.histograms.component_histogram` | `images/histogram/` |
| Тепловые карты H от G | `python -m frontend.pipelines.hg_heatmap_plot` | `images/h_vs_g/` |
| Scatter медиан ячеек на плоскости H–G | `python -m frontend.pipelines.hg_median_scatter_plot` | `images/h_vs_g/` |
| Сравнение малого и большого H | `python -m frontend.pipelines.h_range_distribution_plot` | `images/h_range/` |
| AE и SYM-H при малом H | `python -m frontend.pipelines.h_index_histogram_plot` | `images/h_index/` |
| H и G при AE 200–400 нТл | `python -m frontend.pipelines.ae_sector_histogram_plot` | `images/ae_sector/` |
| Вероятность диапазонов H по AE и SYM-H | `python -m frontend.pipelines.h_probability_plot` | `images/h_prob/` |

Скрипт доступности при обычном запуске открывает окно сводного рисунка и сохраняет PNG. Остальные команды из таблицы сохраняют файлы без показа окон.

Подробности расчёта каждого набора лежат в `README.md` соответствующей папки `images/`.

## Примеры рисунков

### Теоретические H и G

Кривые `H(t)` и `G(t)`, где `t = E_i / X_i`. Измерения события не используются.

```powershell
python -m frontend.pipelines.h_g_ratio_plot
```

![Теоретические кривые H и G](../backend/data/events/2017-01-01_2018-03-01/THEMIS-A/images/h_and_g_plot/overview.png)

### Доступность данных

Относительная доступность источника в ячейках L–MLT: часы с данными делятся на всё время спутника в ячейке.

```powershell
python -m backend.src.pipelines.get_availability_maps
python -m frontend.pipelines.polar_plot.availability_polar_plot
```

![Доступность EFI](../backend/data/events/2017-01-01_2018-03-01/THEMIS-A/images/availability/efi.png)

### Полярные карты компонент

Медиана, среднее и квартили Ha, Hr, Ga, Gr и Beta в ячейках L–MLT.

```powershell
python -m frontend.pipelines.component_polar_plot
```

![Медиана Ha](../backend/data/events/2017-01-01_2018-03-01/THEMIS-A/images/components/Ha_median.png)

### Гистограммы по секторам магнитосферы

Все исходные значения компоненты отдельно для утра, дня, вечера и ночи. На панелях отмечены квартили.

```powershell
python -m frontend.pipelines.histograms.component_histogram
```

![Гистограммы Ha по секторам](../backend/data/events/2017-01-01_2018-03-01/THEMIS-A/images/histogram/Ha_sectors.png)

### Зависимость H от G

Тепловая карта числа точек и scatter медиан ячеек L–MLT. На scatter отмечены линии углов 30°, 45° и 60°.

```powershell
python -m frontend.pipelines.hg_heatmap_plot
python -m frontend.pipelines.hg_median_scatter_plot
```

![Тепловая карта Ha от Ga](../backend/data/events/2017-01-01_2018-03-01/THEMIS-A/images/h_vs_g/Ha_Ga.png)

![Scatter медиан Ha и Ga](../backend/data/events/2017-01-01_2018-03-01/THEMIS-A/images/h_vs_g/Ha_Ga_median_scatter.png)

### Малый и большой H

Сравнение областей `H < 0.2` и `H > 1.5`, а также крыльев после исключения полосы `0.7 < H < 1.3`.

```powershell
python -m frontend.pipelines.h_range_distribution_plot
```

![Распределение Ha по MLT при малом и большом H](../backend/data/events/2017-01-01_2018-03-01/THEMIS-A/images/h_range/Ha_low_high_hist.png)

![Полярные карты доли малого и большого Ha](../backend/data/events/2017-01-01_2018-03-01/THEMIS-A/images/h_range/Ha_low_high_polar.png)

### Индексы AE и SYM-H при малом H

Гистограммы индексов для моментов `H <= 0.2` и полярные карты медиан AE и SYM-H в тех же ячейках.

```powershell
python -m frontend.pipelines.h_index_histogram_plot
```

![AE и SYM-H при Ha не выше 0.2](../backend/data/events/2017-01-01_2018-03-01/THEMIS-A/images/h_index/Ha_le_0-2_indices.png)

![Медианы AE и SYM-H при Ha не выше 0.2](../backend/data/events/2017-01-01_2018-03-01/THEMIS-A/images/h_index/Ha_le_0-2_indices_polar.png)

### Утренний и вечерний секторы при AE 200–400 нТл

Распределения Ha, Hr, Ga и Gr отдельно для утра и вечера после отбора по AE.

```powershell
python -m frontend.pipelines.ae_sector_histogram_plot
```

![Ha утром и вечером при AE 200–400 нТл](../backend/data/events/2017-01-01_2018-03-01/THEMIS-A/images/ae_sector/Ha_morning_evening_AE_200_400.png)

### Вероятность диапазонов H

Условная вероятность попадания H в перекрывающиеся окна шириной 0.4 с шагом 0.2: `0–0.4`, `0.2–0.6`, ..., `1.6–2.0`.

```powershell
python -m frontend.pipelines.h_probability_plot
```

![Вероятности диапазонов Ha от AE и SYM-H](../backend/data/events/2017-01-01_2018-03-01/THEMIS-A/images/h_prob/Ha_probability.png)

## Короткий полный прогон

Если сырые parquet и индексы Kyoto уже лежат на диске, полный порядок такой:

```powershell
python -m backend.src.pipelines.get_available_data
python -m backend.src.pipelines.get_h_data
python -m backend.src.pipelines.get_distributions
python -m backend.src.pipelines.get_availability_maps

python -m frontend.pipelines.h_g_ratio_plot
python -m frontend.pipelines.polar_plot.availability_polar_plot
python -m frontend.pipelines.component_polar_plot
python -m frontend.pipelines.histograms.component_histogram
python -m frontend.pipelines.hg_heatmap_plot
python -m frontend.pipelines.hg_median_scatter_plot
python -m frontend.pipelines.h_range_distribution_plot
python -m frontend.pipelines.h_index_histogram_plot
python -m frontend.pipelines.ae_sector_histogram_plot
python -m frontend.pipelines.h_probability_plot
```
