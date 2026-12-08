import json
import uuid
import subprocess
import sys
from pathlib import Path
from threading import Lock

import streamlit as st


ROOT = Path(__file__).resolve().parents[2]
REPORTS = ROOT / "reports"
GENDER_GROUPS = {
    "Актёры и съёмочная группа": "",
    "Актёрский состав": "_cast",
    "Съёмочная группа": "_crew",
}
GENRE_CHARTS = (
    ("Доля фильмов по жанрам и годам", "genre_share_by_year"),
    ("Доля фильмов по жанрам и десятилетиям", "genre_share_by_decade_heatmap"),
    ("Тренды популярности жанров", "genre_trends"),
)
GENRE_TABLES = (
    ("Скачать число фильмов по годам", "genre_counts_by_year"),
    ("Скачать доли по годам", "genre_share_by_year"),
    ("Скачать доли по десятилетиям", "genre_share_by_decade"),
    ("Скачать тренды жанров", "genre_trends"),
)
GENDER_REPRESENTATION_CHARTS = (
    ("Доля женщин по профессиям и годам", "gender_share_by_year"),
    ("Доля женщин по профессиям и десятилетиям", "gender_share_by_decade"),
    ("Изменение доли женщин между десятилетиями", "gender_trend_by_decade"),
)
GENDER_REPRESENTATION_TABLES = (
    ("Скачать доли по годам", "gender_share_by_year"),
    ("Скачать доли по десятилетиям", "gender_share_by_decade"),
    ("Скачать данные по профессиям", "gender_share_long"),
)
COPRODUCTION_REPORTS = (
    ("Копродукции по годам", "coproductions_by_year", "yearly_statistics"),
    ("Доля копродукций по годам", "coproduction_share_by_year", None),
    ("Популярные пары стран", "top_country_pairs", "top_country_pairs"),
    ("Количество стран в копродукциях", "country_count_distribution", "country_count_distribution"),
)


@st.cache_resource
def reports_lock():
    return Lock()


def run_analysis(module, *arguments):
    with st.spinner("Считаем показатели и строим графики…"), reports_lock():
        result = subprocess.run(
            [sys.executable, "-m", module, *arguments],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
    if result.returncode:
        message = result.stderr.strip().splitlines() or result.stdout.strip().splitlines()
        st.error(message[-1] if message else "Не удалось выполнить расчёт.")
        return False
    return True


def download_csv(path, label):
    if path.is_file():
        st.download_button(label, data=path.read_bytes(), file_name=path.name, mime="text/csv")


def show_report_charts(rows):
    available_rows = []
    for row in rows:
        available = []
        for label, name in row:
            path = REPORTS / "charts" / f"{name}.png"
            if path.is_file():
                available.append((path, label))
        if available:
            available_rows.append(available)

    if not available_rows:
        st.info("Графики пока не найдены. Нажмите «Рассчитать», чтобы построить их.")
        return

    for row in available_rows:
        columns = st.columns(len(row)) if len(row) > 1 else [st]
        for column, (path, label) in zip(columns, row):
            column.image(str(path), caption=label, width="stretch")


def show_genre_reports():
    if st.button("Рассчитать популярность жанров", key="run_task_1", type="primary"):
        run_analysis("src.analysis.genre_popularity_analysis")

    st.caption(
        "Популярность жанра — доля фильмов с этим жанром среди фильмов с указанными жанрами. "
        "Один фильм может учитываться в нескольких жанрах, поэтому сумма долей может превышать 100%."
    )
    show_report_charts((GENRE_CHARTS[:1], GENRE_CHARTS[1:]))
    for label, name in GENRE_TABLES:
        download_csv(REPORTS / "tables" / f"{name}.csv", label)


def show_gender_representation_reports():
    if st.button("Рассчитать гендерный состав по профессиям", key="run_task_2", type="primary"):
        run_analysis("src.analysis.gender_representation_analysis")

    show_report_charts((chart,) for chart in GENDER_REPRESENTATION_CHARTS)
    for label, name in GENDER_REPRESENTATION_TABLES:
        download_csv(REPORTS / "tables" / f"{name}.csv", label)


def show_gender_reports():
    with st.form("gender_period", width=340):
        start_col, end_col = st.columns(2)
        start_year = start_col.number_input("Год с", min_value=1, max_value=9999, value=2020)
        end_year = end_col.number_input("Год по", min_value=1, max_value=9999, value=2024)
        submitted = st.form_submit_button("Рассчитать", type="primary")

    if submitted:
        if start_year > end_year:
            st.error("Начальный год должен быть меньше конечного или равен ему.")
        elif run_analysis(
            "src.analysis.gender_by_country_analysis",
            "--start-year", str(start_year),
            "--end-year", str(end_year),
        ):
            st.session_state["gender_period_displayed"] = (start_year, end_year)

    first, last = st.session_state.get("gender_period_displayed", (2020, 2024))
    st.subheader(f"Результаты за {first}–{last}")
    group = st.radio("Участники", GENDER_GROUPS, horizontal=True)
    name = f"gender_by_country_{first}_{last}{GENDER_GROUPS[group]}"
    charts = REPORTS / "charts" / "task_3"
    if (charts / f"{name}.png").is_file() and (charts / f"{name}_known.png").is_file():
        st.caption(
            "Для выбранной группы и периода отбираются до 20 стран производства "
            "с наибольшим общим числом участий, включая неизвестный гендер. "
            "На каждом графике страны идут по убыванию доли участий женщин. "
            "Слева доля рассчитана среди участий с известным гендером, справа — среди всех участий. "
            "Страны без участий с известным гендером пропускаются на левом графике.\n\n"
            "**Unknown** означает, что в данных TMDB нет однозначного значения гендера. "
            "Левый график показывает, какая группа преобладает среди известных записей. "
            "Если доля Unknown невелика и преимущество этой группы заметно, "
            "общий вывод устойчивее к пропускам."
        )
        known_chart, all_chart = st.columns(2)
        known_chart.image(str(charts / f"{name}_known.png"), caption="Только известный гендер", width="stretch")
        all_chart.image(str(charts / f"{name}.png"), caption="Все участия", width="stretch")
        download_csv(REPORTS / "tables" / "task_3" / f"{name}.csv", "Скачать таблицу по странам")
    else:
        st.info("Укажите годы и нажмите «Рассчитать», чтобы построить графики.")


def show_coproduction_reports():
    if st.button("Рассчитать копродукции", type="primary"):
        run_analysis("src.analysis.coproduction_analysis")

    if not any((REPORTS / "charts" / f"{chart}.png").is_file() for _, chart, _ in COPRODUCTION_REPORTS):
        st.info("Нажмите «Рассчитать копродукции», чтобы построить графики.")
        return

    for offset in range(0, len(COPRODUCTION_REPORTS), 2):
        for column, (label, chart, table) in zip(st.columns(2), COPRODUCTION_REPORTS[offset:offset + 2]):
            with column:
                path = REPORTS / "charts" / f"{chart}.png"
                if path.is_file():
                    st.image(str(path), caption=label, width="stretch")
                    if table:
                        download_csv(REPORTS / "tables" / f"{table}.csv", f"Скачать CSV · {label}")

    download_csv(REPORTS / "tables" / "country_pairs_by_decade.csv", "Скачать пары стран по десятилетиям")



def show_box_office():
    import pandas as pd

    st.header("Прогнозирование кассовых сборов фильмов")

    st.markdown(
        "Цель исследования — оценить возможность прогнозирования "
        "кассовых сборов на основе характеристик фильма и сравнить "
        "качество различных методов машинного обучения."
    )

    st.caption(
        "Используются бюджет, продолжительность, год и месяц выхода, "
        "жанры, страны производства и исходный язык. "
        "Рейтинги и текущая популярность не используются. "
        "Денежные показатели представлены в номинальных USD TMDB."
    )

    if st.button(
        "Обучить модели и оценить качество",
        key="train_task4",
        type="primary",
    ):
        run_analysis(
            "src.analysis.box_office_analysis",
            "train",
        )

    folder = REPORTS / "task4"

    if not (folder / "current.json").is_file():
        st.info("Сначала выполните обучение моделей.")
        return

    current = json.loads(
        (folder / "current.json").read_text(
            encoding="utf-8"
        )
    )

    run = folder / "runs" / current["run_id"]

    meta = json.loads(
        (run / "metadata.json").read_text(
            encoding="utf-8"
        )
    )

    if "performance" not in meta or "final_year_range" not in meta:
        st.warning(
            "Найдены результаты предыдущей версии эксперимента. "
            "Необходимо выполнить обучение обновленного модуля."
        )
        return

    model_names = {
        "baseline": "Медианный прогноз",
        "budget_only": "Линейная регрессия (бюджет)",
        "linear": "Линейная регрессия (все признаки)",
        "random_forest": "Random Forest",
    }

    selected = meta["selected_model"]
    selected_name = model_names.get(selected, selected)

    sizes = meta["sizes"]
    total = meta["total_selected"]
    filters = meta["filters"]
    performance = meta["performance"]
    year_range = meta["final_year_range"]

    st.caption(f"Версия эксперимента: {meta['run_id']}")

    # ==================================================
    # 1. Исходные данные
    # ==================================================

    st.divider()
    st.subheader("1. Исходные данные")

    col1, col2, col3 = st.columns(3)

    col1.metric(
        "Фильмов в выборке",
        f"{total:,}".replace(",", " "),
    )

    col2.metric(
        "Исходных характеристик",
        len(meta["feature_names"]),
    )

    col3.metric(
        "Методов прогнозирования",
        len(meta["validation"]),
    )

    st.write(
        f"Исследуемый период: "
        f"{year_range['min']}–{year_range['max']} гг."
    )

    st.markdown(
        f"""
**Критерии формирования выборки:**

- бюджет не менее {filters['min_budget']:,} USD;
- кассовые сборы больше 0 USD;
- продолжительность не менее {filters['min_runtime']} минут;
- год выпуска от {filters['min_year']} до {filters['max_year']};
- отсутствие повторяющихся идентификаторов фильмов.

Экстремальные отношения сборов к бюджету не исключаются.
"""
    )

    st.write("Хронологическое разделение данных")

    split_table = pd.DataFrame([
        {
            "Выборка": "Обучающая (Train)",
            "Период": (
                f"{year_range['min']}–"
                f"{meta['train_end_year']}"
            ),
            "Фильмов": sizes["train"],
            "Доля, %": 100 * sizes["train"] / total,
        },
        {
            "Выборка": "Валидационная (Validation)",
            "Период": (
                f"{meta['train_end_year'] + 1}–"
                f"{meta['validation_end_year']}"
            ),
            "Фильмов": sizes["validation"],
            "Доля, %": 100 * sizes["validation"] / total,
        },
        {
            "Выборка": "Тестовая (Test)",
            "Период": (
                f"{meta['validation_end_year'] + 1}–"
                f"{year_range['max']}"
            ),
            "Фильмов": sizes["test"],
            "Доля, %": 100 * sizes["test"] / total,
        },
    ])

    st.dataframe(
        split_table,
        hide_index=True,
        width="stretch",
        column_config={
            "Доля, %": st.column_config.NumberColumn(
                format="%.2f"
            ),
        },
    )

    st.caption(
        "Обучающая выборка используется для построения моделей, "
        "валидационная — для выбора лучшей модели, "
        "тестовая — для итоговой оценки качества."
    )

    # ==================================================
    # 2. Сравнение моделей
    # ==================================================

    st.divider()
    st.subheader("2. Сравнение моделей прогнозирования")

    st.markdown(f"**Выбранная модель: {selected_name}**")

    st.caption(
        "Критерий выбора — минимальный RMSLE "
        "на валидационной выборке среди всех четырех методов."
    )

    selected_metrics = meta["test"][selected]

    col1, col2, col3, col4 = st.columns(4)

    col1.metric(
        "MAE, млн USD",
        f"{selected_metrics['mae_usd'] / 1e6:.2f}",
    )

    col2.metric(
        "RMSE, млн USD",
        f"{selected_metrics['rmse_usd'] / 1e6:.2f}",
    )

    col3.metric(
        "RMSLE",
        f"{selected_metrics['rmsle']:.3f}",
    )

    col4.metric(
        "MdAPE",
        f"{selected_metrics['mdape_percent']:.2f}%",
    )

    def metrics_table(split):
        return pd.DataFrame([
            {
                "Модель": model_names.get(name, name),
                "MAE, млн USD": metrics["mae_usd"] / 1e6,
                "RMSE, млн USD": metrics["rmse_usd"] / 1e6,
                "RMSLE": metrics["rmsle"],
                "MdAPE, %": metrics["mdape_percent"],
                "Фильмов": metrics["n"],
            }
            for name, metrics in meta[split].items()
        ])

    column_config = {
        "MAE, млн USD": st.column_config.NumberColumn(
            format="%.2f"
        ),
        "RMSE, млн USD": st.column_config.NumberColumn(
            format="%.2f"
        ),
        "RMSLE": st.column_config.NumberColumn(
            format="%.3f"
        ),
        "MdAPE, %": st.column_config.NumberColumn(
            format="%.2f"
        ),
    }

    validation_tab, test_tab = st.tabs([
        "Валидационная выборка",
        "Тестовая выборка",
    ])

    with validation_tab:
        st.dataframe(
            metrics_table("validation"),
            hide_index=True,
            width="stretch",
            column_config=column_config,
        )

    with test_tab:
        st.dataframe(
            metrics_table("test"),
            hide_index=True,
            width="stretch",
            column_config=column_config,
        )

    with st.expander("Описание метрик качества"):
        st.markdown(
            """
- **MAE** — средняя абсолютная ошибка прогноза.
- **RMSE** — среднеквадратичная ошибка, чувствительная
  к большим отклонениям.
- **RMSLE** — среднеквадратичная логарифмическая ошибка.
- **MdAPE** — медианная абсолютная процентная ошибка.

Для всех четырех метрик меньшие значения соответствуют
меньшей ошибке прогнозирования.
"""
        )

    metric_options = {
        "MAE, млн USD": ("mae_usd", 1e6),
        "RMSE, млн USD": ("rmse_usd", 1e6),
        "RMSLE": ("rmsle", 1),
        "MdAPE, %": ("mdape_percent", 1),
    }

    metric_label = st.selectbox(
        "Метрика для сравнения моделей",
        list(metric_options),
        key="task4_metric",
    )

    metric_key, divisor = metric_options[metric_label]

    chart_data = pd.DataFrame([
        {
            "Модель": model_names.get(name, name),
            metric_label: metrics[metric_key] / divisor,
        }
        for name, metrics in meta["test"].items()
    ]).set_index("Модель")

    st.write(
        f"Сравнение моделей на тестовой выборке "
        f"(n = {sizes['test']})"
    )

    st.bar_chart(
        chart_data,
        horizontal=True,
    )

    baseline_metrics = meta["test"]["baseline"]
    budget_metrics = meta["test"]["budget_only"]
    linear_metrics = meta["test"]["linear"]

    baseline_improvement = (
        100
        * (
            baseline_metrics["mae_usd"]
            - selected_metrics["mae_usd"]
        )
        / baseline_metrics["mae_usd"]
    )

    budget_mae_improvement = (
        100
        * (
            budget_metrics["mae_usd"]
            - linear_metrics["mae_usd"]
        )
        / budget_metrics["mae_usd"]
    )

    budget_rmsle_improvement = (
        100
        * (
            budget_metrics["rmsle"]
            - linear_metrics["rmsle"]
        )
        / budget_metrics["rmsle"]
    )

    budget_rmse_change = (
        100
        * (
            linear_metrics["rmse_usd"]
            - budget_metrics["rmse_usd"]
        )
        / budget_metrics["rmse_usd"]
    )

    st.write("Сравнение с базовыми методами")

    col1, col2, col3 = st.columns(3)

    col1.metric(
        "Снижение MAE к медиане",
        f"{baseline_improvement:.2f}%",
    )

    col2.metric(
        "Снижение MAE к модели по бюджету",
        f"{budget_mae_improvement:.2f}%",
    )

    col3.metric(
        "Снижение RMSLE к модели по бюджету",
        f"{budget_rmsle_improvement:.2f}%",
    )

    st.caption(
        "Сравнение с медианой выполнено для выбранной модели. "
        "Сравнение с моделью по бюджету выполнено для полной "
        "линейной регрессии. Положительное снижение означает "
        "уменьшение ошибки."
    )

    st.write(
        f"Изменение RMSE при добавлении характеристик "
        f"к бюджету: {budget_rmse_change:+.2f}%."
    )

    st.warning(
        f"Медианная абсолютная процентная ошибка выбранной "
        f"модели составляет "
        f"{selected_metrics['mdape_percent']:.2f}%. "
        "Прогноз имеет исследовательский характер и не должен "
        "использоваться как основание для финансовых решений."
    )

    # ==================================================
    # 3. Визуализация результатов
    # ==================================================

    st.divider()
    st.subheader("3. Визуализация результатов")

    col1, col2 = st.columns(2)

    with col1:
        path = run / "prediction_scatter.png"

        if path.is_file():
            st.image(
                str(path),
                caption="Фактические и прогнозируемые сборы",
                width="stretch",
            )

    with col2:
        path = run / "errors.png"

        if path.is_file():
            st.image(
                str(path),
                caption="Распределение ошибок прогнозирования",
                width="stretch",
            )

    st.caption(
        "На первом графике диагональная линия соответствует "
        "идеальному прогнозу. Чем дальше точка от линии, "
        "тем больше отклонение. На втором графике отрицательные "
        "значения соответствуют недооценке сборов, "
        "положительные — переоценке."
    )

    with st.expander("Фильмы с наибольшими ошибками"):
        path = run / "largest_errors.csv"

        if path.is_file():
            errors = pd.read_csv(path)

            errors_table = pd.DataFrame({
                "Фильм": errors["title"],
                "Год": errors["year"].astype(int),
                "Бюджет, млн USD": errors["budget"] / 1e6,
                "Факт, млн USD": errors["revenue"] / 1e6,
                "Прогноз, млн USD": (
                    errors["predicted_revenue"] / 1e6
                ),
                "Ошибка, млн USD": (
                    errors["absolute_error"] / 1e6
                ),
            })

            st.dataframe(
                errors_table.round(2),
                hide_index=True,
                width="stretch",
            )

    col1, col2 = st.columns(2)

    with col1:
        download_csv(
            run / "test_predictions.csv",
            "Скачать тестовые прогнозы",
        )

    with col2:
        download_csv(
            run / "largest_errors.csv",
            "Скачать крупнейшие ошибки",
        )

    # ==================================================
    # 4. Производительность
    # ==================================================

    st.divider()
    st.subheader("4. Производительность обработки данных")

    col1, col2, col3 = st.columns(3)

    col1.metric(
        "Входной объем, МБ",
        f"{performance['input_mb']:.3f}",
    )

    col2.metric(
        "Время обработки, с",
        f"{performance['processing_seconds']:.2f}",
    )

    col3.metric(
        "Скорость обработки, МБ/с",
        f"{performance['processing_mb_per_second']:.3f}",
    )

    st.caption(
        "Объем соответствует логическому размеру подготовленной "
        "аналитической выборки в UTF-8 JSONL-представлении, "
        "а не размеру всей базы MongoDB."
    )

    performance_table = pd.DataFrame([
        {
            "Этап": "Подготовка данных",
            "Время, с": performance["preparation_seconds"],
        },
        {
            "Этап": "Обучение и валидация",
            "Время, с": performance["validation_seconds"],
        },
        {
            "Этап": "Тестирование",
            "Время, с": performance["testing_seconds"],
        },
        {
            "Этап": "Переобучение",
            "Время, с": performance["refit_seconds"],
        },
        {
            "Этап": "Экспорт результатов",
            "Время, с": performance["export_seconds"],
        },
        {
            "Этап": "Сохранение модели",
            "Время, с": performance["save_seconds"],
        },
    ])

    st.bar_chart(
        performance_table.set_index("Этап"),
        horizontal=True,
    )

    st.write(
        f"Полное время выполнения: "
        f"**{performance['total_seconds']:.2f} с**."
    )

    st.write(
        f"Скорость аналитической обработки: "
        f"**{performance['processing_rows_per_second']:.2f} "
        f"записей/с**."
    )

    st.caption(
        f"Apache Spark {performance['spark_version']}, "
        f"режим выполнения: {performance['spark_master']}. "
        "Запуск Spark и загрузка зависимостей "
        "в измеряемое время не входят."
    )

    with st.expander("Время обучения отдельных моделей"):
        timing_table = pd.DataFrame([
            {
                "Модель": model_names.get(name, name),
                "Обучение, с": timings["fit_seconds"],
                "Валидация, с": timings["validation_seconds"],
                "Тестирование, с": timings["test_seconds"],
            }
            for name, timings
            in performance["model_timings"].items()
        ])

        st.dataframe(
            timing_table.round(3),
            hide_index=True,
            width="stretch",
        )

    if (run / "performance.json").is_file():
        st.download_button(
            "Скачать показатели производительности",
            data=(run / "performance.json").read_bytes(),
            file_name="performance.json",
            mime="application/json",
            key="download_task4_performance",
        )

    # ==================================================
    # 5. Экспериментальное прогнозирование
    # ==================================================

    st.divider()
    st.subheader("5. Прогноз кассовых сборов нового фильма")

    st.write(
        f"Итоговая модель: **{selected_name}**."
    )

    st.caption(
        f"После независимого тестирования модель переобучена "
        f"на {meta['final_training_size']:,} фильмах "
        f"за {year_range['min']}–{year_range['max']} гг. "
        "Метрики качества выше относятся к моделям "
        "до итогового переобучения."
    )

    st.info(
        "Укажите предполагаемые характеристики фильма. "
        "Результат является экспериментальной оценкой "
        "кассовых сборов."
    )

    months = {
        1: "Январь",
        2: "Февраль",
        3: "Март",
        4: "Апрель",
        5: "Май",
        6: "Июнь",
        7: "Июль",
        8: "Август",
        9: "Сентябрь",
        10: "Октябрь",
        11: "Ноябрь",
        12: "Декабрь",
    }

    with st.form("box_office_form"):

        col1, col2 = st.columns(2)

        with col1:
            budget = st.number_input(
                "Бюджет, USD",
                min_value=float(filters["min_budget"]),
                value=10000000.0,
                step=1000000.0,
            )

            year = st.number_input(
                "Год выхода",
                min_value=1900,
                max_value=2100,
                value=min(
                    year_range["max"] + 2,
                    2100,
                ),
            )

        with col2:
            runtime = st.number_input(
                "Продолжительность, минут",
                min_value=float(filters["min_runtime"]),
                value=100.0,
                step=1.0,
            )

            month = st.selectbox(
                "Месяц выхода",
                list(months),
                index=5,
                format_func=lambda value: months[value],
            )

        genres = st.multiselect(
            "Жанры",
            meta["genres"],
            default=[
                genre
                for genre in ["Action", "Adventure"]
                if genre in meta["genres"]
            ],
        )

        col1, col2 = st.columns(2)

        with col1:
            countries_text = st.text_input(
                "Страны производства",
                "US",
                help="Двухбуквенные коды стран через запятую.",
            )

        with col2:
            language = st.text_input(
                "Исходный язык",
                "en",
                help="Двухбуквенный код языка.",
            )

        submitted = st.form_submit_button(
            "Получить прогноз",
            type="primary",
        )

    if submitted:

        st.session_state.pop("task4_prediction", None)

        countries = [
            value.strip().upper()
            for value in countries_text.split(",")
            if value.strip()
        ]

        language = language.strip().lower()

        if (
            not genres
            or not countries
            or any(
                len(value) != 2
                or not value.isascii()
                or not value.isalpha()
                for value in countries
            )
            or len(language) != 2
            or not language.isascii()
            or not language.isalpha()
        ):
            st.error(
                "Выберите жанры и укажите корректные "
                "двухбуквенные коды стран и языка."
            )

        else:
            request_id = uuid.uuid4().hex

            requests = folder / "requests"
            requests.mkdir(
                parents=True,
                exist_ok=True,
            )

            source = requests / f"{request_id}_input.json"
            target = requests / f"{request_id}_output.json"

            record = {
                "budget": budget,
                "runtime": runtime,
                "year": year,
                "month": month,
                "genres": genres,
                "countries": countries,
                "language": language,
            }

            source.write_text(
                json.dumps(
                    record,
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )

            try:
                if run_analysis(
                    "src.analysis.box_office_analysis",
                    "predict",
                    "--input-json",
                    str(source),
                    "--output-json",
                    str(target),
                ):
                    prediction = json.loads(
                        target.read_text(
                            encoding="utf-8"
                        )
                    )

                    st.session_state["task4_prediction"] = {
                        "prediction": prediction,
                        "record": record,
                    }

            finally:
                source.unlink(missing_ok=True)
                target.unlink(missing_ok=True)

    saved = st.session_state.get("task4_prediction")

    if saved and saved["prediction"]["run_id"] == meta["run_id"]:

        prediction = saved["prediction"]
        record = saved["record"]

        revenue = prediction["predicted_revenue_usd"]

        st.metric(
            "Прогнозируемые кассовые сборы",
            f"{revenue:,.0f} USD".replace(",", " "),
        )

        st.caption(
            f"Бюджет: {record['budget']:,.0f} USD; "
            f"год выхода: {record['year']}; "
            f"жанры: {', '.join(record['genres'])}; "
            f"страны: {', '.join(record['countries'])}."
        )

        if prediction["outside_train_budget"]:
            st.warning(
                "Указанный бюджет выходит за диапазон "
                "исторических обучающих данных."
            )

        if prediction["outside_train_year"]:
            st.warning(
                "Год выхода находится за пределами "
                "исторического периода обучения. "
                "Прогноз является экстраполяцией."
            )

        st.caption(
            "Прогноз не является гарантией фактических сборов. "
            "При интерпретации необходимо учитывать "
            "результаты тестирования модели."
        )

    with st.expander("Ограничения исследования"):
        st.markdown(
            """
- Финансовые показатели известны только для части фильмов.
- Суммы представлены в номинальных долларах без учета инфляции.
- Отсутствуют сведения о маркетинговых расходах и масштабах проката.
- Возможны неточности исходных финансовых данных TMDB.
- Хеширование категориальных признаков допускает коллизии.
- Используются метаданные на момент сбора, а не исторические
  снимки характеристик до премьеры.
- Точность прогноза для будущих фильмов не подтверждена.
- Вычисления выполнены в локальном режиме Spark.
"""
        )

    st.caption(meta["notes"])



st.set_page_config(page_title="Аналитика TMDB", layout="wide")
# Keep Streamlit's stop control and use the inline spinner during calculations.
st.html("""<style>[data-testid="stStatusWidgetRunningIcon"] { display: none; }</style>""")
st.title("Аналитика TMDB")
genre_tab, representation_tab, gender_tab, box_office_tab, coproduction_tab = st.tabs([
    "Задача 1 · Популярность жанров",
    "Задача 2 · Гендерный состав по профессиям",
    "Задача 3 · Гендерный состав по странам",
    "Задача 4 · Прогноз сборов",
    "Задача 5 · Копродукции",
])
with genre_tab:
    show_genre_reports()
with representation_tab:
    show_gender_representation_reports()
with gender_tab:
    show_gender_reports()
with coproduction_tab:
    show_coproduction_reports()
with box_office_tab:
    show_box_office()
