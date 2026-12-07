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


st.set_page_config(page_title="Аналитика TMDB", layout="wide")
# Keep Streamlit's stop control and use the inline spinner during calculations.
st.html("""<style>[data-testid="stStatusWidgetRunningIcon"] { display: none; }</style>""")
st.title("Аналитика TMDB")
genre_tab, representation_tab, gender_tab, coproduction_tab = st.tabs([
    "Задача 1 · Популярность жанров",
    "Задача 2 · Гендерный состав по профессиям",
    "Задача 3 · Гендерный состав по странам",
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
