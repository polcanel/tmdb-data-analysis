"""Анализ изменения популярности жанров фильмов во времени.

Запуск из корня проекта:
    python -m src.analysis.genre_popularity_analysis
"""

import os
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # без GUI, чтобы работало в любом окружении
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pymongo import MongoClient

try:
    from dotenv import load_dotenv
except ImportError:  # python-dotenv не обязателен
    load_dotenv = None

# ---------------------------------------------------------------------------
# Настройки. Если в movies_clean поля называются иначе - поправьте здесь.
# ---------------------------------------------------------------------------
DB_NAME = "tmdb_coursework"
COLLECTION_NAME = "movies_clean"

GENRES_FIELD = "genres"            # массив строк или объектов {"id":..,"name":..}
YEAR_FIELD = "release_year"        # если нет - год берётся из DATE_FIELD
DATE_FIELD = "release_date"

MIN_FILMS_PER_YEAR = 30            # годы с меньшим числом фильмов отбрасываются (шум)
TOP_N_GENRES = 8                   # сколько жанров показывать на линейном графике
SMOOTH_WINDOW = 3                  # окно скользящего среднего (лет)

ROOT = Path(__file__).resolve().parents[2]
CHARTS_DIR = ROOT / "reports" / "charts"
TABLES_DIR = ROOT / "reports" / "tables"


# ---------------------------------------------------------------------------
# Загрузка данных
# ---------------------------------------------------------------------------
def get_collection():
    if load_dotenv:
        load_dotenv(ROOT / ".env")
    uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    client = MongoClient(uri, serverSelectionTimeoutMS=5000)
    client.admin.command("ping")
    return client[DB_NAME][COLLECTION_NAME]


def _genre_names(value):
    """Приводит поле жанров к списку названий."""
    if not isinstance(value, list):
        return []
    names = []
    for g in value:
        if isinstance(g, dict):
            g = g.get("name")
        if isinstance(g, str) and g.strip():
            names.append(g.strip())
    return list(dict.fromkeys(names))  # уникальные, порядок сохраняется


def load_movies(collection) -> pd.DataFrame:
    projection = {"_id": 0, GENRES_FIELD: 1, YEAR_FIELD: 1, DATE_FIELD: 1}
    df = pd.DataFrame(list(collection.find({}, projection)))
    if df.empty:
        raise RuntimeError("Коллекция movies_clean пуста или не найдена.")

    if YEAR_FIELD in df.columns:
        year = pd.to_numeric(df[YEAR_FIELD], errors="coerce")
    else:
        year = pd.Series(np.nan, index=df.index)
    if DATE_FIELD in df.columns:
        year = year.fillna(pd.to_datetime(df[DATE_FIELD], errors="coerce").dt.year)

    out = pd.DataFrame({"year": year, "genres": df[GENRES_FIELD].map(_genre_names)})
    out = out.dropna(subset=["year"])
    out["year"] = out["year"].astype(int)
    return out


# ---------------------------------------------------------------------------
# Расчёты
# ---------------------------------------------------------------------------
def build_tables(movies: pd.DataFrame):
    movies = movies[movies["genres"].map(len) > 0]

    films_per_year = movies.groupby("year").size().rename("total_films")
    valid_years = films_per_year[films_per_year >= MIN_FILMS_PER_YEAR].index
    movies = movies[movies["year"].isin(valid_years)]
    films_per_year = films_per_year.loc[valid_years]

    exploded = movies.explode("genres").rename(columns={"genres": "genre"})
    counts = (
        exploded.groupby(["year", "genre"]).size().unstack(fill_value=0).sort_index()
    )
    # доля фильмов года, имеющих данный жанр (фильм может иметь несколько жанров)
    share = counts.div(films_per_year, axis=0) * 100
    return counts, share, films_per_year


def decade_table(counts: pd.DataFrame, films_per_year: pd.Series) -> pd.DataFrame:
    decade = (counts.index // 10) * 10
    c = counts.groupby(decade).sum()
    total = films_per_year.groupby((films_per_year.index // 10) * 10).sum()
    out = c.div(total, axis=0) * 100
    out.index.name = "decade"
    return out


def trend_table(share: pd.DataFrame) -> pd.DataFrame:
    """Линейный тренд доли жанра: изменение в п.п. за 10 лет."""
    years = share.index.values.astype(float)
    rows = []
    for genre in share.columns:
        slope = np.polyfit(years, share[genre].values, 1)[0]
        rows.append(
            {
                "genre": genre,
                "mean_share_pct": share[genre].mean(),
                "first_year_share_pct": share[genre].iloc[0],
                "last_year_share_pct": share[genre].iloc[-1],
                "trend_pp_per_decade": slope * 10,
            }
        )
    return (
        pd.DataFrame(rows)
        .sort_values("trend_pp_per_decade", ascending=False)
        .reset_index(drop=True)
    )


def check_consistency(counts, share, films_per_year):
    assert (share.values >= 0).all() and (share.values <= 100 + 1e-9).all(), \
        "Доля жанра вне диапазона 0-100%"
    assert (counts.max(axis=1) <= films_per_year).all(), \
        "Жанр встречается чаще, чем фильмов в году"
    print("Проверки согласованности пройдены.")


# ---------------------------------------------------------------------------
# Графики
# ---------------------------------------------------------------------------
def plot_top_genres(share: pd.DataFrame, path: Path):
    top = share.mean().nlargest(TOP_N_GENRES).index
    smooth = share[top].rolling(SMOOTH_WINDOW, center=True, min_periods=1).mean()
    fig, ax = plt.subplots(figsize=(11, 6))
    for g in top:
        ax.plot(smooth.index, smooth[g], label=g, linewidth=2)
    ax.set_title(f"Доля фильмов по жанрам (скользящее среднее, {SMOOTH_WINDOW} г.)")
    ax.set_xlabel("Год выпуска")
    ax.set_ylabel("Доля фильмов года, %")
    ax.grid(alpha=0.3)
    ax.legend(ncol=2, fontsize=9)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def plot_decade_heatmap(dec: pd.DataFrame, path: Path):
    order = dec.mean().sort_values(ascending=False).index
    data = dec[order].T
    fig, ax = plt.subplots(figsize=(10, 0.45 * len(order) + 2))
    im = ax.imshow(data.values, aspect="auto", cmap="YlOrRd")
    ax.set_xticks(range(len(data.columns)))
    ax.set_xticklabels([f"{d}-е" for d in data.columns])
    ax.set_yticks(range(len(data.index)))
    ax.set_yticklabels(data.index)
    for i in range(data.shape[0]):
        for j in range(data.shape[1]):
            ax.text(j, i, f"{data.iat[i, j]:.0f}", ha="center", va="center", fontsize=8)
    ax.set_title("Доля фильмов с жанром по десятилетиям, %")
    fig.colorbar(im, ax=ax, label="%")
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def plot_trends(trends: pd.DataFrame, path: Path):
    data = trends.sort_values("trend_pp_per_decade")
    colors = ["tab:green" if v > 0 else "tab:red" for v in data["trend_pp_per_decade"]]
    fig, ax = plt.subplots(figsize=(9, 0.4 * len(data) + 2))
    ax.barh(data["genre"], data["trend_pp_per_decade"], color=colors)
    ax.axvline(0, color="black", linewidth=0.8)
    ax.set_title("Тренд популярности жанров (изменение доли, п.п. за 10 лет)")
    ax.set_xlabel("п.п. за десятилетие")
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


# ---------------------------------------------------------------------------
def main():
    CHARTS_DIR.mkdir(parents=True, exist_ok=True)
    TABLES_DIR.mkdir(parents=True, exist_ok=True)

    movies = load_movies(get_collection())
    print(f"Загружено фильмов с годом: {len(movies)}")

    counts, share, films_per_year = build_tables(movies)
    dec = decade_table(counts, films_per_year)
    trends = trend_table(share)
    check_consistency(counts, share, films_per_year)

    counts.to_csv(TABLES_DIR / "genre_counts_by_year.csv")
    share.round(3).to_csv(TABLES_DIR / "genre_share_by_year.csv")
    dec.round(3).to_csv(TABLES_DIR / "genre_share_by_decade.csv")
    trends.round(3).to_csv(TABLES_DIR / "genre_trends.csv", index=False)

    plot_top_genres(share, CHARTS_DIR / "genre_share_by_year.png")
    plot_decade_heatmap(dec, CHARTS_DIR / "genre_share_by_decade_heatmap.png")
    plot_trends(trends, CHARTS_DIR / "genre_trends.png")

    print(f"Период: {share.index.min()}-{share.index.max()}, жанров: {share.shape[1]}")
    print("Растущие жанры:", ", ".join(trends.head(3)["genre"]))
    print("Падающие жанры:", ", ".join(trends.tail(3)["genre"]))
    print(f"Результаты сохранены в {ROOT / 'reports'}")


if __name__ == "__main__":
    main()