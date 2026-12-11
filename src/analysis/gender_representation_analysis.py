from __future__ import annotations

import argparse
import logging
import os
from pathlib import Path
from typing import Dict, List, Optional

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mtick
import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from src.analysis.spark_common import read_movies

DEFAULT_MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
DEFAULT_DB_NAME = os.environ.get("MONGO_DB", "tmdb_coursework")
DEFAULT_COLLECTION = "movies_clean"

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CHARTS_DIR = PROJECT_ROOT / "reports" / "charts"
TABLES_DIR = PROJECT_ROOT / "reports" / "tables"

YEAR_FIELD = "release_year"
DATE_FIELD = "release_date"
CAST_FIELD = "cast"
CREW_FIELD = "crew"
CREDITS_FIELD = "credits"

GENDER_FEMALE = 1
GENDER_MALE = 2
GENDER_NON_BINARY = 3
KNOWN_GENDERS = {GENDER_FEMALE, GENDER_MALE, GENDER_NON_BINARY}

PROFESSIONS: Dict[str, Dict[str, object]] = {
    "Actors": {"source": "cast"},
    "Directors": {"source": "crew", "jobs": {"Director"}},
    "Editors": {"source": "crew", "jobs": {"Editor"}},
    "Makeup Artists": {"source": "crew", "jobs": {"Makeup Artist", "Key Makeup Artist"}},
    "Costume Design": {"source": "crew", "jobs": {"Costume Design"}},
}
PROFESSION_ORDER = list(PROFESSIONS.keys())

MIN_YEAR = 1950
MIN_PEOPLE_PER_YEAR = 30
SMOOTH_WINDOW = 5
TARGET_GENDER = GENDER_FEMALE
TARGET_LABEL = "Women"
CAST_LIMIT = 10

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

plt.rcParams.update({
    "font.family": "sans-serif",
    "font.sans-serif": ["Helvetica", "Arial", "DejaVu Sans"],
    "font.size": 16,                
    "axes.titlesize": 26,          
    "axes.labelsize": 22,       
    "xtick.labelsize": 20,        
    "ytick.labelsize":25,       
    "legend.fontsize": 25,     
    "axes.edgecolor": "#cccccc",
    "axes.linewidth": 1.5,
    "axes.grid": True,
    "grid.color": "#e0e0e0",
    "grid.linestyle": "--",
    "grid.linewidth": 1.5,
    "figure.facecolor": "#fcfcfc",
    "axes.facecolor": "#fcfcfc",
})

COLORS = {
    "Actors": "#3498db",         
    "Directors": "#e74c3c",      
    "Editors": "#9b59b6",        
    "Makeup Artists": "#f1c40f", 
    "Costume Design": "#1abc9c"  
}


def connect(uri, db, collection):
    return read_movies(uri, db, collection)

def load_movies(collection):
    movies = (collection.withColumn('year', F.coalesce(F.col(YEAR_FIELD),
                     F.substring(F.col(DATE_FIELD), 1, 4).cast('long')))
              .filter(F.col('year') >= MIN_YEAR))
    return movies

def extract_people_records(movies):
    from functools import reduce
    cast = F.coalesce(F.col('cast'), F.col('credits.cast'))
    crew = F.coalesce(F.col('crew'), F.col('credits.crew'))
    
    actors = (movies.select('_id', 'year', F.posexplode(cast).alias('position', 'person'))
              .filter(F.col('person.order').isNull() | (F.col('person.order') <= CAST_LIMIT))
              .select('_id', 'year', F.lit('Actors').alias('profession'),
                      F.col('person.id').alias('pid'), F.col('person.gender').alias('gender'), 'position'))
    frames = [actors]
    workers = movies.select('_id', 'year', F.posexplode(crew).alias('position', 'person'))
    
    for profession, cfg in PROFESSIONS.items():
        if cfg['source'] != 'crew':
            continue
        frames.append(workers.filter(F.col('person.job').isin(sorted(cfg['jobs'])))
            .select('_id', 'year', F.lit(profession).alias('profession'),
                    F.col('person.id').alias('pid'), F.col('person.gender').alias('gender'), 'position'))
    
    from pyspark.sql.window import Window
    people = reduce(lambda a, b: a.unionByName(b), frames)
    window = Window.partitionBy('_id', 'pid', 'profession').orderBy('position')
    
    return (people.withColumn('_rn', F.row_number().over(window))
            .filter(F.col('_rn') == 1).drop('_rn', 'position'))


def build_gender_tables(people):
    known = people.filter(F.col('gender').isin(sorted(KNOWN_GENDERS)))
    merged = (known.groupBy('year', 'profession').agg(
                F.count('*').alias('total_known'),
                F.count(F.when(F.col('gender') == TARGET_GENDER, 1)).alias('target'))
              .filter(F.col('total_known') >= MIN_PEOPLE_PER_YEAR)
              .withColumn('share_pct', F.col('target') / F.col('total_known') * 100)
              .orderBy('year', 'profession').toPandas())
    
    if merged.empty:
        raise RuntimeError('No people records extracted or sufficient yearly groups.')
        
    counts = merged.pivot(index='year', columns='profession', values='total_known').reindex(columns=PROFESSION_ORDER)
    shares = merged.pivot(index='year', columns='profession', values='share_pct').reindex(columns=PROFESSION_ORDER)
    
    full_years = pd.RangeIndex(int(shares.index.min()), int(shares.index.max()) + 1, name='year')
    return {'share': shares.reindex(full_years), 'counts': counts.reindex(full_years), 'long': merged}

def smooth(df: pd.DataFrame, window: int = SMOOTH_WINDOW) -> pd.DataFrame:
    if df.empty or window <= 1: return df
    return df.rolling(window=window, center=True, min_periods=1).mean()

def decade_table(shares: pd.DataFrame) -> pd.DataFrame:
    if shares.empty: return shares
    d = shares.copy()
    d.index = pd.Index(((d.index // 10) * 10).astype(int), name="decade")
    return d.groupby(level=0).mean().round(3)



def plot_share_by_year(shares, smoothed, path):
    if shares.empty: return
    fig, ax = plt.subplots(figsize=(18, 10))
    
    for col in shares.columns:
        if shares[col].dropna().empty: continue
        color = COLORS.get(col, "#333333")
        
        ax.plot(smoothed.index, smoothed[col], linewidth=5, color=color, 
                label=col, alpha=0.85, solid_capstyle="round")
        ax.plot(shares.index, shares[col], linewidth=1.5, color=color, alpha=0.2)

    ax.axhline(50, color="#999999", linestyle="--", linewidth=2.5, alpha=0.7, zorder=0)
    ax.text(shares.index.max() - 2, 53, "Parity (50%)", color="#777777", 
            fontsize=18, fontweight="bold", ha="right")

    ax.set_xlabel("Year", fontweight="bold", labelpad=20, color="#333333")
    ax.set_ylabel(f"Share of {TARGET_LABEL} (%)", fontweight="bold", labelpad=20, color="#333333")
    ax.set_title(f"Gender Representation in Film Industry", 
                 pad=30, fontweight="bold", color="#111111")
    
    ax.yaxis.set_major_formatter(mtick.PercentFormatter())
    ax.set_ylim(0, 100)
    ax.spines['top'].set_visible(False)
    ax.spines['right'].set_visible(False)
    ax.spines['left'].set_color('#cccccc')
    ax.spines['bottom'].set_color('#cccccc')
    
    ax.legend(frameon=False, loc="upper left", bbox_to_anchor=(0.02, 0.98))
    
    fig.tight_layout()
    fig.savefig(path, dpi=200, bbox_inches="tight")
    plt.close(fig)
    log.info("Saved %s", path)

def plot_trends(shares: pd.DataFrame, path: Path) -> None:
    dec = decade_table(shares)
    if len(dec) < 2: return
    deltas = dec.diff().iloc[1:]

    fig, ax = plt.subplots(figsize=(18, 10))
    x = np.arange(len(deltas.columns))
    width = 0.8 / len(deltas.index)
    
    cmap = plt.get_cmap("viridis")
    colors = [cmap(i / len(deltas.index)) for i in range(len(deltas.index))]

    for i, (decade, row) in enumerate(deltas.iterrows()):
        bars = ax.bar(
            x + i * width - 0.4 + width/2, row.values, width=width*0.9,
            label=f"{int(decade)}s", color=colors[i], 
            edgecolor="#ffffff", linewidth=1.5, alpha=0.9
        )
        ax.bar_label(bars, fmt='%+.1f', padding=4, fontsize=15, rotation=90, color="#111111")

    ax.set_xticks(x)
    ax.set_xticklabels(deltas.columns, fontweight="bold", color="#333333")
    ax.set_ylabel("Change in share (percentage points)", fontweight="bold", color="#333333", labelpad=20)
    ax.set_title(f"Decade-over-decade change in {TARGET_LABEL} share", 
                 pad=30, fontweight="bold", color="#111111")
    
    ax.axhline(0, color="#333333", linewidth=2)
    ax.spines['top'].set_visible(False)
    ax.spines['right'].set_visible(False)
    ax.spines['left'].set_color('#cccccc')
    ax.spines['bottom'].set_color('#cccccc')
    
    ax.legend(title="Decade", frameon=False, 
              loc="center left", bbox_to_anchor=(1.02, 0.5), 
              title_fontsize=30)
    
    fig.tight_layout()
    fig.savefig(path, dpi=200, bbox_inches="tight")
    plt.close(fig)
    log.info("Saved %s", path)



def _df_to_markdown(df: pd.DataFrame) -> str:
    cols = [str(c) for c in df.columns]
    header = "| " + " | ".join(cols) + " |"
    separator = "|" + "|".join(["---"] * len(cols)) + "|"
    lines = [header, separator]
    for idx, row in df.iterrows():
        vals = [f"**{idx}**"]
        for v in row.values:
            if pd.isna(v): vals.append("—")
            elif isinstance(v, float): vals.append(f"{v:.1f}")
            else: vals.append(str(v))
        lines.append("| " + " | ".join(vals) + " |")
    return "\n".join(lines)


def generate_markdown_report(tables: Dict[str, pd.DataFrame], path: Path) -> None:
    shares = tables["share"]
    if shares.empty: return

    first = shares.dropna(how="all").iloc[0]
    last = shares.dropna(how="all").iloc[-1]

    lines = [
        "# Gender Representation in Film Industry\n",
        f"Analysis window: **{first.name}** to **{last.name}**",
        f"Target group: **{TARGET_LABEL}**",
        f"Cast limit: Top-{CAST_LIMIT} billed actors\n",
        "## Key Findings\n",
    ]

    for col in shares.columns:
        try:
            delta = float(last[col] - first[col])
            lines.append(f"- **{col}**: {first[col]:.1f}% → {last[col]:.1f}% (Δ {delta:+.1f} p.p.)")
        except (TypeError, ValueError):
            continue

    lines.append("\n## Data Tables\n")
    lines.append("### Share by Decade\n")
    dec = decade_table(shares).copy()
    dec.index.name = "Decade"
    lines.append(_df_to_markdown(dec))

    path.write_text("\n".join(lines), encoding="utf-8")
    log.info("Saved report to %s", path)


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="Analyse gender representation.")
    parser.add_argument("--mongo-uri", default=DEFAULT_MONGO_URI)
    parser.add_argument("--db", default=DEFAULT_DB_NAME)
    parser.add_argument("--collection", default=DEFAULT_COLLECTION)
    parser.add_argument("--smooth", type=int, default=SMOOTH_WINDOW)
    args = parser.parse_args(argv)

    CHARTS_DIR.mkdir(parents=True, exist_ok=True)
    TABLES_DIR.mkdir(parents=True, exist_ok=True)

    spark, collection = connect(args.mongo_uri, args.db, args.collection)
    try:
        movies = load_movies(collection)
        people = extract_people_records(movies)
        tables = build_gender_tables(people)
    finally:
        spark.stop()

    shares = tables["share"]
    smoothed = smooth(shares, args.smooth)

    shares.round(3).to_csv(TABLES_DIR / "gender_share_by_year.csv")
    tables["long"].to_csv(TABLES_DIR / "gender_share_long.csv", index=False)
    decade_table(shares).to_csv(TABLES_DIR / "gender_share_by_decade.csv")
    
    plot_share_by_year(shares, smoothed, CHARTS_DIR / "gender_share_by_year.png")
    plot_trends(shares, CHARTS_DIR / "gender_trend_by_decade.png")
    
    generate_markdown_report(tables, PROJECT_ROOT / "reports" / "gender_analysis_summary.md")

    if not shares.empty:
        log.info("Coverage window: %s → %s", shares.dropna(how="all").index[0], shares.dropna(how="all").index[-1])
        for col in shares.columns:
            delta = float(shares.dropna(how="all")[col].iloc[-1] - shares.dropna(how="all")[col].iloc[0])
            if np.isfinite(delta):
                log.info("  %-14s %5.1f%% → %5.1f%%  (Δ%+.1f p.p.)", col, 
                         shares.dropna(how="all")[col].iloc[0], 
                         shares.dropna(how="all")[col].iloc[-1], delta)

if __name__ == "__main__":
    main()