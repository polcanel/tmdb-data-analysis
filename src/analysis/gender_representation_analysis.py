from __future__ import annotations

import argparse
import logging
import math
import os
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Tuple

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mtick
import numpy as np
import pandas as pd
from pymongo import MongoClient
from pymongo.collection import Collection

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
PERSON_ID_FIELD = "id"
GENDER_FIELD = "gender"
JOB_FIELD = "job"
ORDER_FIELD = "order"

GENDER_FEMALE = 1
GENDER_MALE = 2
GENDER_NON_BINARY = 3
KNOWN_GENDERS = {GENDER_FEMALE, GENDER_MALE, GENDER_NON_BINARY}

PROFESSIONS: Dict[str, Dict[str, object]] = {
    "Actors": {"source": "cast"},
    "Directors": {"source": "crew", "jobs": {"Director"}},
    "Screenwriters": {"source": "crew", "jobs": {"Screenplay", "Writer", "Story"}},
    "Producers": {"source": "crew", "jobs": {"Producer"}},
}
PROFESSION_ORDER = list(PROFESSIONS.keys())

MIN_YEAR = 1950
MIN_PEOPLE_PER_YEAR = 30
SMOOTH_WINDOW = 3
TARGET_GENDER = GENDER_FEMALE
TARGET_LABEL = "women"
CAST_LIMIT = 10

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)


def wilson_ci(successes: int, trials: int, z: float = 1.96) -> Tuple[float, float]:
    """Calculate Wilson score interval for binomial proportion."""
    if trials == 0:
        return 0.0, 0.0
    p = successes / trials
    denominator = 1 + z**2 / trials
    center = (p + z**2 / (2 * trials)) / denominator
    margin = z * math.sqrt((p * (1 - p) + z**2 / (4 * trials)) / trials) / denominator
    return max(0.0, center - margin) * 100, min(100.0, center + margin) * 100



def connect(uri: str, db: str, collection: str) -> Collection:
    client = MongoClient(uri)
    return client[db][collection]

def _extract_year(df: pd.DataFrame) -> pd.Series:
    year = pd.Series([np.nan] * len(df), index=df.index, dtype=float)
    if YEAR_FIELD in df.columns:
        year = pd.to_numeric(df[YEAR_FIELD], errors="coerce")
    if DATE_FIELD in df.columns:
        parsed = pd.to_datetime(df[DATE_FIELD], errors="coerce", utc=True)
        year = year.fillna(parsed.dt.year)
    return year

def load_movies(collection: Collection) -> pd.DataFrame:
    projection = {
        "_id": 0, YEAR_FIELD: 1, DATE_FIELD: 1,
        CAST_FIELD: 1, CREW_FIELD: 1, CREDITS_FIELD: 1,
    }
    docs = list(collection.find({}, projection))
    if not docs:
        raise RuntimeError(f"Collection '{collection.full_name}' is empty.")

    df = pd.DataFrame(docs)
    df["year"] = _extract_year(df)
    df = df.dropna(subset=["year"])
    df = df[df["year"] >= MIN_YEAR].copy()
    df["year"] = df["year"].astype(int)
    log.info("Loaded %d movies with valid year >= %d.", len(df), MIN_YEAR)
    return df

def _iter_people(movie: dict) -> Iterator[Tuple[str, dict]]:
    cast = movie.get(CAST_FIELD)
    crew = movie.get(CREW_FIELD)
    credits = movie.get(CREDITS_FIELD)
    if isinstance(credits, dict):
        cast = cast if cast is not None else credits.get("cast")
        crew = crew if crew is not None else credits.get("crew")

    for person in cast or []:
        if isinstance(person, dict):
            yield "cast", person
    for person in crew or []:
        if isinstance(person, dict):
            yield "crew", person

def extract_people_records(movies: pd.DataFrame) -> pd.DataFrame:
    rows: List[dict] = []

    for row in movies.itertuples(index=False, name=None):
        movie = dict(zip(movies.columns, row))
        year = movie.get("year")
        if year is None or pd.isna(year):
            continue
        year = int(year)

        seen: set = set()
        for source, person in _iter_people(movie):
            pid = person.get(PERSON_ID_FIELD)
            gender = person.get(GENDER_FIELD)

            if source == "cast":

                order = person.get(ORDER_FIELD)
                if isinstance(order, int) and order > CAST_LIMIT:
                    continue
                
                key = (pid, "Actors")
                if key in seen: continue
                seen.add(key)
                rows.append({"year": year, "profession": "Actors", "gender": gender})
                continue

            job = person.get(JOB_FIELD)
            for prof, cfg in PROFESSIONS.items():
                if cfg["source"] != "crew": continue
                jobs = cfg.get("jobs")
                if jobs is not None and job not in jobs: continue
                key = (pid, prof)
                if key in seen: continue
                seen.add(key)
                rows.append({"year": year, "profession": prof, "gender": gender})

    people = pd.DataFrame(rows, columns=["year", "profession", "gender"])
    log.info("Extracted %d (movie, person, profession) records.", len(people))
    return people



def build_gender_tables(people: pd.DataFrame) -> Dict[str, pd.DataFrame]:
    if people.empty:
        raise RuntimeError("No people records extracted.")

    df = people.copy()
    df["gender"] = pd.to_numeric(df["gender"], errors="coerce")
    df["gender_known"] = df["gender"].isin(KNOWN_GENDERS)
    df["is_target"] = df["gender"] == TARGET_GENDER

    known = df[df["gender_known"]]
    
    total = known.groupby(["year", "profession"]).size().rename("total_known").reset_index()
    target = known[known["is_target"]].groupby(["year", "profession"]).size().rename("target").reset_index()
    
    merged = total.merge(target, on=["year", "profession"], how="left").fillna({"target": 0})
    merged["target"] = merged["target"].astype(int)
    merged["share_pct"] = merged["target"] / merged["total_known"] * 100.0

    merged = merged[merged["total_known"] >= MIN_PEOPLE_PER_YEAR].copy()

    merged[["ci_lower", "ci_upper"]] = merged.apply(
        lambda r: pd.Series(wilson_ci(int(r["target"]), int(r["total_known"]))), 
        axis=1
    )

    counts = merged.pivot(index="year", columns="profession", values="total_known").reindex(columns=PROFESSION_ORDER)
    shares = merged.pivot(index="year", columns="profession", values="share_pct").reindex(columns=PROFESSION_ORDER)
    ci_lower = merged.pivot(index="year", columns="profession", values="ci_lower").reindex(columns=PROFESSION_ORDER)
    ci_upper = merged.pivot(index="year", columns="profession", values="ci_upper").reindex(columns=PROFESSION_ORDER)

    if not shares.empty:
        full_years = pd.RangeIndex(int(shares.index.min()), int(shares.index.max()) + 1, name="year")
        shares = shares.reindex(full_years)
        counts = counts.reindex(full_years)
        ci_lower = ci_lower.reindex(full_years)
        ci_upper = ci_upper.reindex(full_years)

    return {
        "share": shares, "counts": counts, 
        "ci_lower": ci_lower, "ci_upper": ci_upper, 
        "long": merged
    }

def smooth(df: pd.DataFrame, window: int = SMOOTH_WINDOW) -> pd.DataFrame:
    if df.empty or window <= 1: return df
    return df.rolling(window=window, center=True, min_periods=1).mean()

def decade_table(shares: pd.DataFrame) -> pd.DataFrame:
    if shares.empty: return shares
    d = shares.copy()
    d.index = pd.Index(((d.index // 10) * 10).astype(int), name="decade")
    return d.groupby(level=0).mean().round(3)


def plot_share_by_year(shares, smoothed, ci_lower, ci_upper, path):
    if shares.empty: return
    fig, ax = plt.subplots(figsize=(14, 7))
    colors = plt.cm.tab10.colors
    
    for i, col in enumerate(shares.columns):
        if shares[col].dropna().empty: continue
        color = colors[i % len(colors)]
        
        ax.fill_between(
            shares.index, ci_lower[col], ci_upper[col],
            color=color, alpha=0.15, linewidth=0, label=f"{col} (95% CI)"
        )
        ax.plot(smoothed.index, smoothed[col], linewidth=3, color=color, label=col)

    ax.axhline(50, color="gray", linestyle="--", linewidth=1.5, label="Parity (50%)")
    ax.set_xlabel("Year", fontweight="bold", labelpad=10)
    ax.set_ylabel(f"Share of {TARGET_LABEL} (%)", fontweight="bold", labelpad=10)
    ax.set_title(f"Gender Representation by Profession (Top-Billed)\nShaded areas represent 95% confidence intervals", pad=15)
    ax.yaxis.set_major_formatter(mtick.PercentFormatter())
    ax.grid(axis="y", alpha=0.4, linestyle="--")
    ax.spines['top'].set_visible(False)
    ax.spines['right'].set_visible(False)
    ax.legend(frameon=True, facecolor="white", framealpha=0.9, loc="upper left", bbox_to_anchor=(1, 1))
    
    fig.tight_layout()
    fig.savefig(path, dpi=200, bbox_inches="tight")
    plt.close(fig)
    log.info("Saved %s", path)

def plot_decade_heatmap(shares: pd.DataFrame, path: Path) -> None:
    dec = decade_table(shares)
    if dec.empty: return
        
    dec_t = dec.T 
    fig, ax = plt.subplots(figsize=(12, 5))
    im = ax.imshow(dec_t.values, aspect="auto", cmap="YlGnBu")
    
    ax.set_xticks(np.arange(len(dec_t.columns)))
    ax.set_xticklabels([f"{int(c)}s" for c in dec_t.columns], fontsize=11)
    ax.set_yticks(np.arange(len(dec_t.index)))
    ax.set_yticklabels(dec_t.index, fontsize=11)
    
    ax.set_xticks(np.arange(len(dec_t.columns)+1)-.5, minor=True)
    ax.set_yticks(np.arange(len(dec_t.index)+1)-.5, minor=True)
    ax.grid(which="minor", color="white", linestyle='-', linewidth=3)
    ax.tick_params(which="minor", bottom=False, left=False)
    
    ax.set_title(f"Mean share of {TARGET_LABEL} by profession and decade (%)", pad=15, fontweight="bold")
    
    norm = im.norm(dec_t.values)
    for i in range(dec_t.shape[0]):
        for j in range(dec_t.shape[1]):
            val = dec_t.values[i, j]
            if pd.isna(val): continue
            text_color = "white" if norm[i, j] > 0.6 else "black"
            ax.text(j, i, f"{val:.1f}%", ha="center", va="center", fontsize=11, color=text_color, fontweight="bold")
            
    cbar = fig.colorbar(im, ax=ax, pad=0.02)
    cbar.ax.yaxis.set_major_formatter(mtick.PercentFormatter())
    
    fig.tight_layout()
    fig.savefig(path, dpi=200, bbox_inches="tight")
    plt.close(fig)
    log.info("Saved %s", path)

def plot_trends(shares: pd.DataFrame, path: Path) -> None:
    dec = decade_table(shares)
    if len(dec) < 2: return
    deltas = dec.diff().iloc[1:]

    fig, ax = plt.subplots(figsize=(14, 7))
    x = np.arange(len(deltas.columns))
    width = 0.8 / len(deltas.index)
    colors = plt.cm.viridis(np.linspace(0, 0.9, len(deltas.index)))

    for i, (decade, row) in enumerate(deltas.iterrows()):
        bars = ax.bar(
            x + i * width - 0.4 + width/2, row.values, width=width,
            label=f"{int(decade)}s", color=colors[i], edgecolor="black", linewidth=0.5
        )
        ax.bar_label(bars, fmt='%+.1f', padding=3, fontsize=8, rotation=90)

    ax.set_xticks(x)
    ax.set_xticklabels(deltas.columns, fontsize=11, fontweight="bold")
    ax.set_ylabel("Change in share (percentage points)", fontweight="bold", labelpad=10)
    ax.set_title(f"Decade-over-decade change in {TARGET_LABEL} share", pad=15)
    ax.axhline(0, color="black", linewidth=1.2)
    ax.grid(axis="y", alpha=0.3, linestyle="--")
    ax.spines['top'].set_visible(False)
    ax.spines['right'].set_visible(False)
    ax.legend(title="Decade", ncol=len(deltas.index), frameon=True, loc="upper left")
    
    fig.tight_layout()
    fig.savefig(path, dpi=200, bbox_inches="tight")
    plt.close(fig)
    log.info("Saved %s", path)


def _df_to_markdown(df: pd.DataFrame) -> str:
    """Convert DataFrame to Markdown table without external dependencies."""
    cols = [str(c) for c in df.columns]
    header = "| " + " | ".join(cols) + " |"
    separator = "|" + "|".join(["---"] * len(cols)) + "|"

    lines = [header, separator]
    for idx, row in df.iterrows():
        vals = [f"**{idx}**"]
        for v in row.values:
            if pd.isna(v):
                vals.append("—")
            elif isinstance(v, float):
                vals.append(f"{v:.1f}")
            else:
                vals.append(str(v))
        lines.append("| " + " | ".join(vals) + " |")
    return "\n".join(lines)


def generate_markdown_report(tables: Dict[str, pd.DataFrame], path: Path) -> None:
    shares = tables["share"]
    if shares.empty:
        return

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
            lines.append(
                f"- **{col}**: {first[col]:.1f}% → {last[col]:.1f}% (Δ {delta:+.1f} p.p.)"
            )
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

    collection = connect(args.mongo_uri, args.db, args.collection)
    movies = load_movies(collection)
    people = extract_people_records(movies)
    tables = build_gender_tables(people)

    shares = tables["share"]
    smoothed = smooth(shares, args.smooth)

    shares.round(3).to_csv(TABLES_DIR / "gender_share_by_year.csv")
    tables["long"].to_csv(TABLES_DIR / "gender_share_long.csv", index=False)
    decade_table(shares).to_csv(TABLES_DIR / "gender_share_by_decade.csv")
    
    plot_share_by_year(shares, smoothed, tables["ci_lower"], tables["ci_upper"], CHARTS_DIR / "gender_share_by_year.png")
    plot_decade_heatmap(shares, CHARTS_DIR / "gender_share_by_decade.png")
    plot_trends(shares, CHARTS_DIR / "gender_trend_by_decade.png")
    
    generate_markdown_report(tables, PROJECT_ROOT / "reports" / "gender_analysis_summary.md")

    if not shares.empty:
        log.info("Coverage window: %s → %s", shares.dropna(how="all").index[0], shares.dropna(how="all").index[-1])
        for col in shares.columns:
            delta = float(shares.dropna(how="all")[col].iloc[-1] - shares.dropna(how="all")[col].iloc[0])
            if np.isfinite(delta):
                log.info("  %-14s %5.1f%% → %5.1f%%  (Δ%+.1f p.p.)", col, shares.dropna(how="all")[col].iloc[0], shares.dropna(how="all")[col].iloc[-1], delta)

if __name__ == "__main__":
    main()