"""Analyze the gender composition of film participants by production country."""

import argparse
import os
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd
from dotenv import load_dotenv
from pymongo import MongoClient
from pymongo.errors import PyMongoError


PROJECT_ROOT = Path(__file__).resolve().parents[2]
CHARTS_DIR = PROJECT_ROOT / "reports" / "charts" / "task_3"
TABLES_DIR = PROJECT_ROOT / "reports" / "tables" / "task_3"

GENDERS = {
    1: ("women", "Women", "#ad4e68"),
    2: ("men", "Men", "#39658a"),
    3: ("non_binary", "Non-binary", "#d59946"),
    0: ("unknown", "Unknown", "#b4bec5"),
}
CHART_COUNTRY_LIMIT = 20
SCOPES = (
    ("", "Cast and crew", ("cast", "crew")),
    ("_cast", "Cast", ("cast",)),
    ("_crew", "Crew", ("crew",)),
)


def get_country_names(collection, year_filter):
    pipeline = [
        {"$match": year_filter},
        {"$unwind": "$production_countries"},
        {"$match": {"production_countries.name": {"$type": "string", "$ne": ""}}},
        {"$group": {
            "_id": "$production_countries.iso_3166_1",
            "name": {"$min": "$production_countries.name"},
        }},
    ]
    return {row["_id"]: row["name"] for row in collection.aggregate(pipeline)}


def get_gender_statistics(collection, year_filter, credit_groups, country_names):
    pipeline = [
        {"$match": year_filter},
        {"$project": {
            "countries": {"$setUnion": ["$production_countries.iso_3166_1", []]},
            "participants": {"$concatArrays": [
                {"$ifNull": [f"$credits.{group}", []]} for group in credit_groups
            ]},
        }},
        {"$unwind": "$participants"},
        {"$match": {"participants.id": {"$gt": 0}}},
        # Count each person once per film, even if they have multiple credits.
        {"$group": {
            "_id": {"movie": "$_id", "person": "$participants.id"},
            "countries": {"$first": "$countries"},
            "genders": {"$addToSet": "$participants.gender"},
        }},
        {"$set": {"known_genders": {"$setIntersection": ["$genders", [1, 2, 3]]}}},
        {"$unwind": "$countries"},
        {"$group": {
            "_id": {
                "country": "$countries",
                "gender": {"$cond": [
                    {"$eq": [{"$size": "$known_genders"}, 1]},
                    {"$arrayElemAt": ["$known_genders", 0]},
                    0,
                ]},
            },
            "participations": {"$sum": 1},
        }},
    ]

    counts = {}
    for row in collection.aggregate(pipeline, allowDiskUse=True):
        country = row["_id"]["country"]
        gender = row["_id"]["gender"]
        counts.setdefault(country, {})[gender] = row["participations"]

    categories = [column for column, _, _ in GENDERS.values()]
    frame = pd.DataFrame([
        {
            "country_code": country,
            "country_name": country_names.get(country, country),
            **{column: totals.get(code, 0) for code, (column, _, _) in GENDERS.items()},
        }
        for country, totals in counts.items()
    ], columns=["country_code", "country_name", *categories])
    frame["total_participations"] = frame[categories].sum(axis=1)
    frame["known_participations"] = frame["total_participations"] - frame["unknown"]
    for column in categories:
        frame[f"{column}_percent"] = frame[column] / frame["total_participations"] * 100
    known_total = frame["known_participations"].where(frame["known_participations"] > 0)
    for column in categories[:-1]:
        frame[f"{column}_known_percent"] = frame[column] / known_total * 100

    return frame.sort_values(["women", "country_code"], ascending=[False, True])


def save_gender_chart(frame, scope_label, period, path, *, known_only):
    countries = frame.sort_values(
        ["total_participations", "country_code"], ascending=[False, True]
    ).head(CHART_COUNTRY_LIMIT)
    categories = GENDERS.values()
    share_suffix = "_percent"
    denominator = "all participations"
    if known_only:
        countries = countries[countries["known_participations"] > 0]
        categories = [category for code, category in GENDERS.items() if code != 0]
        share_suffix = "_known_percent"
        denominator = "participations with known gender"

    top = countries.sort_values(
        [f"women{share_suffix}", "country_code"], ascending=[False, True]
    )
    fig, ax = plt.subplots(figsize=(13, max(4, 0.4 * len(top) + 2)), layout="constrained")
    ax.set_title(f"{scope_label} by production country ({period})")
    if top.empty:
        ax.text(0.5, 0.5, f"No data for {denominator}", ha="center", va="center", transform=ax.transAxes)
        ax.set_axis_off()
    else:
        positions = range(len(top))
        left = 0
        for column, label, color in categories:
            share = top[f"{column}{share_suffix}"]
            ax.barh(positions, share, left=left, label=label, color=color)
            left = left + share

        labels = [
            f"{name} · {share:.2f}%"
            for name, share in zip(top["country_name"], top[f"women{share_suffix}"])
        ]
        ax.set_yticks(positions, labels)
        ax.invert_yaxis()
        ax.set(xlabel=f"Share of {denominator} (%)", ylabel="Country · women's share", xlim=(0, 100))
        ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.12), ncol=len(categories))
    fig.savefig(path, dpi=150)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start-year", required=True, type=int, help="First release year (inclusive)")
    parser.add_argument("--end-year", required=True, type=int, help="Last release year (inclusive)")
    args = parser.parse_args()
    if not 1 <= args.start_year <= args.end_year <= 9999:
        parser.error("Expected 1 <= --start-year <= --end-year <= 9999")

    year_filter = {
        "release_year": {"$gte": args.start_year, "$lte": args.end_year},
        "production_countries.0": {"$exists": True},
    }
    load_dotenv(PROJECT_ROOT / ".env")
    mongo_uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    try:
        with MongoClient(mongo_uri, serverSelectionTimeoutMS=5000) as client:
            collection = client["tmdb_coursework"]["movies_clean"]
            country_names = get_country_names(collection, year_filter)
            reports = [
                (suffix, label, get_gender_statistics(collection, year_filter, groups, country_names))
                for suffix, label, groups in SCOPES
            ]
    except PyMongoError as exc:
        raise SystemExit(f"MongoDB error: {exc}") from exc

    if all(frame.empty for _, _, frame in reports):
        raise SystemExit("No films with production countries and participants in this period.")

    filename = f"gender_by_country_{args.start_year}_{args.end_year}"
    TABLES_DIR.mkdir(parents=True, exist_ok=True)
    CHARTS_DIR.mkdir(parents=True, exist_ok=True)
    period = f"{args.start_year}–{args.end_year}"
    for suffix, label, frame in reports:
        table_path = TABLES_DIR / f"{filename}{suffix}.csv"
        frame.to_csv(table_path, index=False, float_format="%.2f")
        print(f"{label}: {len(frame)} production countries")
        print(f"Table saved to: {table_path}")
        for known_only, chart_suffix in ((False, ""), (True, "_known")):
            chart_path = CHARTS_DIR / f"{filename}{suffix}{chart_suffix}.png"
            save_gender_chart(frame, label, period, chart_path, known_only=known_only)
            print(f"Chart saved to: {chart_path}")


if __name__ == "__main__":
    main()
