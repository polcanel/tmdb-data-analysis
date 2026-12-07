"""Analyze the gender composition of film participants by production country."""

import argparse
import os
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd
from dotenv import load_dotenv
from pyspark.sql import functions as F
from src.analysis.spark_common import read_movies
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


def _country_period(collection, year_filter):
    years = year_filter['release_year']
    return collection.filter(F.col('release_year').between(years['$gte'], years['$lte']) &
                             (F.size('production_countries') > 0))


def get_country_names(collection, year_filter):
    rows = (_country_period(collection, year_filter)
            .select(F.explode('production_countries').alias('country'))
            .filter(F.col('country.name').isNotNull() & (F.col('country.name') != ''))
            .groupBy(F.col('country.iso_3166_1').alias('code'))
            .agg(F.min('country.name').alias('name')).collect())
    return {r['code']: r['name'] for r in rows}


def get_gender_statistics(collection, year_filter, credit_groups, country_names):
    df = _country_period(collection, year_filter)
    empty = F.array().cast('array<struct<id:bigint,gender:bigint,job:string,order:bigint>>')
    arrays = [F.coalesce(F.col('credits.' + g), empty) for g in credit_groups]
    participants = arrays[0] if len(arrays) == 1 else F.concat(*arrays)
    people = (df.select('_id', F.array_distinct('production_countries.iso_3166_1').alias('countries'),
                        F.explode(participants).alias('person'))
              .filter(F.col('person.id') > 0)
              .groupBy('_id', 'person.id').agg(F.first('countries').alias('countries'),
                         F.collect_set(F.when(F.col('person.gender').isin(1, 2, 3),
                                              F.col('person.gender'))).alias('known'))
              .withColumn('gender', F.when(F.size('known') == 1, F.element_at('known', 1)).otherwise(0))
              .withColumn('country_code', F.explode('countries')))
    grouped = people.groupBy('country_code').agg(*[
        F.count(F.when(F.col('gender') == code, 1)).alias(column)
        for code, (column, _, _) in GENDERS.items()])
    categories = [column for column, _, _ in GENDERS.values()]
    grouped = grouped.withColumn('total_participations', sum(F.col(c) for c in categories))
    grouped = grouped.withColumn('known_participations', F.col('total_participations') - F.col('unknown'))
    for c in categories:
        grouped = grouped.withColumn(c + '_percent', F.col(c) / F.col('total_participations') * 100)
    for c in categories[:-1]:
        grouped = grouped.withColumn(c + '_known_percent', F.when(F.col('known_participations') > 0,
                                                F.col(c) / F.col('known_participations') * 100))
    # В Python поступает только небольшая итоговая таблица по странам.
    frame = grouped.orderBy(F.desc('women'), 'country_code').toPandas()
    frame.insert(1, 'country_name', frame['country_code'].map(lambda c: country_names.get(c, c)))
    return frame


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
    spark, collection = read_movies(mongo_uri)
    try:
        country_names = get_country_names(collection, year_filter)
        reports = [
            (suffix, label, get_gender_statistics(collection, year_filter, groups, country_names))
            for suffix, label, groups in SCOPES
        ]
    finally:
        spark.stop()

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