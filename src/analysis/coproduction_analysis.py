
import os
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd
from dotenv import load_dotenv
from pyspark.sql import functions as F
from src.analysis.spark_common import read_movies
from pymongo.errors import PyMongoError


# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]
REPORTS_DIR = PROJECT_ROOT / "reports"
CHARTS_DIR = REPORTS_DIR / "charts"
TABLES_DIR = REPORTS_DIR / "tables"

# Load local project settings from .env (if the file exists).
load_dotenv(PROJECT_ROOT / ".env")


# MongoDB configuration
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
DATABASE_NAME = "tmdb_coursework"
COLLECTION_NAME = "movies_clean"


def get_collection():
    return read_movies(MONGO_URI, DATABASE_NAME, COLLECTION_NAME)


def get_general_statistics(collection):
    row = collection.agg(
        F.count('*').alias('total_movies'),
        F.count(F.when(F.col('is_coproduction') == True, 1)).alias('coproductions'),
        F.count(F.when(F.col('is_coproduction') == False, 1)).alias('national_movies'),
        F.count(F.when(F.col('is_coproduction').isNull(), 1)).alias('unknown')
    ).first().asDict()
    known = row['coproductions'] + row['national_movies']
    row['coproduction_share_percent'] = round(row['coproductions'] / known * 100, 2) if known else 0
    return row


def get_yearly_statistics(collection):
    grouped = collection.groupBy('release_year').agg(
        F.count('*').alias('total_movies'),
        F.count(F.when(F.col('is_coproduction') == True, 1)).alias('coproductions'),
        F.count(F.when(F.col('is_coproduction') == False, 1)).alias('national_movies'),
        F.count(F.when(F.col('is_coproduction').isNull(), 1)).alias('unknown'))
    known = F.col('coproductions') + F.col('national_movies')
    return (grouped.filter(F.col('release_year').isNotNull())
            .withColumnRenamed('release_year', 'year')
            .withColumn('coproduction_share', F.round(F.when(known > 0,
                        F.col('coproductions') / known * 100).otherwise(0), 2))
            .orderBy('year').toPandas())



def _country_pairs(collection):
    return (collection.filter(F.col('is_coproduction') == True)
            .withColumn('a', F.explode('production_countries'))
            .withColumn('b', F.explode('production_countries'))
            .filter(F.col('a.iso_3166_1') < F.col('b.iso_3166_1'))
            .select('release_year', F.col('a.iso_3166_1').alias('country_a'),
                    F.col('a.name').alias('name_a'), F.col('b.iso_3166_1').alias('country_b'),
                    F.col('b.name').alias('name_b')))


def get_top_country_pairs(collection, limit=10):
    return (_country_pairs(collection)
            .groupBy('country_a', 'name_a', 'country_b', 'name_b')
            .agg(F.count('*').alias('films_count'))
            .orderBy(F.desc('films_count'), 'country_a', 'country_b')
            .limit(limit).toPandas())


def get_country_pairs_by_decade(collection, limit=10):
    pairs = _country_pairs(collection.filter(F.col('release_year').between(1900, 2025)))
    keys = ['country_a', 'name_a', 'country_b', 'name_b']
    decades = (pairs.withColumn('decade', F.col('release_year') - F.pmod('release_year', F.lit(10)))
               .groupBy(*keys, 'decade').agg(F.count('*').alias('films_count')))
    top = (decades.groupBy(*keys).agg(F.sum('films_count').alias('pair_total'))
           .orderBy(F.desc('pair_total'), 'country_a', 'country_b').limit(limit))
    # Явное null-safe соединение сохраняет пары с неизвестными названиями стран.
    a, b = decades.alias('a'), top.alias('b')
    condition = a[keys[0]].eqNullSafe(b[keys[0]])
    for key in keys[1:]:
        condition = condition & a[key].eqNullSafe(b[key])
    return (a.join(b, condition).select(*[a[k] for k in keys], a['decade'],
              a['films_count'], b['pair_total'])
            .orderBy(F.desc('pair_total'), 'country_a', 'country_b', 'decade').toPandas())



def get_country_count_distribution(collection):
    countries = (collection.filter(F.col('is_coproduction') == True)
                 .withColumn('country_count', F.size('production_countries')))
    grouped = (countries.withColumn('category', F.when(F.col('country_count') == 2, '2 countries')
        .when(F.col('country_count') == 3, '3 countries')
        .when(F.col('country_count') == 4, '4 countries').otherwise('5+ countries'))
        .groupBy('category').agg(F.count('*').alias('films_count')))
    from pyspark.sql.window import Window
    return (grouped.withColumn('share_percent', F.round(F.col('films_count') /
                F.sum('films_count').over(Window.partitionBy()) * 100, 2))
            .orderBy('category').toPandas())


def validate_results(statistics, country_count_df):
    """Check that the main aggregates are internally consistent."""

    classified_movies = (
        statistics["coproductions"]
        + statistics["national_movies"]
        + statistics["unknown"]
    )

    if classified_movies != statistics["total_movies"]:
        raise ValueError(
            "Data validation failed: co-productions + national movies + "
            "unknown movies do not equal the total movie count."
        )

    country_count_total = (
        int(country_count_df["films_count"].sum())
        if not country_count_df.empty
        else 0
    )

    if country_count_total != statistics["coproductions"]:
        raise ValueError(
            "Data validation failed: the country-count distribution "
            "does not add up to the total number of co-productions."
        )

    if not country_count_df.empty:
        share_total = float(country_count_df["share_percent"].sum())
        if abs(share_total - 100) > 0.1:
            raise ValueError(
                "Data validation failed: country-count percentages "
                f"sum to {share_total:.2f}%, not approximately 100%."
            )

    print("Data validation: all consistency checks passed.")


def create_yearly_charts(df):
    """Create and save yearly co-production charts."""

    if df.empty:
        print("No yearly data available for charts.")
        return

    # Exclude invalid years and sort data
    df = df.sort_values("year").copy()

    # Chart 1: Number of co-productions per year
    plt.figure(figsize=(14, 6))
    
    plt.plot(
        df["year"],
        df["coproductions"],
        linewidth=2,
        label="Международные копродукции"
    )

    plt.title("Международные копродукции по годам")
    plt.xlabel("Год выпуска")
    plt.ylabel("Количество копродукций")
    plt.grid(alpha=0.3)
    plt.legend()
    plt.tight_layout()

    count_path = CHARTS_DIR / "coproductions_by_year.png"
    plt.savefig(count_path, dpi=150)
    plt.close()

    # Chart 2: Co-production share per year
    plt.figure(figsize=(14, 6))

    plt.plot(
        df["year"],
        df["coproduction_share"],
        linewidth=2,
        label="Доля копродукций"
    )

    plt.title("Доля международных копродукций по годам")
    plt.xlabel("Год выпуска")
    plt.ylabel("Доля копродукций (%)")
    plt.grid(alpha=0.3)
    plt.legend()
    plt.tight_layout()

    share_path = CHARTS_DIR / "coproduction_share_by_year.png"
    plt.savefig(share_path, dpi=150)
    plt.close()

    print("\nCharts saved:")
    print(count_path)
    print(share_path)



def create_top_pairs_chart(df):
    """Create a horizontal bar chart of the most frequent country pairs."""

    if df.empty:
        print("No country pair data available.")
        return

    chart_df = df.copy()

    chart_df["pair"] = (
        chart_df["name_a"] + " — " + chart_df["name_b"]
    )

    chart_df = chart_df.sort_values("films_count")

    plt.figure(figsize=(12, 9))

    plt.barh(
        chart_df["pair"],
        chart_df["films_count"]
    )

    plt.title("Популярные пары стран в международных копродукциях")
    plt.xlabel("Количество копродукций")
    plt.ylabel("Пара стран-производителей")
    plt.grid(axis="x", alpha=0.3)
    plt.tight_layout()

    chart_path = CHARTS_DIR / "top_country_pairs.png"
    plt.savefig(chart_path, dpi=150)
    plt.close()

    print(f"Country pairs chart saved to: {chart_path}")


def create_country_count_chart(df):
    """Create a chart showing co-productions by number of countries."""

    if df.empty:
        print("No country count data available.")
        return

    plt.figure(figsize=(10, 6))

    bars = plt.bar(
        df["category"],
        df["films_count"]
    )

    plt.title("Количество копродукций по числу стран-производителей")
    plt.xlabel("Число стран-производителей")
    plt.ylabel("Количество копродукций")
    plt.grid(axis="y", alpha=0.3)

    max_height = df["films_count"].max()
    plt.ylim(0, max_height * 1.18)

    for bar, percentage in zip(bars, df["share_percent"]):
        height = bar.get_height()

        plt.text(
            bar.get_x() + bar.get_width() / 2,
            height,
            f"{int(height):,}\n{percentage:.1f}%",
            ha="center",
            va="bottom"
        )

    plt.tight_layout()

    chart_path = CHARTS_DIR / "country_count_distribution.png"
    plt.savefig(chart_path, dpi=150)
    plt.close()

    print(f"Country count chart saved to: {chart_path}")


def main():
    """Run the co-production analysis."""

    CHARTS_DIR.mkdir(parents=True, exist_ok=True)
    TABLES_DIR.mkdir(parents=True, exist_ok=True)

    client = None

    try:
        client, collection = get_collection()

        print("\n=== INTERNATIONAL CO-PRODUCTION ANALYSIS ===")
        plt.rcParams.update({
    'font.size': 16,
    'axes.titlesize': 16,
    'axes.labelsize': 16,
    'xtick.labelsize': 16,
    'ytick.labelsize': 16,
    'legend.fontsize': 16,
})

        statistics = get_general_statistics(collection)

        print("\nGeneral statistics:")
        for key, value in statistics.items():
            print(f"{key}: {value}")

        yearly_df = get_yearly_statistics(collection)

        yearly_path = TABLES_DIR / "yearly_statistics.csv"
        yearly_df.to_csv(yearly_path, index=False)
        create_yearly_charts(yearly_df)

        print("\nYearly statistics:")
        print(yearly_df.tail(10).to_string(index=False))

        print(f"\nYearly table saved to: {yearly_path}")

        # Top international country pairs
        pairs_df = get_top_country_pairs(collection)

        pairs_path = TABLES_DIR / "top_country_pairs.csv"
        pairs_df.to_csv(pairs_path, index=False)

        print("\nTop 10 country pairs:")
        print(pairs_df.head(10).to_string(index=False))

        create_top_pairs_chart(pairs_df)

        # Country pair dynamics by decade
        pairs_decade_df = get_country_pairs_by_decade(collection)

        pairs_decade_path = TABLES_DIR / "country_pairs_by_decade.csv"
        pairs_decade_df.to_csv(pairs_decade_path, index=False)

        print("\nCountry pair statistics by decade:")
        print(pairs_decade_df.head(20).to_string(index=False))

        # Distribution by number of production countries
        country_count_df = get_country_count_distribution(collection)

        validate_results(statistics, country_count_df)

        country_count_path = (
            TABLES_DIR / "country_count_distribution.csv"
        )
        country_count_df.to_csv(country_count_path, index=False)

        print("\nCo-productions by number of countries:")
        print(country_count_df.to_string(index=False))

        create_country_count_chart(country_count_df)

    except ConnectionError as exc:
        print(f"\nERROR: {exc}")
        raise SystemExit(1) from exc
    except PyMongoError as exc:
        print(f"\nMongoDB operation failed: {exc}")
        raise SystemExit(1) from exc
    finally:
        if client is not None:
            client.stop()


if __name__ == "__main__":
    main()
