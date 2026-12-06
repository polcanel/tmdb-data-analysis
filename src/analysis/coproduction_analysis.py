
import os
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd
from dotenv import load_dotenv
from pymongo import MongoClient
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
    """Connect to MongoDB and return the client and movies collection."""
    client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000
    )

    try:
        # MongoClient connects lazily; ping checks that MongoDB is reachable.
        client.admin.command("ping")
    except PyMongoError as exc:
        client.close()
        raise ConnectionError(
            "Could not connect to MongoDB. Check that the MongoDB container "
            "is running and that MONGO_URI in .env is correct."
        ) from exc

    db = client[DATABASE_NAME]
    return client, db[COLLECTION_NAME]


def get_general_statistics(collection):
    """Calculate general statistics about movie co-productions."""

    total_movies = collection.count_documents({})
    coproductions = collection.count_documents({
        "is_coproduction": True
    })
    national_movies = collection.count_documents({
        "is_coproduction": False
    })
    unknown = collection.count_documents({
        "is_coproduction": None
    })

    known_movies = coproductions + national_movies

    coproduction_share = (
        coproductions / known_movies * 100
        if known_movies else 0
    )

    return {
        "total_movies": total_movies,
        "coproductions": coproductions,
        "national_movies": national_movies,
        "unknown": unknown,
        "coproduction_share_percent": round(
            coproduction_share, 2
        )
    }


def get_yearly_statistics(collection):
    """Calculate annual co-production statistics."""

    pipeline = [
        {
            "$group": {
                "_id": "$release_year",
                "total_movies": {"$sum": 1},
                "coproductions": {
                    "$sum": {
                        "$cond": [
                            {"$eq": ["$is_coproduction", True]},
                            1,
                            0
                        ]
                    }
                },
                "national_movies": {
                    "$sum": {
                        "$cond": [
                            {"$eq": ["$is_coproduction", False]},
                            1,
                            0
                        ]
                    }
                },
                "unknown": {
                    "$sum": {
                        "$cond": [
                            {"$eq": ["$is_coproduction", None]},
                            1,
                            0
                        ]
                    }
                }
            }
        },
        {
            "$project": {
                "_id": 0,
                "year": "$_id",
                "total_movies": 1,
                "coproductions": 1,
                "national_movies": 1,
                "unknown": 1,
                "coproduction_share": {
                    "$cond": [
                        {
                            "$gt": [
                                {
                                    "$add": [
                                        "$coproductions",
                                        "$national_movies"
                                    ]
                                },
                                0
                            ]
                        },
                        {
                            "$multiply": [
                                {
                                    "$divide": [
                                        "$coproductions",
                                        {
                                            "$add": [
                                                "$coproductions",
                                                "$national_movies"
                                            ]
                                        }
                                    ]
                                },
                                100
                            ]
                        },
                        0
                    ]
                }
            }
        },
        {"$sort": {"year": 1}}
    ]

    results = list(collection.aggregate(pipeline))

    df = pd.DataFrame(results)

    if not df.empty:
        df["year"] = pd.to_numeric(df["year"], errors="coerce")
        df = df.dropna(subset=["year"])
        df["year"] = df["year"].astype(int)
        df["coproduction_share"] = df[
            "coproduction_share"
        ].round(2)

    return df



def get_top_country_pairs(collection, limit=20):
    """Find the most frequent international co-production pairs."""

    pipeline = [
        {
            "$match": {
                "is_coproduction": True,
                "production_countries": {"$type": "array"}
            }
        },
        {
            "$set": {
                "countries_a": "$production_countries",
                "countries_b": "$production_countries"
            }
        },
        {"$unwind": "$countries_a"},
        {"$unwind": "$countries_b"},
        {
            "$match": {
                "$expr": {
                    "$lt": [
                        "$countries_a.iso_3166_1",
                        "$countries_b.iso_3166_1"
                    ]
                }
            }
        },
        {
            "$group": {
                "_id": {
                    "country_a": "$countries_a.iso_3166_1",
                    "name_a": "$countries_a.name",
                    "country_b": "$countries_b.iso_3166_1",
                    "name_b": "$countries_b.name"
                },
                "films_count": {"$sum": 1}
            }
        },
        {"$sort": {"films_count": -1}},
        {"$limit": limit},
        {
            "$project": {
                "_id": 0,
                "country_a": "$_id.country_a",
                "name_a": "$_id.name_a",
                "country_b": "$_id.country_b",
                "name_b": "$_id.name_b",
                "films_count": 1
            }
        }
    ]

    results = list(collection.aggregate(pipeline))
    return pd.DataFrame(results)


def get_country_pairs_by_decade(collection, limit=10):
    """Get decade-by-decade statistics for the top country pairs."""

    pipeline = [
        {
            "$match": {
                "is_coproduction": True,
                "production_countries": {"$type": "array"},
                "release_year": {"$gte": 1900, "$lte": 2025}
            }
        },
        {
            "$set": {
                "countries_a": "$production_countries",
                "countries_b": "$production_countries"
            }
        },
        {"$unwind": "$countries_a"},
        {"$unwind": "$countries_b"},
        {
            "$match": {
                "$expr": {
                    "$lt": [
                        "$countries_a.iso_3166_1",
                        "$countries_b.iso_3166_1"
                    ]
                }
            }
        },
        {
            "$group": {
                "_id": {
                    "country_a": "$countries_a.iso_3166_1",
                    "name_a": "$countries_a.name",
                    "country_b": "$countries_b.iso_3166_1",
                    "name_b": "$countries_b.name",
                    "decade": {
                        "$subtract": [
                            "$release_year",
                            {"$mod": ["$release_year", 10]}
                        ]
                    }
                },
                "films_count": {"$sum": 1}
            }
        },
        {
            "$sort": {
                "_id.country_a": 1,
                "_id.country_b": 1,
                "_id.decade": 1
            }
        },
        {
            "$group": {
                "_id": {
                    "country_a": "$_id.country_a",
                    "name_a": "$_id.name_a",
                    "country_b": "$_id.country_b",
                    "name_b": "$_id.name_b"
                },
                "total_films": {"$sum": "$films_count"},
                "decades": {
                    "$push": {
                        "decade": "$_id.decade",
                        "films_count": "$films_count"
                    }
                }
            }
        },
        {"$sort": {"total_films": -1}},
        {"$limit": limit}
    ]

    results = list(collection.aggregate(pipeline))

    rows = []

    for pair in results:
        for decade_data in pair["decades"]:
            rows.append({
                "country_a": pair["_id"]["country_a"],
                "name_a": pair["_id"]["name_a"],
                "country_b": pair["_id"]["country_b"],
                "name_b": pair["_id"]["name_b"],
                "decade": decade_data["decade"],
                "films_count": decade_data["films_count"],
                "pair_total": pair["total_films"]
            })

    return pd.DataFrame(rows)



def get_country_count_distribution(collection):
    """Calculate distribution of co-productions by number of countries."""

    pipeline = [
        {
            "$match": {
                "is_coproduction": True,
                "production_countries": {"$type": "array"}
            }
        },
        {
            "$project": {
                "country_count": {
                    "$size": "$production_countries"
                }
            }
        },
        {
            "$project": {
                "category": {
                    "$switch": {
                        "branches": [
                            {
                                "case": {"$eq": ["$country_count", 2]},
                                "then": "2 countries"
                            },
                            {
                                "case": {"$eq": ["$country_count", 3]},
                                "then": "3 countries"
                            },
                            {
                                "case": {"$eq": ["$country_count", 4]},
                                "then": "4 countries"
                            }
                        ],
                        "default": "5+ countries"
                    }
                }
            }
        },
        {
            "$group": {
                "_id": "$category",
                "films_count": {"$sum": 1}
            }
        }
    ]

    results = list(collection.aggregate(pipeline))

    df = pd.DataFrame(results)

    if df.empty:
        return pd.DataFrame(
            columns=["category", "films_count", "share_percent"]
        )

    df = df.rename(columns={"_id": "category"})

    # Define a logical order for categories
    category_order = {
        "2 countries": 1,
        "3 countries": 2,
        "4 countries": 3,
        "5+ countries": 4
    }

    df["sort_order"] = df["category"].map(category_order)
    df = df.sort_values("sort_order").drop(columns="sort_order")

    total = df["films_count"].sum()

    df["share_percent"] = (
        df["films_count"] / total * 100
    ).round(2)

    return df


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
        label="International co-productions"
    )

    plt.title("International Co-productions by Year")
    plt.xlabel("Release year")
    plt.ylabel("Number of films")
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
        label="Co-production share"
    )

    plt.title("Share of International Co-productions by Year")
    plt.xlabel("Release year")
    plt.ylabel("Share of co-productions (%)")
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

    plt.title("Top International Co-production Country Pairs")
    plt.xlabel("Number of films")
    plt.ylabel("Country pair")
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

    plt.title("Co-productions by Number of Countries")
    plt.xlabel("Number of production countries")
    plt.ylabel("Number of films")
    plt.grid(axis="y", alpha=0.3)

    # Display values above bars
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
            client.close()


if __name__ == "__main__":
    main()
