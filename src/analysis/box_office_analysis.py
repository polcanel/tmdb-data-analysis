
"""Задача 4. Прогнозирование кассовых сборов фильмов с помощью Spark MLlib."""

import argparse
import json
import math
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import HashingTF, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor

from src.analysis.spark_common import read_movies


ROOT = Path(__file__).resolve().parents[2]
ARTIFACTS = ROOT / "reports" / "task4"

MIN_YEAR = 1900
MAX_YEAR = 2025
MIN_BUDGET = 1000
MIN_RUNTIME = 40
SEED = 42

MODEL_NAMES = (
    "baseline",
    "budget_only",
    "linear",
    "random_forest",
)


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)

    temp = path.with_suffix(".tmp")

    temp.write_text(
        json.dumps(
            value,
            ensure_ascii=False,
            indent=2,
            allow_nan=False,
        ),
        encoding="utf-8",
    )

    temp.replace(path)


def features(df):
    """Единое преобразование признаков для обучения и прогнозирования."""

    empty = F.array().cast("array<string>")

    genres = F.filter(
        F.coalesce(F.col("genre_names"), empty),
        lambda x: x.isNotNull() & (F.trim(x) != ""),
    )

    countries = F.filter(
        F.coalesce(F.col("country_codes"), empty),
        lambda x: x.isNotNull() & (F.trim(x) != ""),
    )

    language = F.lower(
        F.trim(
            F.coalesce(
                F.col("original_language"),
                F.lit("unknown"),
            )
        )
    )

    language = F.when(
        language == "",
        F.lit("unknown"),
    ).otherwise(language)

    return (
        df.withColumn("log_budget", F.log1p("budget"))
        .withColumn(
            "runtime_value",
            F.col("runtime").cast("double"),
        )
        .withColumn(
            "tokens",
            F.concat(
                F.array_distinct(
                    F.transform(
                        genres,
                        lambda x: F.concat(
                            F.lit("genre:"),
                            F.lower(F.trim(x)),
                        ),
                    )
                ),
                F.array_distinct(
                    F.transform(
                        countries,
                        lambda x: F.concat(
                            F.lit("country:"),
                            F.upper(F.trim(x)),
                        ),
                    )
                ),
                F.array(
                    F.concat(
                        F.lit("language:"),
                        language,
                    )
                ),
            ),
        )
    )


def prepare(movies):
    """Формирование финансовой исследовательской выборки."""

    return (
        movies.filter(
            (F.col("budget") >= MIN_BUDGET)
            & (F.col("revenue") > 0)
            & (F.col("runtime") >= MIN_RUNTIME)
            & F.col("release_year").between(MIN_YEAR, MAX_YEAR)
            & F.col("id").isNotNull()
        )
        .select(
            F.col("id").alias("movie_id"),
            "title",
            "budget",
            "revenue",
            "runtime",
            F.col("release_year").cast("double").alias("year"),
            F.coalesce(
                F.month(F.to_date("release_date")),
                F.lit(0),
            ).cast("double").alias("month"),
            "original_language",
            F.col("genres.name").alias("genre_names"),
            F.col("production_countries.iso_3166_1").alias(
                "country_codes"
            ),
        )
        .dropDuplicates(["movie_id"])
        .withColumn("label", F.log1p("revenue"))
    )


def split_years(df):
    """Хронологическое разделение примерно в пропорции 70/15/15."""

    counts = [
        (int(r.year), r["count"])
        for r in df.groupBy("year")
        .count()
        .orderBy("year")
        .collect()
    ]

    if len(counts) < 3:
        raise ValueError(
            "Нужно не менее трех разных годов выпуска."
        )

    total = sum(n for _, n in counts)

    cumulative = 0
    train_i = 0

    for i, (_, n) in enumerate(counts[:-2]):
        cumulative += n
        train_i = i

        if cumulative >= total * 0.70:
            break

    val_i = train_i + 1

    cumulative = sum(
        n for _, n in counts[:val_i + 1]
    )

    while (
        val_i < len(counts) - 2
        and cumulative < total * 0.85
    ):
        val_i += 1
        cumulative += counts[val_i][1]

    return counts[train_i][0], counts[val_i][0]


def linear_regressor():
    return LinearRegression(
        labelCol="label",
        maxIter=80,
        regParam=0.1,
        elasticNetParam=0.0,
        solver="l-bfgs",
    )


def pipeline(regressor):
    """Полная модель: семь исходных характеристик фильма."""

    return Pipeline(
        stages=[
            HashingTF(
                inputCol="tokens",
                outputCol="category_vector",
                numFeatures=128,
                binary=True,
            ),
            VectorAssembler(
                inputCols=[
                    "log_budget",
                    "year",
                    "month",
                    "runtime_value",
                    "category_vector",
                ],
                outputCol="features",
            ),
            regressor,
        ]
    )


def make_pipeline(name, trees=40):
    """Создание модели с фиксированными гиперпараметрами."""

    if name == "budget_only":
        return Pipeline(
            stages=[
                VectorAssembler(
                    inputCols=["log_budget"],
                    outputCol="features",
                ),
                linear_regressor(),
            ]
        )

    if name == "linear":
        return pipeline(linear_regressor())

    if name == "random_forest":
        return pipeline(
            RandomForestRegressor(
                labelCol="label",
                numTrees=trees,
                maxDepth=5,
                seed=SEED,
            )
        )

    raise ValueError(f"Неизвестная модель: {name}")


def fit_model(name, data, trees=40):
    """Обучение одного из четырех методов."""

    if name == "baseline":
        return float(
            data.approxQuantile(
                "revenue",
                [0.5],
                0.001,
            )[0]
        )

    return make_pipeline(name, trees).fit(
        features(data)
    )


def predict_dataframe(name, model, data):
    """Получение прогнозов в логарифмической шкале."""

    if name == "baseline":
        return data.withColumn(
            "prediction",
            F.lit(math.log1p(model)),
        )

    return model.transform(features(data))


def add_errors(predictions):
    """Возвращение к денежной шкале и расчет ошибок."""

    return (
        predictions.withColumn(
            "log_prediction",
            F.greatest(
                F.lit(0.0),
                F.col("prediction"),
            ),
        )
        .withColumn(
            "predicted_revenue",
            F.exp(F.col("log_prediction")) - 1.0,
        )
        .withColumn(
            "signed_error",
            F.col("predicted_revenue") - F.col("revenue"),
        )
        .withColumn(
            "absolute_error",
            F.abs(F.col("signed_error")),
        )
        .withColumn(
            "absolute_percentage_error",
            100.0
            * F.col("absolute_error")
            / F.col("revenue"),
        )
    )


def evaluate(predictions):
    """Расчет MAE, RMSE, RMSLE и MdAPE."""

    errors = add_errors(predictions)

    row = errors.agg(
        F.avg("absolute_error").alias("mae_usd"),

        F.sqrt(
            F.avg(
                F.pow(F.col("signed_error"), 2)
            )
        ).alias("rmse_usd"),

        F.sqrt(
            F.avg(
                F.pow(
                    F.col("log_prediction")
                    - F.col("label"),
                    2,
                )
            )
        ).alias("rmsle"),

        F.percentile_approx(
            "absolute_percentage_error",
            0.5,
            10000,
        ).alias("mdape_percent"),

        F.count("*").alias("n"),
    ).first().asDict()

    if not all(
        v is not None and math.isfinite(v)
        for v in row.values()
    ):
        raise ValueError(
            "Получены некорректные значения метрик."
        )

    return row


def data_profile(data):
    """
    Размер подготовленной выборки в UTF-8 JSON-представлении.

    Это логический объем аналитических данных, а не физический
    размер коллекции MongoDB или объем сетевого трафика.
    """

    columns = [
        F.col(name)
        for name in data.columns
        if name != "label"
    ]

    json_row = F.to_json(
        F.struct(*columns),
        options={"ignoreNullFields": "false"},
    )

    result = data.agg(
        F.count("*").alias("rows"),
        F.sum(
            F.length(
                F.encode(json_row, "UTF-8")
            ) + 1
        ).alias("bytes"),
    ).first().asDict()

    return {
        "rows": int(result["rows"]),
        "bytes": int(result["bytes"] or 0),
    }


def get_bounds(data):
    row = data.agg(
        F.min("budget").alias("budget_min"),
        F.max("budget").alias("budget_max"),
        F.min("year").alias("year_min"),
        F.max("year").alias("year_max"),
    ).first().asDict()

    return {
        "budget": {
            "min": int(row["budget_min"]),
            "max": int(row["budget_max"]),
        },
        "year": {
            "min": int(row["year_min"]),
            "max": int(row["year_max"]),
        },
    }


def plot_results(df, dest):
    """Визуализация результатов на тестовой выборке."""

    import matplotlib

    matplotlib.use("Agg")

    import matplotlib.pyplot as plt

    n = len(df)

    # SymLog позволяет отобразить и нулевые прогнозы.
    fig, ax = plt.subplots(figsize=(8, 6))

    ax.scatter(
        df["revenue"],
        df["predicted_revenue"],
        alpha=0.35,
        s=12,
    )

    upper = max(
        float(df["revenue"].max()),
        float(df["predicted_revenue"].max()),
        1.0,
    )

    ax.plot(
        [0, upper],
        [0, upper],
        "--",
        color="gray",
        label="Идеальный прогноз",
    )

    ax.set_xscale("symlog", linthresh=1)
    ax.set_yscale("symlog", linthresh=1)

    ax.set(
        xlabel="Фактические сборы, USD",
        ylabel="Прогнозируемые сборы, USD",
        title=f"Фактические и прогнозируемые сборы (n={n})",
    )

    ax.legend()
    ax.grid(alpha=0.2)

    fig.tight_layout()
    fig.savefig(
        dest / "prediction_scatter.png",
        dpi=150,
    )
    plt.close(fig)

    # Распределение знаковой ошибки.
    fig, ax = plt.subplots(figsize=(8, 5))

    ax.hist(
        df["signed_error"] / 1e6,
        bins=40,
    )

    ax.axvline(
        0,
        color="gray",
        linestyle="--",
    )

    ax.set(
        xlabel="Прогноз − факт, млн USD",
        ylabel="Количество фильмов",
        title=f"Распределение ошибок (n={n})",
    )

    fig.tight_layout()
    fig.savefig(
        dest / "errors.png",
        dpi=150,
    )
    plt.close(fig)


def train(movies, output=ARTIFACTS, trees=40):
    """Полный цикл исследования и подготовки итоговой модели."""

    started = time.perf_counter()

    run = (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        + "_"
        + uuid.uuid4().hex[:8]
    )

    dest = output / "runs" / run
    dest.mkdir(parents=True)

    print(
        "Подготовка финансовой выборки...",
        flush=True,
    )

    data = prepare(movies).persist(
        StorageLevel.DISK_ONLY
    )

    try:
        # Этап 1. Подготовка данных.
        profile = data_profile(data)

        if profile["rows"] < 60:
            raise ValueError(
                "Недостаточно финансовых данных."
            )

        train_end, val_end = split_years(data)

        tr = data.filter(
            F.col("year") <= train_end
        )

        va = data.filter(
            (F.col("year") > train_end)
            & (F.col("year") <= val_end)
        )

        te = data.filter(
            F.col("year") > val_end
        )

        sizes = {
            "train": tr.count(),
            "validation": va.count(),
            "test": te.count(),
        }

        if min(sizes.values()) < 5:
            raise ValueError(
                "В каждой выборке должно быть не менее пяти фильмов."
            )

        if sum(sizes.values()) != profile["rows"]:
            raise ValueError(
                "Нарушена целостность разделения данных."
            )

        evaluation_bounds = get_bounds(tr)

        preparation_seconds = (
            time.perf_counter() - started
        )

        print(
            f"Размер выборки: {profile['rows']}",
            flush=True,
        )

        print(
            f"Разделение: {sizes}",
            flush=True,
        )

        # Этап 2. Обучение и валидация.
        validation_started = time.perf_counter()

        models = {}
        validation = {}
        model_timings = {}

        for name in MODEL_NAMES:
            print(
                f"Обучение: {name}",
                flush=True,
            )

            fit_started = time.perf_counter()

            model = fit_model(
                name,
                tr,
                trees,
            )

            fit_seconds = (
                time.perf_counter() - fit_started
            )

            models[name] = model

            validation_time = time.perf_counter()

            validation[name] = evaluate(
                predict_dataframe(
                    name,
                    model,
                    va,
                )
            )

            model_timings[name] = {
                "fit_seconds": fit_seconds,
                "validation_seconds": (
                    time.perf_counter()
                    - validation_time
                ),
            }

        # Выбор исключительно по валидационной выборке.
        best = min(
            MODEL_NAMES,
            key=lambda name: validation[name]["rmsle"],
        )

        validation_seconds = (
            time.perf_counter() - validation_started
        )

        print(
            f"Выбранная модель: {best}",
            flush=True,
        )

        # Этап 3. Независимое тестирование всех моделей.
        testing_started = time.perf_counter()

        tests = {}

        for name in MODEL_NAMES:
            print(
                f"Тестирование: {name}",
                flush=True,
            )

            test_started = time.perf_counter()

            tests[name] = evaluate(
                predict_dataframe(
                    name,
                    models[name],
                    te,
                )
            )

            model_timings[name]["test_seconds"] = (
                time.perf_counter() - test_started
            )

            if tests[name]["n"] != sizes["test"]:
                raise ValueError(
                    "Модели оценены на разных выборках."
                )

        testing_seconds = (
            time.perf_counter() - testing_started
        )

        # Этап 4. Сохранение тестовых результатов.
        export_started = time.perf_counter()

        test_predictions = add_errors(
            predict_dataframe(
                best,
                models[best],
                te,
            )
        )

        test_table = (
            test_predictions.select(
                "movie_id",
                "title",
                "year",
                "budget",
                "revenue",
                "predicted_revenue",
                "signed_error",
                "absolute_error",
                "absolute_percentage_error",
            )
            .orderBy("movie_id")
            .toPandas()
        )

        test_table.to_csv(
            dest / "test_predictions.csv",
            index=False,
        )

        test_table.nlargest(
            30,
            "absolute_error",
        ).to_csv(
            dest / "largest_errors.csv",
            index=False,
        )

        plot_results(test_table, dest)

        export_seconds = (
            time.perf_counter() - export_started
        )

        # Этап 5. Переобучение на всей исторической выборке.
        # Тестовые метрики выше относятся только к моделям,
        # обученным на train, а не к итоговой модели.

        print(
            "Переобучение выбранной модели на всей истории...",
            flush=True,
        )

        refit_started = time.perf_counter()

        final_model = fit_model(
            best,
            data,
            trees,
        )

        refit_seconds = (
            time.perf_counter() - refit_started
        )

        save_started = time.perf_counter()

        final_baseline = None
        model_parameters = {}

        if best == "baseline":
            final_baseline = float(final_model)

            write_json(
                dest / "baseline_model.json",
                {"revenue_usd": final_baseline},
            )

        else:
            final_model.write().save(
                str((dest / "model").resolve())
            )

            model_parameters = {
                p.name: v
                for p, v in final_model.stages[-1]
                .extractParamMap()
                .items()
            }

        final_bounds = get_bounds(data)

        genre_options = [
            r[0]
            for r in data.select(
                F.explode("genre_names")
            )
            .distinct()
            .orderBy("col")
            .collect()
            if r[0]
        ]

        save_seconds = (
            time.perf_counter() - save_started
        )

        total_seconds = (
            time.perf_counter() - started
        )

        processing_seconds = (
            validation_seconds
            + testing_seconds
            + refit_seconds
        )

        input_mb = profile["bytes"] / 1e6

        performance = {
            "input_rows": profile["rows"],
            "input_bytes": profile["bytes"],
            "input_mb": input_mb,

            "volume_definition": (
                "Логический размер подготовленных записей "
                "в UTF-8 JSONL-представлении без производной "
                "целевой переменной label."
            ),

            "preparation_seconds": preparation_seconds,
            "validation_seconds": validation_seconds,
            "testing_seconds": testing_seconds,
            "refit_seconds": refit_seconds,
            "export_seconds": export_seconds,
            "save_seconds": save_seconds,

            "processing_seconds": processing_seconds,
            "total_seconds": total_seconds,

            "processing_mb_per_second": (
                input_mb / processing_seconds
            ),

            "processing_rows_per_second": (
                profile["rows"] / processing_seconds
            ),

            "total_mb_per_second": (
                input_mb / total_seconds
            ),

            "model_timings": model_timings,

            "spark_master": movies.sparkSession.sparkContext.master,
            "spark_version": movies.sparkSession.version,

            "timing_definition": (
                "Время обработки включает обучение, "
                "валидацию, тестирование и переобучение. "
                "Полное время дополнительно включает подготовку, "
                "экспорт результатов и сохранение модели. "
                "Запуск Spark и загрузка зависимостей не учитываются."
            ),
        }

        meta = {
            "run_id": run,
            "selected_model": best,
            "selection_metric": "rmsle",
            "seed": SEED,

            "train_end_year": train_end,
            "validation_end_year": val_end,
            "excluded_after_year": MAX_YEAR,

            "sizes": sizes,
            "total_selected": profile["rows"],

            "validation": validation,
            "test": tests,

            "baseline_revenue": models["baseline"],
            "final_baseline_revenue": final_baseline,

            "train_budget_range": evaluation_bounds["budget"],
            "evaluation_year_range": evaluation_bounds["year"],

            "final_budget_range": final_bounds["budget"],
            "final_year_range": final_bounds["year"],
            "final_training_size": profile["rows"],

            "genres": genre_options,
            "model_parameters": model_parameters,

            "filters": {
                "min_budget": MIN_BUDGET,
                "min_revenue_exclusive": 0,
                "min_runtime": MIN_RUNTIME,
                "min_year": MIN_YEAR,
                "max_year": MAX_YEAR,
                "deduplicate_by": "movie_id",
                "remove_extreme_ratios": False,
            },

            "feature_names": [
                "budget",
                "runtime",
                "year",
                "month",
                "genres",
                "countries",
                "original_language",
            ],

            "performance": performance,

            "notes": (
                "Суммы представлены в номинальных USD TMDB. "
                "Исследование ограничено финансовой подвыборкой. "
                "Все модели сравниваются на одинаковых временных "
                "выборках. Модель выбирается по validation RMSLE. "
                "Тестовые метрики рассчитаны до переобучения "
                "на всей истории. Итоговая модель предназначена "
                "для экспериментального прогнозирования. "
                "Рейтинги, popularity и vote_count не используются. "
                "Категории кодируются хешированием, возможны коллизии. "
                "Отрицательные прогнозы в логарифмической шкале "
                "ограничиваются нулем. Высокая абсолютная точность "
                "и пригодность для финансовых решений "
                "не гарантируются."
            ),
        }

        write_json(
            dest / "performance.json",
            performance,
        )

        write_json(
            dest / "metadata.json",
            meta,
        )

        # Указатель обновляется только после успешного
        # завершения всех этапов.
        write_json(
            output / "current.json",
            {"run_id": run},
        )

        print(
            "Обучение завершено.",
            flush=True,
        )

        return meta

    finally:
        data.unpersist()


def predict_record(spark, record, output=ARTIFACTS):
    """Прогноз сборов нового фильма."""

    current = json.loads(
        (output / "current.json").read_text(
            encoding="utf-8"
        )
    )

    dest = output / "runs" / current["run_id"]

    meta = json.loads(
        (dest / "metadata.json").read_text(
            encoding="utf-8"
        )
    )

    budget = float(record["budget"])
    runtime = float(record["runtime"])
    year = int(record["year"])
    month = int(record["month"])

    if (
        not math.isfinite(budget)
        or budget < MIN_BUDGET
        or not math.isfinite(runtime)
        or runtime < MIN_RUNTIME
    ):
        raise ValueError(
            f"Бюджет должен быть не менее {MIN_BUDGET} USD, "
            f"продолжительность — не менее {MIN_RUNTIME} минут."
        )

    if (
        not MIN_YEAR <= year <= 2100
        or not 1 <= month <= 12
    ):
        raise ValueError(
            "Некорректный год или месяц выпуска."
        )

    genres = record.get("genres", [])
    countries = record.get("countries", [])

    if (
        not isinstance(genres, list)
        or not isinstance(countries, list)
        or not genres
        or not countries
        or not all(
            isinstance(s, str) and s.strip()
            for s in genres + countries
        )
    ):
        raise ValueError(
            "Нужны непустые списки жанров и стран."
        )

    selected = meta["selected_model"]

    if selected == "baseline":
        revenue = float(
            meta["final_baseline_revenue"]
        )

    else:
        frame = spark.createDataFrame(
            [
                (
                    budget,
                    runtime,
                    float(year),
                    float(month),
                    str(
                        record.get("language") or "unknown"
                    ).strip().lower(),
                    genres,
                    countries,
                )
            ],
            (
                "budget double, "
                "runtime double, "
                "year double, "
                "month double, "
                "original_language string, "
                "genre_names array<string>, "
                "country_codes array<string>"
            ),
        )

        model = PipelineModel.load(
            str((dest / "model").resolve())
        )

        value = float(
            model.transform(features(frame))
            .select("prediction")
            .first()[0]
        )

        if not math.isfinite(value):
            raise ValueError(
                "Получен некорректный прогноз."
            )

        revenue = math.expm1(
            max(0.0, value)
        )

    if not math.isfinite(revenue):
        raise ValueError(
            "Не удалось получить конечный прогноз."
        )

    budget_range = meta["final_budget_range"]
    year_range = meta["final_year_range"]

    return {
        "predicted_revenue_usd": revenue,
        "model": selected,
        "run_id": meta["run_id"],

        "outside_train_budget": not (
            budget_range["min"]
            <= budget
            <= budget_range["max"]
        ),

        "outside_train_year": not (
            year_range["min"]
            <= year
            <= year_range["max"]
        ),

        "experimental_forecast": True,

        "historical_end_year": year_range["max"],
    }


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "command",
        choices=["train", "predict"],
        nargs="?",
        default="train",
    )

    parser.add_argument("--input-json")
    parser.add_argument("--output-json")

    args = parser.parse_args()

    if args.command == "predict":

        if not args.input_json or not args.output_json:
            parser.error(
                "Для predict нужны --input-json и --output-json."
            )

        spark = (
            SparkSession.builder
            .master(
                os.getenv("SPARK_MASTER", "local[2]")
            )
            .appName("TMDB prediction")
            .getOrCreate()
        )

        spark.sparkContext.setLogLevel("WARN")

        try:
            record = json.loads(
                Path(args.input_json).read_text(
                    encoding="utf-8"
                )
            )

            result = predict_record(
                spark,
                record,
            )

            write_json(
                Path(args.output_json),
                result,
            )

        finally:
            spark.stop()

    else:
        spark, movies = read_movies()

        try:
            result = train(movies)

            print(
                json.dumps(
                    result,
                    ensure_ascii=False,
                    indent=2,
                )
            )

        finally:
            spark.stop()


if __name__ == "__main__":
    main()
