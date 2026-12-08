"""Общее подключение Spark к существующей коллекции movies_clean."""
import os
from pathlib import Path
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.types import (StructType, StructField, LongType, StringType,
                              BooleanType, ArrayType)

CONNECTOR = 'org.mongodb.spark:mongo-spark-connector_2.12:10.7.0'


def movie_schema():
    def struct(fields):
        return StructType([StructField(name, kind, True) for name, kind in fields])
    person = struct([('id', LongType()), ('gender', LongType()),
                     ('job', StringType()), ('order', LongType())])
    country = struct([('iso_3166_1', StringType()), ('name', StringType())])
    return struct([('_id', LongType()), ('id', LongType()),
                   ('release_year', LongType()), ('release_date', StringType()),
                   ('title', StringType()), ('original_language', StringType()),
                   ('budget', LongType()), ('revenue', LongType()), ('runtime', LongType()),
                   ('is_coproduction', BooleanType()),
                   ('production_countries', ArrayType(country)),
                   ('genres', ArrayType(struct([('id', LongType()), ('name', StringType())]))),
                   ('cast', ArrayType(person)), ('crew', ArrayType(person)),
                   ('credits', struct([('cast', ArrayType(person)),
                                       ('crew', ArrayType(person))]))])


def read_movies(uri=None, database=None, collection=None):
    load_dotenv(Path(__file__).resolve().parents[2] / '.env')
    uri = uri or os.getenv('MONGO_URI') or os.getenv('MONGODB_URI', 'mongodb://localhost:27017')
    database = database or os.getenv('MONGO_DB', 'tmdb_coursework')
    collection = collection or os.getenv('MONGO_COLLECTION', 'movies_clean')
    spark = (SparkSession.builder.appName('TMDB analysis')
             .master(os.getenv('SPARK_MASTER', 'local[2]'))
             .config('spark.sql.shuffle.partitions', os.getenv('SPARK_SHUFFLE_PARTITIONS', '4'))
             .config('spark.jars.packages', CONNECTOR)
             .config('spark.mongodb.read.connection.uri', uri)
             .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    try:
        movies = (spark.read.format('mongodb').schema(movie_schema())
                  .option('database', database).option('collection', collection).load())
        return spark, movies
    except Exception:
        spark.stop()
        raise
