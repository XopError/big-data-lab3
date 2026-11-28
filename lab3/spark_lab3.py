#!/usr/bin/env python3
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    LongType,
)

DATA_PATH = "hdfs://localhost:9000/lab3/data/u.data"
OUTPUT_PATH = "hdfs://localhost:9000/lab3/output"


def counts_to_list(rows):
    """
    Превращает результат groupBy("rating").count() в список из 5 чисел
    строго в порядке оценок 1, 2, 3, 4, 5.
    Если какой-то оценки нет, подставляем 0.
    """
    count_dict = {row["rating"]: row["count"] for row in rows}
    return [count_dict.get(r, 0) for r in range(1, 6)]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("movie_id", type=int, help="ID фильма для rat_film")
    args = parser.parse_args()

    movie_id = args.movie_id

    spark = (
        SparkSession.builder
        .appName("MovieRatingsLab3")
        .getOrCreate()
    )

    schema = StructType([
        StructField("user_id", IntegerType(), True),
        StructField("movie_id", IntegerType(), True),
        StructField("rating", IntegerType(), True),
        StructField("timestamp", LongType(), True),
    ])

    ratings = (
        spark.read
        .option("sep", "\t")
        .schema(schema)
        .csv(DATA_PATH)
    )

    # Статистика по всем фильмам
    rat_all_rows = (
        ratings
        .groupBy("rating")
        .count()
        .collect()
    )
    rat_all = counts_to_list(rat_all_rows)

    # Статистика по конкретному фильму
    rat_film_rows = (
        ratings
        .filter(F.col("movie_id") == movie_id)
        .groupBy("rating")
        .count()
        .collect()
    )
    rat_film = counts_to_list(rat_film_rows)

    result_df = spark.createDataFrame(
        [(rat_film, rat_all)],
        ["rat_film", "rat_all"],
    )

    (
        result_df
        .coalesce(1)
        .write
        .mode("overwrite")
        .json(OUTPUT_PATH)
    )

    print(f"FILM_ID: {movie_id}")
    print(f"rat_film: {rat_film}")
    print(f"rat_all: {rat_all}")
    print(f"TOTAL: {sum(rat_all)}")
    print(f"OUTPUT: {OUTPUT_PATH}")

    spark.stop()


if __name__ == "__main__":
    main()
