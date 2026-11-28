#!/usr/bin/env python3
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Row
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    LongType,
    StringType,
    ArrayType
)

DATA_PATH = "hdfs://localhost:9000/lab3/data/u.data"
MOVIE_PATH = "hdfs://localhost:9000/lab3/data/u.item"
OUTPUT_PATH = "hdfs://localhost:9000/lab3/output"

GENRE_NAMES = [
    "unknown", "Action", "Adventure", "Animation", "Children's",
    "Comedy", "Crime", "Documentary", "Drama", "Fantasy",
    "Film-Noir", "Horror", "Musical", "Mystery", "Romance",
    "Sci-Fi", "Thriller", "War", "Western"
]

movie_schema = StructType(
    [
        StructField("movie_id", IntegerType(), True),
        StructField("title", StringType(), True),
        StructField("release_date", StringType(), True),
        StructField("video_release_date", StringType(), True),
        StructField("imdb_url", StringType(), True),
    ] + [
        StructField(f"genre_{i}", IntegerType(), True)
        for i in range(len(GENRE_NAMES))
    ]
)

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

    ratings_schema = StructType([
        StructField("user_id", IntegerType(), True),
        StructField("movie_id", IntegerType(), True),
        StructField("rating", IntegerType(), True),
        StructField("timestamp", LongType(), True),
    ])

    ratings = (
        spark.read
        .option("sep", "\t")
        .schema(ratings_schema)
        .csv(DATA_PATH)
    )

    movies = (
        spark.read
        .option("sep", "|")
        .option("header", False)
        .option("encoding", "ISO-8859-1")
        .schema(movie_schema)
        .csv(MOVIE_PATH)
    )

    # Статистика по всем фильмам
    rat_all_rows = ratings.groupBy("rating").count().collect()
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

    movie_row = (
        movies
        .filter(F.col("movie_id") == movie_id)
        .first()
    )

    if movie_row is None:
        title = None
        release_date = None
        release_year = None
        imdb_url = None
        genres = []
    else:
        title = movie_row["title"]
        release_date = movie_row["release_date"]
        imdb_url = movie_row["imdb_url"]
        release_year = int(release_date[-4:]) if release_date else None
        genres = [
            GENRE_NAMES[i]
            for i in range(len(GENRE_NAMES))
            if movie_row[f"genre_{i}"] == 1
        ]

    result_schema = StructType([
        StructField("movie_id", IntegerType(), True),
        StructField("title", StringType(), True),
        StructField("release_date", StringType(), True),
        StructField("release_year", IntegerType(), True),
        StructField("imdb_url", StringType(), True),
        StructField("genres", ArrayType(StringType()), True),
        StructField("rat_film", ArrayType(LongType()), True),
        StructField("rat_all", ArrayType(LongType()), True),
    ])

    result_df = spark.createDataFrame(
        [(
            movie_id,
            title,
            release_date,
            release_year,
            imdb_url,
            genres,
            rat_film,
            rat_all,
        )],
        schema=result_schema,
    )

    (
        result_df
        .coalesce(1)
        .write
        .mode("overwrite")
        .json(OUTPUT_PATH)
    )

    print(f"FILM_ID: {movie_id}")
    print(f"TITLE: {title}")
    print(f"RELEASE_DATE: {release_date}")
    print(f"RELEASE_YEAR: {release_year}")
    print(f"GENRES: {genres}")
    print(f"IMDB_URL: {imdb_url}")
    print(f"rat_film: {rat_film}")
    print(f"rat_all: {rat_all}")
    print(f"TOTAL: {sum(rat_all)}")
    print(f"OUTPUT: {OUTPUT_PATH}")

    spark.stop()


if __name__ == "__main__":
    main()
