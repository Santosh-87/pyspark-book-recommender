import os
import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.ml.feature import StringIndexer
from pyspark.ml.recommendation import ALS
import numpy as np

# Utility imports
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utility.utility import setup_logging, format_time

def create_spark_session(logger, spark_config):
    logger.info("Starting Spark session")
    return (
        SparkSession.builder
        .master("local[*]")
        .appName("BookRecommenderTransform")
        .config("spark.driver.memory", spark_config["driver_memory"])
        .config("spark.executor.memory", spark_config["executor_memory"])
        .config("spark.executor.cores", spark_config["executor_cores"])
        .config("spark.executor.instances", spark_config["executor_instances"])
        .getOrCreate()
    )

def load_and_clean(logger, spark, input_dir, output_dir):
    logger.info("Stage 1: Load & Clean")

    books_schema = T.StructType([
        T.StructField("ISBN", T.StringType(), False),
        T.StructField("Book-Title", T.StringType(), True),
        T.StructField("Book-Author", T.StringType(), True),
        T.StructField("Year-Of-Publication", T.StringType(), True),
        T.StructField("Publisher", T.StringType(), True),
        T.StructField("Image-URL-S", T.StringType(), True),
        T.StructField("Image-URL-M", T.StringType(), True),
        T.StructField("Image-URL-L", T.StringType(), True)
    ])

    users_schema = T.StructType([
        T.StructField("User-ID", T.IntegerType(), False),
        T.StructField("Location", T.StringType(), True),
        T.StructField("Age", T.IntegerType(), True)
    ])

    ratings_schema = T.StructType([
        T.StructField("User-ID", T.IntegerType(), False),
        T.StructField("ISBN", T.StringType(), False),
        T.StructField("Book-Rating", T.IntegerType(), True)
    ])

    books = spark.read.schema(books_schema).csv(
        os.path.join(input_dir, "Books.csv"), header=True, escape='"'
    )
    users = spark.read.schema(users_schema).csv(
        os.path.join(input_dir, "Users.csv"), header=True
    )
    ratings = spark.read.schema(ratings_schema).csv(
        os.path.join(input_dir, "Ratings.csv"), header=True
    )

    books = books.dropDuplicates(["ISBN"]).filter(F.col("ISBN").isNotNull())
    users = users.dropDuplicates(["User-ID"]).filter(F.col("User-ID").isNotNull())
    ratings = ratings.dropDuplicates(["User-ID", "ISBN"]).filter(
        (F.col("User-ID").isNotNull()) & (F.col("ISBN").isNotNull())
    )

    # Clean Year-of-Publication
    books = books.withColumn(
        "Year-Of-Publication",
        F.when(
            F.col("Year-Of-Publication").rlike("^[0-9]{4}$"),
            F.col("Year-Of-Publication").cast("int")
        ).otherwise(0)
    )

    # Drop mostly-null AGE column
    users = users.drop("Age")

    # Save cleaned parquet
    books.write.mode("overwrite").parquet(os.path.join(output_dir, "stage1", "books"))
    users.write.mode("overwrite").parquet(os.path.join(output_dir, "stage1", "users"))
    ratings.write.mode("overwrite").parquet(os.path.join(output_dir, "stage1", "ratings"))

    logger.info("Stage 1 complete")
    return books, ratings

def create_popularity_recommendations(logger, output_dir, books, ratings):
    logger.info("Stage 2: Popular books")

    ratings_with_name = ratings.join(books, "ISBN")
    book_stats = ratings_with_name.groupBy("Book-Title") \
        .agg(F.count("Book-Rating").alias("num_ratings"),
             F.avg("Book-Rating").alias("avg_rating"))

    popular_df = book_stats.filter(F.col("num_ratings") >= 250) \
        .orderBy(F.col("avg_rating").desc()) \
        .limit(50)

    popular_df = popular_df.join(
        books.dropDuplicates(["Book-Title"]), "Book-Title"
    ).select(
        F.col("Book-Title").alias("book_title"),
        F.col("Book-Author").alias("book_author"),
        F.col("Image-URL-M").alias("image_url_m"),
        "num_ratings",
        "avg_rating"
    )

    popular_df.write.mode("overwrite").parquet(
        os.path.join(output_dir, "stage2", "popular_books")
    )
    logger.info("Stage 2 complete: Popular books saved")

def create_als_model(logger, output_dir, ratings, books):
    logger.info("Stage 3: ALS model and mappings")

    # Index user and book IDs
    user_indexer = StringIndexer(inputCol="User-ID", outputCol="user_idx").fit(ratings)
    book_indexer = StringIndexer(inputCol="ISBN", outputCol="book_idx").fit(ratings)

    indexed_ratings = user_indexer.transform(ratings)
    indexed_ratings = book_indexer.transform(indexed_ratings)

    # ALS model
    als = ALS(
        userCol="user_idx",
        itemCol="book_idx",
        ratingCol="Book-Rating",
        coldStartStrategy="drop",
        nonnegative=True,
        rank=20,
        maxIter=10,
        regParam=0.1
    )
    model = als.fit(indexed_ratings)

    # Save model
    model.write().overwrite().save(os.path.join(output_dir, "stage3", "als_model"))

    # Save book mappings only
    book_mappings = indexed_ratings.join(
        books.select("ISBN", "Book-Title", "Book-Author", "Image-URL-M"),
        "ISBN"
    ).select(
        "book_idx",
        "ISBN",
        F.col("Book-Title").alias("book_title"),
        F.col("Book-Author").alias("book_author"),
        F.col("Image-URL-M").alias("image_url_m")
    ).distinct()

    book_mappings.write.mode("overwrite").parquet(
        os.path.join(output_dir, "stage3", "book_mappings")
    )

    logger.info("Stage 3 complete: ALS model and book mappings saved")
    return model, book_mappings

# -------------------- Runtime similarity -------------------- #
def get_similar_books_by_title(title, model, book_mappings, top_n=5):
    book_row = book_mappings.filter(F.col("book_title") == title).collect()
    if not book_row:
        return []
    book_idx = book_row[0]["book_idx"]

    item_factors = model.itemFactors.collect()
    target_vector = None
    for row in item_factors:
        if row["id"] == book_idx:
            target_vector = np.array(row["features"])
            break
    if target_vector is None:
        return []

    sims = []
    for row in item_factors:
        if row["id"] == book_idx:
            continue
        vec = np.array(row["features"])
        sim = float(np.dot(target_vector, vec) / (np.linalg.norm(target_vector) * np.linalg.norm(vec)))
        sims.append((row["id"], sim))

    top_ids = [x[0] for x in sorted(sims, key=lambda x: -x[1])[:top_n]]
    result = book_mappings.filter(F.col("book_idx").isin(top_ids)).select(
        "book_title", "book_author", "image_url_m"
    ).collect()
    return result

if __name__ == "__main__":
    logger = setup_logging("transform.log")

    if len(sys.argv) != 8:
        logger.error(
            "Usage: python transform/execute.py <input_dir> <output_dir> <master_ip> "
            "<driver_memory> <executor_memory> <executor_cores> <executor_instances>"
        )
        sys.exit(1)

    input_dir = sys.argv[1]
    output_dir = sys.argv[2]
    spark_config = {
        "master_ip": sys.argv[3],
        "driver_memory": sys.argv[4],
        "executor_memory": sys.argv[5],
        "executor_cores": sys.argv[6],
        "executor_instances": sys.argv[7]
    }

    start = time.time()
    spark = create_spark_session(logger, spark_config)
    books, ratings = load_and_clean(logger, spark, input_dir, output_dir)
    create_popularity_recommendations(logger, output_dir, books, ratings)
    model, book_mappings = create_als_model(logger, output_dir, ratings, books)
    end = time.time()

    logger.info(f"Total time taken {format_time(end-start)}")

    # Example runtime query
    example_title = "Harry Potter and the Sorcerer's Stone"
    similar_books = get_similar_books_by_title(example_title, model, book_mappings)
    logger.info(f"Top 5 books similar to '{example_title}': {similar_books}")

