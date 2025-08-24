import os
import sys
import time
import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Utility imports
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utility.utility import setup_logging, format_time


def create_spark_session(logger, spark_config):
    logger.info("Starting Spark session (load)")
    return (
        SparkSession.builder
        .master("local[*]")
        .appName("BookRecommenderLoad")
        .config("spark.driver.memory", spark_config["driver_memory"])
        .config("spark.executor.memory", spark_config["executor_memory"])
        .config("spark.executor.cores", spark_config["executor_cores"])
        .config("spark.executor.instances", spark_config["executor_instances"])
        .getOrCreate()
    )


def create_postgres_tables(logger, pg_un, pg_pw):
    """
    Ensures required Postgres tables exist (without user_mappings).
    """
    conn = None
    try:
        conn = psycopg2.connect(
            dbname="postgres",
            user=pg_un,
            password=pg_pw,
            host="localhost",
            port="5432"
        )
        cursor = conn.cursor()
        logger.debug("Connected to PostgreSQL for table creation")

        create_table_queries = [
            """
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                location TEXT
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS books (
                isbn VARCHAR(20) PRIMARY KEY,
                book_title TEXT,
                book_author TEXT,
                year_of_publication INTEGER,
                publisher TEXT,
                image_url_s TEXT,
                image_url_m TEXT,
                image_url_l TEXT
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS ratings (
                user_id INTEGER,
                isbn VARCHAR(20),
                book_rating INTEGER,
                PRIMARY KEY (user_id, isbn),
                FOREIGN KEY (user_id) REFERENCES users(user_id),
                FOREIGN KEY (isbn) REFERENCES books(isbn)
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS book_mappings (
                book_idx INTEGER PRIMARY KEY,
                isbn VARCHAR(20),
                book_title TEXT,
                book_author TEXT,
                image_url_m TEXT,
                FOREIGN KEY (isbn) REFERENCES books(isbn)
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS popular_books (
                book_title TEXT PRIMARY KEY,
                book_author TEXT,
                image_url_m TEXT,
                num_ratings INTEGER,
                avg_rating FLOAT
            );
            """
        ]
        for q in create_table_queries:
            cursor.execute(q)
        conn.commit()
        logger.info("Postgres tables created or verified")

    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()


def truncate_all(logger, pg_un, pg_pw):
    """
    Truncate all recommender tables safely using CASCADE.
    """
    conn = psycopg2.connect(
        dbname="postgres",
        user=pg_un,
        password=pg_pw,
        host="localhost",
        port="5432"
    )
    cursor = conn.cursor()
    table_list = [
        "ratings",
        "book_mappings",
        "popular_books",
        "users",
        "books"
    ]
    sql = "TRUNCATE TABLE " + ", ".join(table_list) + " RESTART IDENTITY CASCADE;"
    logger.info("Truncating tables: " + ", ".join(table_list))
    cursor.execute(sql)
    conn.commit()
    cursor.close()
    conn.close()


def load_to_postgres(logger, spark, input_dir, pg_un, pg_pw):
    """
    Load parquet outputs into postgres db with FK-safe ordering.
    """
    jdbc_url = "jdbc:postgresql://localhost:5432/postgres"
    props = {"user": pg_un, "password": pg_pw, "driver": "org.postgresql.Driver"}

    # ---- USERS (drop age column entirely) ---- #
    users = (
        spark.read.parquet(os.path.join(input_dir, "stage1/users"))
        .select(F.col("User-ID").cast("int").alias("user_id"),
                F.col("Location").alias("location"))
        .dropna(subset=["user_id"])
        .dropDuplicates(["user_id"])
    )
    users.cache()
    users.write.jdbc(url=jdbc_url, table="users", mode="append", properties=props)
    logger.info(f"Stage1: Wrote {users.count()} users")

    # ---- BOOKS (clean year_of_publication to int) ---- #
    books = (
        spark.read.parquet(os.path.join(input_dir, "stage1/books"))
        .select(
            F.col("ISBN").alias("isbn"),
            F.col("Book-Title").alias("book_title"),
            F.col("Book-Author").alias("book_author"),
            F.when(F.col("Year-Of-Publication").rlike('^[0-9]{4}$'),
                   F.col("Year-Of-Publication").cast("int")).otherwise(None)
            .alias("year_of_publication"),
            F.col("Publisher").alias("publisher"),
            F.col("Image-URL-S").alias("image_url_s"),
            F.col("Image-URL-M").alias("image_url_m"),
            F.col("Image-URL-L").alias("image_url_l")
        )
        .dropna(subset=["isbn"])
        .dropDuplicates(["isbn"])
    )
    books.cache()
    books.write.jdbc(url=jdbc_url, table="books", mode="append", properties=props)
    logger.info(f"Stage1: Wrote {books.count()} books")

    # ---- RATINGS ---- #
    ratings_path = os.path.join(input_dir, "stage1/ratings")
    if os.path.exists(ratings_path):
        raw = (
            spark.read.parquet(ratings_path)
            .select(F.col("User-ID").cast("int").alias("user_id"),
                    F.col("ISBN").alias("isbn"),
                    F.col("Book-Rating").cast("int").alias("book_rating"))
            .dropna(subset=["user_id", "isbn"])
        )
        before = raw.count()
        ratings = (
            raw.join(users.select("user_id"), "user_id")
               .join(books.select("isbn"), "isbn")
               .dropDuplicates(["user_id", "isbn"])
        )
        ratings.write.jdbc(url=jdbc_url, table="ratings", mode="append", properties=props)
        after = ratings.count()
        logger.info(f"Stage1: Wrote {after} ratings (removed {before-after})")

    # ---- BOOK MAPPINGS ---- #
    bm_path = os.path.join(input_dir, "stage3/book_mappings")
    if os.path.exists(bm_path):
        bm = (
            spark.read.parquet(bm_path)
            .select(F.col("book_idx").cast("int").alias("book_idx"),
                    F.col("ISBN").alias("isbn"),
                    "book_title",
                    "book_author",
                    "image_url_m")
            .join(books.select("isbn"), "isbn")
            .dropDuplicates(["book_idx"])
        )
        bm.write.jdbc(url=jdbc_url, table="book_mappings", mode="append", properties=props)
        logger.info(f"Stage2: Wrote {bm.count()} book_mappings")

    # ---- POPULAR BOOKS ---- #
    pp_path = os.path.join(input_dir, "stage2/popular_books")
    if os.path.exists(pp_path):
        pop = spark.read.parquet(pp_path)
        rename_map = {"Book-Title": "book_title", "Book-Author": "book_author", "Image-URL-M": "image_url_m"}
        for k, v in rename_map.items():
            if k in pop.columns:
                pop = pop.withColumnRenamed(k, v)
        pop.write.jdbc(url=jdbc_url, table="popular_books", mode="append", properties=props)
        logger.info(f"Stage3: Wrote {pop.count()} popular_books")


if __name__ == "__main__":
    logger = setup_logging("load.log")

    if len(sys.argv) != 9:
        logger.error("Usage: python load/execute.py <input_dir> <pg_user> <pg_password> "
                     "<master_ip> <driver_memory> <executor_memory> <executor_cores> <executor_instances>")
        sys.exit(1)

    input_dir = sys.argv[1]
    pg_un = sys.argv[2]
    pg_pw = sys.argv[3]
    spark_config = {
        "master_ip": sys.argv[4],
        "driver_memory": sys.argv[5],
        "executor_memory": sys.argv[6],
        "executor_cores": sys.argv[7],
        "executor_instances": sys.argv[8]
    }

    if not os.path.exists(input_dir):
        print(f"Input path does not exist: {input_dir}")
        sys.exit(1)

    start = time.time()
    spark = create_spark_session(logger, spark_config)
    create_postgres_tables(logger, pg_un, pg_pw)
    truncate_all(logger, pg_un, pg_pw)
    load_to_postgres(logger, spark, input_dir, pg_un, pg_pw)
    spark.stop()
    end = time.time()
    logger.info("Loading stage successfully completed")
    logger.info(f"Total time taken: {format_time(end - start)}")
