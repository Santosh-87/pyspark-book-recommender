import os
import numpy as np
from django.shortcuts import render
from django.views.decorators.csrf import csrf_exempt
from django.db import models, connection
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.recommendation import ALSModel
from .models import PopularBook
from django.core.cache import cache
from django.conf import settings

TRANSFORM_DIR = "/home/santosh-lama/book-data/transform"

# Initialize Spark session and models only once
_spark_session = None
_als_model = None
_book_mappings = None
_item_factors = None

def get_spark_resources():
    """Initialize Spark resources only once and reuse them"""
    global _spark_session, _als_model, _book_mappings, _item_factors
    
    if _spark_session is None:
        _spark_session = SparkSession.builder.master("local[*]").appName("RecommendRuntime").getOrCreate()
        _als_model = ALSModel.load(os.path.join(TRANSFORM_DIR, "stage3/als_model"))
        _book_mappings = _spark_session.read.parquet(os.path.join(TRANSFORM_DIR, "stage3/book_mappings"))
        _item_factors = _als_model.itemFactors.collect()
    
    return _spark_session, _als_model, _book_mappings, _item_factors

def index(request):
    popular = PopularBook.objects.order_by('-avg_rating')[:50]
    return render(request, 'index.html', {'popular': popular})

@csrf_exempt
def recommend(request):
    data = []
    user_input = ''
    if request.method == 'POST':
        user_input = request.POST.get('user_input')
        spark, als_model, book_mappings, item_factors = get_spark_resources()
        
        row = book_mappings.filter(F.upper(F.col("book_title")) == user_input.upper()).collect()
        if row:
            book_idx = row[0]["book_idx"]
            target_vec = None
            for r in item_factors:
                if r["id"] == book_idx:
                    target_vec = np.array(r["features"])
                    break
            if target_vec is not None:
                sims = []
                for r in item_factors:
                    if r["id"] == book_idx:
                        continue
                    vec = np.array(r["features"])
                    sim = float(np.dot(target_vec, vec) / (np.linalg.norm(target_vec) * np.linalg.norm(vec)))
                    sims.append((r["id"], sim))
                top_ids = [x[0] for x in sorted(sims, key=lambda x: -x[1])[:5]]
                results = (
                    book_mappings.filter(F.col("book_idx").isin(top_ids))
                    .select("book_title", "book_author", "image_url_m")
                    .collect()
                )
                data = [(row["book_title"], row["book_author"], row["image_url_m"]) for row in results]

    return render(request, "recommend.html", {"data": data, "user_input": user_input})

def dashboard(request):
    cache_timeout = 300  # 5 minutes
    dashboard_data = cache.get("dashboard_data")

    if not dashboard_data:
        print("Cache miss - fetching fresh data")

        # Top Authors (same as before)
        top_authors = (
            PopularBook.objects
            .values("book_author")
            .annotate(cnt=models.Count("book_author"))
            .order_by("-cnt")[:5]
        )
        top_author_labels = [x["book_author"] for x in top_authors]
        top_author_counts = [int(x["cnt"]) for x in top_authors]

        # Books published per decade
        with connection.cursor() as cursor:
            cursor.execute("""
                SELECT (year_of_publication/10)*10 AS decade,
                       COUNT(*) AS num_books
                FROM books
                WHERE year_of_publication BETWEEN 1960 AND 2025
                GROUP BY decade
                ORDER BY decade;
            """)
            pubdec_rows = cursor.fetchall()
        decade_pub_labels = [f"{int(row[0])}s" for row in pubdec_rows]
        decade_pub_counts = [int(row[1]) for row in pubdec_rows]

        # User geography
        with connection.cursor() as cursor:
            cursor.execute("""
                SELECT TRIM(split_part(location, ',', -1)) AS country, COUNT(*)
                FROM users
                WHERE location IS NOT NULL AND location != ''
                GROUP BY country
                ORDER BY COUNT(*) DESC
                LIMIT 5;
            """)
            g_rows = cursor.fetchall()
        geo_labels = [row[0] for row in g_rows]
        geo_counts = [int(row[1]) for row in g_rows]

        # Ratings trend per decade
        with connection.cursor() as cursor:
            cursor.execute("""
                SELECT (b.year_of_publication/10)*10 AS decade, 
                    AVG(r.book_rating) AS avg_rating
                FROM ratings r
                JOIN books b ON r.isbn = b.isbn
                WHERE b.year_of_publication BETWEEN 1900 AND 2025
                GROUP BY decade
                ORDER BY decade;
            """)
            rows = cursor.fetchall()
            
        decades = [r[0] for r in rows]
        avg_ratings = [round(r[1], 2) for r in rows]  # keep 2 decimals

        dashboard_data = {
            "top_author_labels": top_author_labels,
            "top_author_counts": top_author_counts,
            "decade_pub_labels": decade_pub_labels,
            "decade_pub_counts": decade_pub_counts,
            "geo_labels": geo_labels,
            "geo_counts": geo_counts,
            "decades": decades,
            "avg_ratings": avg_ratings,
        }
        cache.set("dashboard_data", dashboard_data, cache_timeout)
        print("Data cached successfully")
    else:
        print("Cache hit - using cached data")

    return render(request, "dashboard.html", dashboard_data)
