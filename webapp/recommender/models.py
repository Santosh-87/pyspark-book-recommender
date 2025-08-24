from django.db import models

# Create your models here.

class PopularBook(models.Model):
    book_title = models.TextField(primary_key=True)
    book_author = models.TextField()
    image_url_m = models.TextField()
    num_ratings = models.IntegerField()
    avg_rating = models.FloatField()

    class Meta:
        db_table = "popular_books"
        managed = False
