from django.urls import path
from . import views
urlpatterns = [
    path('', views.index, name = 'home'),
    path('recommend', views.recommend, name='recommend'),
    path('recommend_books', views.recommend, name='recommend_books'),
    path('dashboard', views.dashboard, name = 'dashboard')
]