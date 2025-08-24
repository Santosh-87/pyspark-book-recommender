# PySpark Book Recommendation System
This project implements a robust Book Recommendation System leveraging PySpark for large-scale data processing and machine learning, PostgreSQL as the primary data store, and Django serving as the full-featured backend framework and administrative web interface.

## Features

Advanced Recommendation Engine: Collaborative filtering powered by PySpark's MLlib

Scalable Data Pipeline: Efficient ETL processes handling large-scale book rating datasets

Professional Backend Architecture: Built with Django to handle both frontend presentation and backend logic. Serves dynamic web pages, processes user requests, and manages all database operations through a single integrated framework.

Relational Database Management: PostgreSQL ensuring data integrity and complex query capabilities

Modern Development Workflow: Pre-configured VS Code debugging support for seamless development

## Prerequisites

Before installation, ensure you have the following installed:

Python 3.9+

Java JDK 11 (required by PySpark)

PostgreSQL (v14+ recommended)

Git

PostgreSQL JDBC driver (postgresql-42.x.x.jar)

VS Code with Python extension

## Installation & Setup

### 1. Clone the Repository
bash
git clone https://github.com/Santosh-87/pyspark-book-recommender.git
cd pyspark-book-recommender

### 2. Create and Activate Virtual Environment

bash
#### Create virtual environment
python3 -m venv venv

#### Activate on Linux/Mac
source venv/bin/activate

#### Activate on Windows (PowerShell)
venv\Scripts\activate

#### Activate on Windows (CMD)
venv\Scripts\activate.bat

### 3. Install PySpark

bash
git clone https://github.com/neotheobserver/pyspark-install.git pyspark
cd pyspark
chmod +x pyspark-installation.sh
bash pyspark-installation.sh 3.3.1 1.12.99
cd ..

### 4. Install Python Dependencies

bash
pip install pyspark django psycopg2

### 5. Set Up PostgreSQL JDBC Driver
Download the PostgreSQL JDBC driver (e.g., postgresql-42.x.x.jar)

Place the JAR file into the PySpark installation's jars/ directory within your virtual environment:

pyspark-book-recommender/
└── venv/
    └── lib/
        └── python3.x/
            └── site-packages/
                └── pyspark/
                    └── jars/  # Place the PostgreSQL JDBC JAR here
This step is essential for enabling PySpark's database connectivity.

### 6. Database Configuration
Create a new PostgreSQL database:

bash
createdb book_recommender
Update database settings in webapp/settings.py:

python
DATABASES = {
    'default': {
        'ENGINE': 'django.db.backends.postgresql',
        'NAME': 'book_recommender',
        'USER': 'postgres',
        'PASSWORD': 'yourpassword',
        'HOST': 'localhost',
        'PORT': '5432',
    }
}
### 7. Running the Application
a. Execute ETL Pipeline (VS Code Debugging)
Using the pre-configured launch.json:

Open the project in VS Code

Navigate to the Run and Debug panel (Ctrl+Shift+D)

Select the desired ETL configuration from the dropdown menu

Click the Run button to execute the ETL scripts sequentially

Available Debug Configurations:

ETL: Extraction

ETL: Transform

ETL: Load


b. Initialize Django Backend
bash
cd webapp

- Apply database migrations
python manage.py migrate


- Start development server
python manage.py runserver

- Access the Application
Open your browser and navigate to:
http://127.0.0.1:8000/

Architecture Overview
PySpark Layer: Handles data processing, transformation, and machine learning recommendations

PostgreSQL Database: Central data repository for users, book metadata, and rating data

Django Backend: The core web application that processes business logic in views, manages data through models, and renders user interfaces with templates. Handles the complete flow from user interaction to database storage and recommendation delivery.

Frontend Interface: User-facing components for book discovery and recommendation interaction

