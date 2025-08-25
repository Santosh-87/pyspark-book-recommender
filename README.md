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

- Python 3.9+

- Java JDK 11 (required by PySpark)

- PostgreSQL (v14+ recommended)

- Git

- PostgreSQL JDBC driver (postgresql-42.x.x.jar)

- VS Code with Python extension

## Installation & Setup

### 1. Clone the Repository
bash
- git clone https://github.com/Santosh-87/pyspark-book-recommender.git
- cd pyspark-book-recommender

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

- bash
- git clone https://github.com/neotheobserver/pyspark-install.git pyspark
- cd pyspark
- chmod +x pyspark-installation.sh
- bash pyspark-installation.sh 3.3.1 1.12.99
- cd ..

### 4. Install Python Dependencies

- bash
- pip install pyspark django psycopg2

### 5. Set Up PostgreSQL JDBC Driver
Download the PostgreSQL JDBC driver (e.g., postgresql-42.x.x.jar)

- Place the JAR file into the PySpark installation's jars/ directory within your virtual environment:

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

### 7. Copy Kaggle URL of Book Recommendation Dataset by Mobius 
The ETL pipeline is configured to automatically download the required Book-Crossing dataset using this direct URL:

Link: 
https://storage.googleapis.com/kaggle-data-sets/1004280/7595263/bundle/archive.zip?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential=gcp-kaggle-com%40kaggle-161607.iam.gserviceaccount.com%2F20250812%2Fauto%2Fstorage%2Fgoog4_request&X-Goog-Date=20250812T101636Z&X-Goog-Expires=259200&X-Goog-SignedHeaders=host&X-Goog-Signature=a585aa955cdfe113d724fa0236710a61ce7c0ba421974fc7f427e5fa574ee952ee9ce1b4c117c9c1d0fafbefbf0761d25c354616d4de15aa6d23a9b1ab8604bb56633a6920d102cfb78893845a7cf924142ac9d63c683486a2314e6770264a2913ad0921d02317ee14109b12a9f44cf87b65665edfbaa7a21bd66f951c8fad75c052d82f4d8ae2c6842d4dbee24bfdc59ef0666da315df859813fe85dce243bda0cbc096babae1fdc29a23a4c4b6a7a827bf42315db16c5d901f0fe23615aa93f1e4ae089bb318c9b0c187bfd466d2f9f2156485a1c8913e14999aced0f8fe532e070ffa262b8881c9b134207dfee1a45ea801960ace8e17105f578bf832e84c

- Note: Kaggle frequently updates their download URLs and authentication tokens. If the download fails, please verify the current download link is still valid or obtain a fresh URL from the Kaggle dataset page.

- This URL is pre-configured in the extraction script and will be used by the ETL pipeline to download and process the dataset. No manual download is required - simply run the extraction script as described in the ETL section.

### 8. Running the Application
a. Execute ETL Pipeline (VS Code Debugging)
Using the pre-configured launch.json:

- Open the project in VS Code

- Navigate to the Run and Debug panel (Ctrl+Shift+D)

- Select the desired ETL configuration from the dropdown menu

- Click the Run button to execute the ETL scripts sequentially

- Available Debug Configurations:

- ETL: Extraction

- ETL: Transform

- ETL: Load


b. Initialize Django Backend
- bash
cd webapp

- Apply database migrations
python manage.py migrate


- Start development server
python manage.py runserver

- Access the Application
Open your browser and navigate to:
http://127.0.0.1:8000/


## Architecture Overview

- PySpark Layer: Handles data processing, transformation, and machine learning recommendations

- PostgreSQL Database: Central data repository for users, book metadata, and rating data

- Django Backend: The core web application that processes business logic in views, manages data through models, and renders user interfaces with templates. Handles the complete flow from user interaction to database storage and recommendation delivery.

- Frontend Interface: User-facing components for book discovery and recommendation interaction

