# Project Description

This project is a simple ETL (Extract, Transform, Load) data pipeline built with Python. Its purpose is to automatically fetch hourly weather data from a public API, clean and structure the data, and then store it in a PostgreSQL database for further analysis.

The pipeline is designed to be idempotent, meaning it will not create duplicate data entries if the script is run multiple times with the same data.

## Pipeline Workflow

- Extract: The script fetches hourly weather data from the Open-Meteo public API.

- Transform: The raw JSON data is transformed into a clean list of dictionaries, where each dictionary represents a single hourly weather record.

- Load: The cleaned data is loaded into the hourly_weather table in a PostgreSQL database. This process skips any data whose timestamp already exists in the table.

- Schedule: The entire process is scheduled to run automatically at a defined interval.

## Technology Stack

_Programming Language_: Python 3.x

_Database_: PostgreSQL

_Python Libraries_:

        - requests: To interact with the API.

        - psycopg2-binary: As a driver to connect Python to PostgreSQL.

        - schedule: For task automation and scheduling.

## Setup & Installation

1. **Clone the Repository**:

   ```bash
   git clone [Your Git Repository URL]
   cd weather_pipeline
   ```

2. **Create and activate a virtual environment** (optional but recommended):

   ```bash
   python -m venv venv

   # On Linux/MacOS use
   `source venv/bin/activate`

   # On Windows use
   `venv\Scripts\activate`
   ```

3. **Install Dependencies**:

   ```bash
   pip install -r requirements.txt
   ```

4. **Database Configuration**:
   Ensure the database connection details (dbname, user, password) inside the `weather_pipeline.py` file are correct. You may need to create a PostgreSQL database named `weather_pipeline` and a table named `hourly_weather` with the appropriate schema.

## Running the Pipeline

You can run the pipeline manually by executing:

```bash
python weather_pipeline.py
```

The pipeline will fetch the latest weather data, transform it, and load it into the database.
