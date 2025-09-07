# Standard Library Imports
import json
import logging
import time
import os
from typing import Any, Dict, List, Optional
from dotenv import load_dotenv

# Third-Party Library Imports
import psycopg2
import requests
import schedule

# Load environment variables from .env file
load_dotenv()

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

# endpoint API and parameters for Jakarta weather data
API_URL = "https://api.open-meteo.com/v1/forecast"
JAKARTA_PARAMS = {
    "latitude": -6.2146,
    "longitude": 106.8451,
    "current_weather": True,
    "hourly": "temperature_2m,relative_humidity_2m,weather_code"
}


def fetch_weather_data(api_url: str, params: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """
    Get data from the API and handle potential errors.

    Args:
        api_url (str): URL endpoint API.
        params (Dict[str, Any]): Parameters to be sent with the API request.

    Returns:
        Optional[Dict[str, Any]]: A dictionary containing the JSON response from the API,
                                  or None if an error occurs.
    """
    logging.info("Sending request to API...")
    try:
        # Add a timeout to the request to prevent hanging
        response = requests.get(api_url, params=params, timeout=10)
        # Error handling for status codes 4xx and 5xx
        response.raise_for_status()
        return response.json()
    except requests.exceptions.HTTPError as http_err:
        logging.error(f"HTTP error occurred: {http_err}")
    except requests.exceptions.ConnectionError as conn_err:
        logging.error(f"Connection error occurred: {conn_err}")
    except requests.exceptions.Timeout as timeout_err:
        logging.error(f"Timeout error occurred: {timeout_err}")
    except requests.exceptions.RequestException as req_err:
        logging.error(f"An unexpected error occurred: {req_err}")
    return None


def transform_data(raw_data: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    Transform raw weather data from the API into a clean list of dictionaries.

    Args: 
        raw_data (Dict[str, Any]): Raw data get from the API.

    Returns:
        List[Dict[str, Any]]: A list of dictionaries containing cleaned hourly weather data.
                              Each dictionary contains 'timestamp', 'temperature', and 'humidity'.
                              Return an empty list if the input data is invalid.
    """
    clean_records = []

    # Check if 'hourly' and 'time' keys exist in the raw data and are valid before processing
    if 'hourly' not in raw_data or 'time' not in raw_data['hourly']:
        logging.error(
            "Error: Invalid raw data format or 'hourly' key is missing.")
        return clean_records

    try:
        # Extract the parallel lists from the 'hourly' data
        timestamp = raw_data['hourly']['time']
        temperature_celsius = raw_data['hourly']['temperature_2m']
        humidity_percent = raw_data['hourly']['relative_humidity_2m']
        weather_code = raw_data['hourly']['weather_code']

        # Use zip to iterate through the lists in parallel
        for time, temp, hum, wc in zip(timestamp, temperature_celsius, humidity_percent, weather_code):
            clean_records.append({
                'timestamp': time,
                'temperature_celsius': temp,
                'humidity_percent': hum,
                'weather_code': wc
            })

    except KeyError as e:
        # Handle the case where expected keys are missing in the 'hourly' data
        logging.error(f"Error: Key {e} not found in the 'hourly' data.")

    return clean_records


def load_data_to_db(clean_data: List[Dict[str, Any]]) -> bool:
    """
    Load cleaned weather data into a PostgreSQL database.

    Args:
        clean_data (List[Dict[str, Any]]): A list of dictionaries containing cleaned weather data.

    Returns:
        bool: True if data is loaded successfully, False otherwise.
    """
    conn = None
    try:
        # Connect to the PostgreSQL database
        conn = psycopg2.connect(
            dbname=os.getenv("DB_NAME"),
            user=os.getenv("DB_USER"),
            password=os.getenv("DB_PASSWORD"),
            host=os.getenv("DB_HOST"),
            port=os.getenv("DB_PORT")
        )
        cursor = conn.cursor()
        logging.info("Connected to the database successfully.")

        # Create table if it does not exist
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS hourly_weather (
                id SERIAL PRIMARY KEY,
                timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
                temperature_celsius FLOAT NOT NULL,
                humidity_percent INT,
                weather_code INT
            );
        """)
        conn.commit()
        logging.info("Table 'hourly_table' is ready.")

        # Query to check if data already exists in the table
        sql_check_query = """SELECT id FROM hourly_weather WHERE timestamp = %s;"""

        # Query to insert data into the table
        sql_insert_query = """INSERT INTO hourly_weather (timestamp, temperature_celsius, humidity_percent, weather_code) 
                VALUES (%s, %s, %s, %s);"""

        # Insert cleaned data into the database
        for record in clean_data:
            timestamp_to_check = record['timestamp']
            # Check if the record already exists in the database
            cursor.execute(sql_check_query, (timestamp_to_check,))
            # Fetch the result
            existing_record = cursor.fetchone()

            if existing_record is None:
                record_values = (
                    record['timestamp'],
                    record['temperature_celsius'],
                    record['humidity_percent'],
                    record['weather_code']
                )
                # Exceute query and commit the transaction
                cursor.execute(sql_insert_query, record_values)
            else:
                continue  # Skip inserting if the record already exists
        conn.commit()
        return True

    except psycopg2.OperationalError as e:
        logging.error(f"Error connecting to database: {e}")
        conn.rollback()
        return False
    except psycopg2.ProgrammingError as e:
        logging.error(f"Error executing query: {e}")
        conn.rollback()
        return False
    except psycopg2.InterfaceError as e:
        logging.error(f"Interface error: {e}")
        conn.rollback()
        return False
    except Exception as e:
        logging.error(f"An unexpected error occurred: {e}")
        conn.rollback()
        return False

    finally:
        if conn is not None:
            conn.close()


def run_pipeline_job():
    """Main function to execute the weather data pipeline."""
    logging.info("--- JOB STARTED: Running weather data pipeline ---")
    logging.info("--- Starting weather data pipeline ---")

    try:
        # Fetch weather data from the API
        raw_data = fetch_weather_data(API_URL, JAKARTA_PARAMS)

        if raw_data:
            logging.info("Request successful!")
            logging.info("--- Raw Weather Data ---")
            logging.info(json.dumps(raw_data, indent=4))

            # Transform the raw data into a clean format
            logging.info(
                "---Weather data transformation to a clean format in progress---")
            transformed_data = transform_data(raw_data)
            if transformed_data:
                logging.info("Data transformation successful!")
                logging.info("--- Cleaned Weather Data ---")
                # Display only the first 5 records for brevity
                for record in transformed_data[:5]:
                    logging.info(record)

            # Load the cleaned data into the database
            logging.info("--- Loading data into the database ---")
            if load_data_to_db(transformed_data):
                logging.info("Data loaded into the database successfully!")
            else:
                logging.error(
                    "Failed to load data into the database. Please check log for errors.")

        else:
            logging.error("Failed to fetch weather data from the API.")

    except Exception as e:
        logging.critical(
            f"An unhandled error occurred in the main pipeline: {e}")

    logging.info("--- Weather data pipeline completed ---")
    logging.info("--- JOB FINISHED ---")


def main():
    schedule.every(10).seconds.do(run_pipeline_job)

    run_pipeline_job()

    while True:
        schedule.run_pending()
        time.sleep(1)


# Main entry point for the script
if __name__ == "__main__":
    main()
