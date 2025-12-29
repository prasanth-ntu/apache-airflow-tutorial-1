from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook  # For HTTP API requests
from airflow.providers.postgres.hooks.postgres import (
    PostgresHook,
)  # For pushing data to PostgreSQL
from airflow.decorators import task
import pendulum

# Latitude and Longitude for the desired location (e.g., London)
LATITUDE = "51.5074"
LONGITUDE = "-0.1278"
# Postgres Connection ID
POSTGRES_CONN_ID = "postgres_default"
# API_CONN_ID
API_CONN_ID = "open_meteo_api"

default_args = {
    "owner": "airflow",
    # Airflow 3.x: `days_ago` is no longer available; use an explicit, timezone-aware datetime.
    "start_date": pendulum.now("UTC").subtract(days=1),
}

## Create DAG
with DAG(
    dag_id="weather_etl_pipeline",  # Entire DAG name
    default_args=default_args,
    schedule="@daily",
    catchup=False,
) as dags:

    @task()
    def extract_weather_data():
        """Extract weather data from the OpenMeteo API using Airflow HTTP Hook"""

        # Use the HTTP hook to get connection details from Airflow connections
        http_hook = HttpHook(http_conn_id=API_CONN_ID, method="GET")

        # Build the API request URL (endpoint)
        # Sample: https://api.open-meteo.com/v1/forecast?latitude=51.5074&longitude=-0.1278&current_weather=true
        endpoint = f"/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true"

        # Execute the HTTP GET request via the HTTP hook
        response = http_hook.run(endpoint)

        # Return the response data
        if response.status_code == 200:
            return response.json()
        else:
            raise Exception(
                f"Failed to extract weather data: {response.status_code} {response.text}"
            )

    @task()
    def transform_weather_data(weather_data):
        """Transform the extracted weather data from the OpenMeteo API"""
        current_weather = weather_data["current_weather"]
        transformed_data = {
            "latitude": LATITUDE,
            "longitude": LONGITUDE,
            "temperature": current_weather["temperature"],
            "windspeed": current_weather["windspeed"],
            "winddirection": current_weather["winddirection"],
            "weathercode": current_weather["weathercode"],
        }

        return transformed_data

    @task()
    def load_weather_data(transformed_data):
        """Load the transformed weather data into PostgreSQL"""
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()

        # Create the table if it doesn't exist
        cursor.execute(
            """
        CREATE TABLE IF NOT EXISTS weather_data (
            -- id SERIAL PRIMARY KEY, # Uncomment this if you want to use a serial primary key
            latitude FLOAT NOT NULL,
            longitude FLOAT NOT NULL,
            temperature FLOAT NOT NULL,
            windspeed FLOAT NOT NULL,
            winddirection INT NOT NULL,
            weathercode INT NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
        )

        # Insert the transformed data into the table
        cursor.execute(
            """
        INSERT INTO weather_data (
            latitude, longitude, temperature, windspeed, winddirection, weathercode
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
            (
                transformed_data["latitude"],
                transformed_data["longitude"],
                transformed_data["temperature"],
                transformed_data["windspeed"],
                transformed_data["winddirection"],
                transformed_data["weathercode"],
            ),
        )

        conn.commit()
        cursor.close()
        conn.close()

    # DAG Workflow (ETL Pipeline)
    weather_data = extract_weather_data()
    transformed_data = transform_weather_data(weather_data)
    load_weather_data(transformed_data)
