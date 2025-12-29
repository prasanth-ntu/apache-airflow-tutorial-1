# Apache Airflow One Shot — Build an End-to-End ETL Pipeline (Airflow + Astro)

Tutorial video: [Apache Airflow One Shot — Building End To End ETL Pipeline Using AirFlow And Astro](https://www.youtube.com/watch?v=Y_vQyMljDsE)

## Prerequisites

- **Astro CLI**
- **Docker Desktop** (Astro runs Airflow + Postgres in containers)
- **PostgreSQL** (optional if you want an external DB; this project also starts a local Postgres container)

## Install Astro CLI

```bash
# Install the latest version of the Astro CLI
brew install astro

# Verify installation
astro version
```

Example output:

```text
Astro CLI Version: 1.38.1
```

## Initialize an Airflow project (Astro)

```bash
astro dev init
```

If you initialize in a non-empty directory, Astro will ask for confirmation.

Example output:

```text
/Users/user/Projects/misc/apache-airflow-tutorial-1 is not an empty directory. Are you sure you want to initialize a project here? (y/n) y
Initialized empty Astro project in /Users/user/Projects/misc/apache-airflow-tutorial-1

$ ls -a -l
total 56
-rw-r--r--@ 1 user  staff   866 Dec 28 16:44 airflow_settings.yaml
drwxr-xr-x@ 4 user  staff   128 Dec 28 16:44 dags
-rw-r--r--@ 1 user  staff    44 Dec 28 16:44 Dockerfile
drwxr-xr-x@ 2 user  staff    64 Dec 28 16:44 include
-rw-r--r--@ 1 user  staff  1065 Dec 28 16:34 LICENSE
-rw-r--r--@ 1 user  staff     0 Dec 28 16:44 packages.txt
drwxr-xr-x@ 2 user  staff    64 Dec 28 16:44 plugins
-rw-r--r--@ 1 user  staff   246 Dec 28 16:37 poetry.lock
-rw-r--r--@ 1 user  staff   514 Dec 28 16:38 pyproject.toml
-rw-r--r--@ 1 user  staff   411 Dec 28 16:43 README.md
-rw-r--r--@ 1 user  staff   155 Dec 28 16:44 requirements.txt
drwxr-xr-x@ 3 user  staff    96 Dec 28 16:44 tests
```

## Weather Data API (Open-Meteo)

We use the Open-Meteo API to fetch the current weather.

```bash
# Render JSON output (two options)
curl -s 'https://api.open-meteo.com/v1/forecast?latitude=51.5074&longitude=-0.1278&current_weather=true' | jq .
curl -s 'https://api.open-meteo.com/v1/forecast?latitude=51.5074&longitude=-0.1278&current_weather=true' | python3 -m json.tool
```

Example response:

```json
{
  "latitude": 51.5,
  "longitude": -0.120000124,
  "generationtime_ms": 0.06198883056640625,
  "utc_offset_seconds": 0,
  "timezone": "GMT",
  "timezone_abbreviation": "GMT",
  "elevation": 16.0,
  "current_weather_units": {
    "time": "iso8601",
    "interval": "seconds",
    "temperature": "°C",
    "windspeed": "km/h",
    "winddirection": "°",
    "is_day": "",
    "weathercode": "wmo code"
  },
  "current_weather": {
    "time": "2025-12-28T09:00",
    "interval": 900,
    "temperature": 5.8,
    "windspeed": 13.3,
    "winddirection": 33,
    "is_day": 1,
    "weathercode": 3
  }
}
```

## Project files

- **Docker Compose**: [`docker-compose.yml`](./docker-compose.yml)
- **DAG**: [`dags/etlweather.py`](./dags/etlweather.py)
  - `extract_weather_data`: Extract weather data from Open-Meteo using Airflow HTTP Hook
  - `transform_weather_data`: Transform the extracted weather data
  - `load_weather_data`: Load the transformed weather data into PostgreSQL

## Run the project

```bash
astro dev start
```

Astro will start Airflow and Postgres containers and print something like:

```text
✔ Project image has been updated
✔ Project started
➤ Airflow UI: http://localhost:8080
➤ Postgres Database: postgresql://localhost:5432/postgres
➤ The default Postgres DB credentials are: postgres:postgres
```

![docker-desktop-screenshot](static/docker-desktop-screenshot.png)

Once you run the command above, Astro will:

- Run Airflow in a container
- Run Postgres in another container
- Open the Airflow UI at `http://localhost:8080/`

## Configure Airflow connections

> [!WARNING]
> You might get an error in the `extract_weather_data` task if you have not set up Airflow connections.
>
> - **Connection 1**: `postgres_default`
>   - The `host` can be found in Docker Desktop or via `docker ps` (example: `apache-airflow-tutorial-1_ff3eea-postgres-1`)
>   - ![airflow-postgres-connection](static/airflow-postgres-connection.png)
> - **Connection 2**: `open_meteo_api`
>   - The `host` should be the API base URL: `https://api.open-meteo.com/`
>   - No login credentials are needed

![airflow-connections](static/airflow-connections.png)

## Trigger the DAG

In the Airflow UI, trigger the `weather_etl_pipeline` DAG.

After a successful run, check **XCom** to see intermediate task outputs.

![airflow-dag-runs](static/airflow-dag-runs.png)

## Verify data in Postgres

To confirm that data is being written:

- Connect to the Postgres container (e.g., via DBeaver).

![dbeaver-postgres-connection-settings](static/dbeaver-postgres-connection-settings.png)

- After a few DAG runs, query the table to see inserted rows:

![dbeaver-postgres-sql-query](static/dbeaver-postgres-sql-query.png)
