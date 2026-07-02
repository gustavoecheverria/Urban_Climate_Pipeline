# Tech Stack

## Stack principal

| Componente       | Tecnología          | Versión fijada           |
|------------------|---------------------|--------------------------|
| Lenguaje         | Python              | 3.11+                    |
| Base de datos    | DuckDB              | duckdb==1.0.0            |
| Transformaciones | dbt-duckdb          | dbt-duckdb==1.8.2        |
| Orquestación     | Apache Airflow      | apache-airflow==2.10.5   |
| Dashboard        | Streamlit           | streamlit==1.37.0        |
| HTTP             | requests + pydantic | requests==2.32.3, pydantic==2.7.4 |
| Config (.env)    | python-dotenv       | python-dotenv==1.0.1     |
| Testing          | pytest + hypothesis | pytest==8.2.2, hypothesis==6.108.5 |
| HTTP mocking     | responses           | —                        |
| Time control     | freezegun           | —                        |

## Variables de entorno requeridas
- `WEATHER_API_KEY` — clave de autenticación de OpenWeatherMap
- `DUCKDB_PATH` — ruta al archivo `.duckdb` local
- `CITIES` — lista de ciudades separadas por coma (ej. `Madrid,Berlin,Buenos Aires`)
- `API_BASE_URL` — URL base de la API

## Comandos comunes

### Extracción y pipeline
```bash
# Cargar .env y ejecutar el extractor manualmente
python -m src.extractor.extractor

# Ejecutar el dashboard
streamlit run dashboard/app.py
```

### dbt
```bash
# Ejecutar transformaciones
dbt run

# Ejecutar pruebas de calidad de datos
dbt test

# Ejecutar run + test en un solo paso
dbt build
```

### Testing
```bash
# Todos los tests
pytest

# Solo property-based tests
pytest tests/property/

# Solo unit tests
pytest tests/unit/

# Con cobertura
pytest --cov=src
```

### Airflow
```bash
# Iniciar scheduler y webserver
airflow scheduler &
airflow webserver

# Disparar DAG manualmente
airflow dags trigger urban_climate_dag
```

## Dependencias
Las dependencias con versiones exactas se gestionan en `requirements.txt` o `pyproject.toml`. No usar rangos abiertos (`>=`).
