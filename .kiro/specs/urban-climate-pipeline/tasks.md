# Implementation Plan: Urban Climate Pipeline

## Overview

Plan de implementación incremental del Urban Climate Pipeline: un sistema local end-to-end que extrae datos meteorológicos desde OpenWeatherMap, los almacena en DuckDB (capa Bronze), los transforma con dbt Core (capas Silver y Gold) y los visualiza con un dashboard Streamlit con refresco automático, orquestado por Apache Airflow cada 60 minutos.

El plan sigue la arquitectura medallón Bronze → Silver → Gold, construyendo los módulos en orden de dependencia: configuración → almacenamiento → extracción → transformación → orquestación → visualización.

---

## Tasks

- [ ] 1. Configurar estructura del proyecto y módulo de configuración
  - Crear la estructura de directorios: `src/extractor/`, `src/storage/`, `dbt/models/staging/`, `dbt/models/intermediate/`, `dbt/models/marts/`, `dags/`, `dashboard/`, `tests/unit/`, `tests/property/`, `tests/integration/`, `tests/smoke/`, `logs/`
  - Crear `requirements.txt` o `pyproject.toml` con versiones exactas y fijadas: `requests==2.32.3`, `pydantic==2.7.4`, `duckdb==1.0.0`, `dbt-duckdb==1.8.2`, `apache-airflow==2.10.5`, `streamlit==1.37.0`, `python-dotenv==1.0.1`, `pytest==8.2.2`, `hypothesis==6.108.5`, `tenacity`, `responses`, `freezegun`, `structlog`
  - Crear archivo `.env.example` con las variables requeridas: `WEATHER_API_KEY`, `DUCKDB_PATH`, `CITIES`, `API_BASE_URL`
  - Crear `src/config.py` con el dataclass `Config` y la función `load_config()`: carga `.env` automáticamente si existe, valida variables requeridas (`WEATHER_API_KEY`, `DUCKDB_PATH`, `CITIES`), lanza `ConfigError` con el nombre de la variable faltante si alguna está ausente o vacía
  - Crear `src/exceptions.py` con la jerarquía: `PipelineError`, `ConfigError`, `APIError`, `APITimeoutError`, `ValidationError`, `StorageError`
  - Configurar logging con `StreamHandler` y `TimedRotatingFileHandler(when='midnight', backupCount=7)` escribiendo a `logs/pipeline.log`; niveles INFO, WARNING, ERROR diferenciados
  - _Requirements: 6.1, 6.2, 6.4, 6.5, 6.6, 1.6, 1.7, 7.6_

  - [ ] 1.1 Implementar `src/config.py` con `load_config()` y jerarquía de excepciones
    - Escribir `Config` dataclass, `load_config()`, `ConfigError`, y parseo de `CITIES` (split por coma, 1–50 ciudades, preservar espacios internos)
    - _Requirements: 6.1, 6.2, 6.6_

  - [ ]* 1.2 Escribir property tests para `load_config()` y parseo de CITIES
    - **Property 14: Carga de configuración refleja exactamente los valores de las variables de entorno**
    - **Validates: Requirements 6.1, 6.6**
    - **Property 15: Parsing de la lista de ciudades preserva todas las ciudades configuradas**
    - **Validates: Requirements 6.2**

  - [ ]* 1.3 Escribir unit tests para `load_config()` (variables faltantes, .env cargado automáticamente)
    - Verificar comportamiento con cada variable requerida ausente, con `.env` presente y ausente
    - _Requirements: 6.5, 6.6_

- [ ] 2. Implementar capa de almacenamiento Bronze (DuckDB)

  - [ ] 2.1 Implementar `src/storage/bronze_repository.py`
    - Escribir `BronzeRepository.__init__` (recibe `db_path` desde `DUCKDB_PATH`), `ensure_schema()` (CREATE TABLE IF NOT EXISTS con columnas `id UUID`, `raw_json JSON`, `ingested_at TIMESTAMPTZ`, `source_url VARCHAR(2048)`), e `insert_batch()` (transacción atómica, rollback en fallo, retorna filas insertadas)
    - Crear el DuckDB_File automáticamente si no existe al llamar a `ensure_schema()`
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5_

  - [ ]* 2.2 Escribir property test de round-trip de inserción en Bronze
    - **Property 4: Round-trip de inserción en Bronze preserva los datos**
    - **Validates: Requirements 2.1**

  - [ ]* 2.3 Escribir property test de aceptación de cualquier JSON bien formado
    - **Property 5: Bronze acepta cualquier JSON bien formado en raw_json**
    - **Validates: Requirements 2.4**

  - [ ]* 2.4 Escribir property test de atomicidad de transacciones
    - **Property 6: Atomicidad de transacciones en Bronze**
    - **Validates: Requirements 2.5**

  - [ ]* 2.5 Escribir unit tests para `BronzeRepository` (DuckDB_File no existe, inserción fallida, esquema creado correctamente)
    - _Requirements: 2.2, 2.3, 2.5_

- [ ] 3. Checkpoint — Asegurarse de que todos los tests del módulo de configuración y Bronze pasan
  - Ejecutar `pytest tests/unit/test_config.py tests/unit/test_bronze_repository.py tests/property/test_prop_config.py tests/property/test_prop_bronze.py`
  - Asegurarse de que todos los tests pasen; preguntar al usuario si surgen dudas.

- [ ] 4. Implementar API Client y Extractor

  - [ ] 4.1 Implementar `src/extractor/api_client.py`
    - Escribir `APIClient.__init__`, `fetch_city()` y `fetch_all_cities()` usando `requests` con timeout de 30 segundos
    - Implementar reintentos con `tenacity`: hasta 3 intentos con backoff de 10 s entre intentos; lanzar `APITimeoutError` al agotar reintentos
    - Leer `WEATHER_API_KEY` exclusivamente desde variable de entorno; abortar con `ConfigError` si está ausente
    - Añadir metadatos `ingested_at` (UTC ISO 8601) y `source_url` (URL de la solicitud, 1–2048 caracteres) al `RawRecord` retornado
    - Registrar WARNING en log para respuestas HTTP no-200; registrar ERROR para timeouts agotados y JSON malformado
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 1.5, 1.6_

  - [ ]* 4.2 Escribir property test de parseo de Raw_Record
    - **Property 1: Parseo de Raw_Record preserva todos los campos requeridos**
    - **Validates: Requirements 1.2, 7.1**

  - [ ]* 4.3 Escribir property test de metadatos de ingesta
    - **Property 2: Metadatos de ingesta siempre presentes en Raw_Records**
    - **Validates: Requirements 1.5**

  - [ ] 4.4 Implementar `src/extractor/extractor.py`
    - Escribir `Extractor.__init__` (recibe `APIClient`, `BronzeRepository`, `Logger`), y `run()` que valida cada `RawRecord` (campos `temperature`, `city`, `timestamp`), rechaza registros inválidos con log WARNING (incluyendo timestamp del intento, nombres de campos faltantes y referencia al registro), e inserta válidos en Bronze
    - `run()` retorna `ExtractionResult` con conteos: `extracted`, `inserted`, `rejected`
    - Escribir entrada de log INFO al finalizar con: timestamp de inicio, registros extraídos, insertados y rechazados
    - _Requirements: 1.1, 7.1, 7.2, 7.5_

  - [ ]* 4.5 Escribir property test de rechazo y logging de registros inválidos
    - **Property 3: Rechazo y logging de registros con campos faltantes**
    - **Validates: Requirements 7.1, 7.2**

  - [ ]* 4.6 Escribir property test de log entry de Pipeline_Run
    - **Property 17: Log entry de Pipeline_Run contiene conteos correctos**
    - **Validates: Requirements 7.5**

  - [ ]* 4.7 Escribir unit tests para `APIClient` y `Extractor` (mock HTTP con `responses`, retry logic, timeout, ciudad omitida en error)
    - Cubrir: HTTP 200, HTTP no-200 (omitir ciudad), timeout agotado, JSON malformado, ausencia de `WEATHER_API_KEY`
    - _Requirements: 1.3, 1.4, 1.6, 1.7_

- [ ] 5. Checkpoint — Asegurarse de que todos los tests del Extractor y API Client pasan
  - Ejecutar `pytest tests/unit/test_api_client.py tests/unit/test_extractor.py tests/property/test_prop_extractor.py`
  - Asegurarse de que todos los tests pasen; preguntar al usuario si surgen dudas.

- [ ] 6. Implementar modelos dbt Core (capas Silver y Gold)

  - [ ] 6.1 Configurar proyecto dbt
    - Crear `dbt/dbt_project.yml`, `dbt/profiles.yml` (apuntando al DuckDB_File vía variable de entorno), y `dbt/sources.yml` definiendo `source('bronze', 'raw_weather')`
    - En `dbt_project.yml`, configurar el esquema de materialización por carpeta: `staging/` e `intermediate/` → esquema `silver`; `marts/` → esquema `gold`
    - Todos los modelos deben referenciar Bronze únicamente mediante `source('bronze', 'raw_weather')` sin rutas codificadas
    - _Requirements: 6.3_

  - [ ] 6.2 Implementar modelo `stg_openweather__weather.sql` (Capa Silver)
    - Escribir el modelo de staging que extrae y tipifica campos del JSON crudo: `city`, `temperature_celsius` (DOUBLE), `humidity_pct` (INTEGER), `weather_condition`, `timestamp_medicion` (TIMESTAMPTZ en UTC ISO 8601), `ingested_at`, `source_url`
    - Filtrar filas con `city`, `temperature` o `timestamp` nulos
    - Materializar en esquema `silver`
    - _Requirements: 3.1, 3.3_

  - [ ] 6.3 Implementar modelo `int_weather_deduped.sql` (Capa Silver)
    - Escribir la lógica de deduplicación con `ROW_NUMBER() OVER (PARTITION BY city, timestamp_medicion ORDER BY ingested_at DESC)`, reteniendo únicamente el registro con el mayor `ingested_at` por cada clave `(city, timestamp_medicion)`
    - Referenciar con `{{ ref('stg_openweather__weather') }}`
    - Materializar en esquema `silver`
    - _Requirements: 3.1, 3.2_

  - [ ] 6.4 Implementar modelos `fct_weather_hourly.sql` y `fct_weather_latest.sql` (Capa Gold)
    - `fct_weather_hourly`: agregar por ciudad e intervalo horario (`DATE_TRUNC('hour', timestamp_medicion)`), calcular `avg_temp_celsius`, `min_temp_celsius`, `max_temp_celsius`, `observation_count`; estrategia incremental con `unique_key = ['city', 'hour_bucket']`; materializar en esquema `gold`
    - `fct_weather_latest`: último registro por ciudad usando `DISTINCT ON (city) ORDER BY city, timestamp_medicion DESC`; materializar en esquema `gold`
    - _Requirements: 3.4, 3.6_

  - [ ] 6.5 Añadir pruebas dbt (`schema.yml`)
    - Definir pruebas `not_null` en `city`, `timestamp_medicion`, `temperature_celsius` de la Gold Layer
    - Definir prueba `unique` en la clave `(city, timestamp_medicion)` en `fct_weather_hourly`
    - Añadir prueba de rango `[-90, 60]` para `temperature_celsius` usando un macro dbt o test genérico personalizado
    - _Requirements: 3.5, 7.3, 7.4_

  - [ ]* 6.6 Escribir property tests de invariantes de la Gold Layer
    - **Property 7: Invariantes de la Gold Layer después de transformación dbt**
    - **Validates: Requirements 3.1, 3.2**

  - [ ]* 6.7 Escribir property test de conversión de timestamps
    - **Property 8: Conversión de timestamps produce TIMESTAMPTZ UTC válido**
    - **Validates: Requirements 3.3**

  - [ ]* 6.8 Escribir property test de agregación horaria
    - **Property 9: Agregación horaria produce exactamente una fila por grupo**
    - **Validates: Requirements 3.4**

  - [ ]* 6.9 Escribir property test de idempotencia de modelos dbt
    - **Property 10: Idempotencia de los modelos dbt**
    - **Validates: Requirements 3.6**

  - [ ]* 6.10 Escribir unit tests de lógica de transformación SQL ejecutando queries sobre DuckDB en memoria
    - Cubrir: deduplicación con duplicados, conversión de timestamps, valores nulos filtrados, agregación horaria con M ciudades × H horas
    - _Requirements: 3.1, 3.2, 3.3, 3.4_

- [ ] 7. Checkpoint — Asegurarse de que todos los tests de transformación dbt pasan
  - Ejecutar `pytest tests/unit/test_transformations.py tests/property/test_prop_dbt_logic.py`
  - Ejecutar `dbt run && dbt test` sobre datos de prueba
  - Asegurarse de que todos los tests pasen; preguntar al usuario si surgen dudas.

- [ ] 8. Implementar orquestación con Apache Airflow

  - [ ] 8.1 Implementar `dags/urban_climate_dag.py`
    - Crear el DAG `urban_climate_dag` con `schedule_interval='0 * * * *'`, `max_active_runs=1`, `max_dagruns_to_keep=30`
    - Definir tareas: `validate_env`, `extract_load`, `dbt_run`, `dbt_test`, `notify_success`; con dependencia `validate_env >> extract_load >> dbt_run >> dbt_test >> notify_success`
    - Configurar `retries=2` y `retry_delay=timedelta(seconds=30)` por tarea
    - Implementar callback `notify_failure` en `on_failure_callback` que incluya el nombre de la tarea fallida y el número de reintentos realizados
    - Implementar lógica de `max_dagruns_to_keep=30`: al registrar la entrada número 31, eliminar el registro más antiguo
    - _Requirements: 4.1, 4.2, 4.3, 4.4, 4.6, 4.7_

  - [ ]* 8.2 Escribir property test de notificación de fallo
    - **Property 11: Notificación de fallo contiene task name y retry count**
    - **Validates: Requirements 4.4**

  - [ ]* 8.3 Escribir property test de historial limitado a 30 entradas
    - **Property 12: Historial de Pipeline_Runs limitado a 30 entradas**
    - **Validates: Requirements 4.6**

  - [ ]* 8.4 Escribir unit tests del DAG de Airflow (usando `airflow.models.DagBag`)
    - Verificar: schedule correcto, estructura de tareas, configuración de retries, `max_active_runs`, `max_dagruns_to_keep`
    - _Requirements: 4.1, 4.3, 4.6_

- [ ] 9. Implementar Dashboard Streamlit

  - [ ] 9.1 Implementar `dashboard/app.py`
    - Conectar a DuckDB_File en modo `read_only=True` usando `DUCKDB_PATH`; manejar `OperationalError` mostrando mensaje de error con ruta configurada y causa, sin traceback
    - Implementar sidebar con `DateRangePicker` (default: últimos 7 días con datos disponibles)
    - Implementar serie de tiempo de temperatura por ciudad (`st.plotly_chart`)
    - Implementar temperatura promedio por hora del día para el período seleccionado (`st.plotly_chart`)
    - Implementar tabla de últimos 10 registros ordenados por `ingested_at DESC` (`st.dataframe`)
    - Implementar refresco automático cada 60 segundos con `st_autorefresh`
    - Mostrar mensaje informativo cuando la Gold Layer no tenga datos para el rango seleccionado
    - La app debe ser ejecutable con `streamlit run dashboard/app.py` desde la raíz con solo `DUCKDB_PATH` configurado
    - _Requirements: 5.1, 5.2, 5.3, 5.4, 5.5, 5.6, 5.7_

  - [ ]* 9.2 Escribir property test de filtrado del Dashboard por rango de fechas
    - **Property 13: Filtrado del Dashboard refleja exclusivamente el rango de fechas seleccionado**
    - **Validates: Requirements 5.3**

  - [ ]* 9.3 Escribir unit tests del Dashboard (usando `streamlit.testing.v1.AppTest`)
    - Cubrir: carga inicial < 5 s, mensaje de error cuando DuckDB inaccesible, mensaje informativo cuando Gold Layer vacía, actualización de gráficos al cambiar rango de fechas
    - _Requirements: 5.1, 5.5, 5.6_

- [ ] 10. Implementar validación de rango de temperatura

  - [ ] 10.1 Implementar función de validación de rango `[-90, 60]` en `src/extractor/extractor.py` o módulo de utilidades
    - La función debe retornar `True` si y solo si `temperature_celsius` ∈ `[-90, 60]`, y `False` en caso contrario
    - _Requirements: 7.4_

  - [ ]* 10.2 Escribir property test de validación de rango de temperatura
    - **Property 16: Validación del rango de temperatura**
    - **Validates: Requirements 7.4**

- [ ] 11. Implementar tests de integración y smoke tests

  - [ ] 11.1 Implementar `tests/integration/test_pipeline_e2e.py`
    - Escribir test de Pipeline_Run completo con API mockeada (`responses`): extracción → inserción Bronze → ejecución lógica dbt en DuckDB en memoria → verificar filas en Gold Layer
    - _Requirements: 1.1, 2.1, 3.1_

  - [ ] 11.2 Implementar `tests/integration/test_dbt_tests.py`
    - Ejecutar `dbt run` y `dbt test` sobre datos de prueba y verificar exit code 0
    - Verificar que `dbt test` falla con exit code ≠ 0 cuando se insertan datos que violan `not_null` o `unique`
    - _Requirements: 3.5, 3.7_

  - [ ] 11.3 Implementar `tests/smoke/test_config_smoke.py`
    - Verificar que `dbt/sources.yml` referencia `source('bronze', 'raw_weather')` sin rutas absolutas
    - Verificar que `requirements.txt` o `pyproject.toml` contiene versiones exactas para todas las dependencias
    - _Requirements: 6.3, 6.4_

- [ ] 12. Checkpoint final — Asegurarse de que todos los tests pasan
  - Ejecutar suite completa: `pytest tests/` con todos los módulos
  - Ejecutar `dbt run && dbt test` sobre datos de prueba para verificar pipeline completo
  - Asegurarse de que todos los tests pasen; preguntar al usuario si surgen dudas.

---

## Notes

- Las tareas marcadas con `*` son opcionales y pueden omitirse para un MVP más rápido.
- Cada tarea referencia requisitos específicos para trazabilidad completa.
- Los tests de propiedades dbt (6.6–6.9) ejecutan la lógica SQL directamente en DuckDB en memoria sin necesidad de `dbt run`, extrayendo las queries de los archivos `.sql`.
- Los tests del Scheduler (8.2, 8.3) usan `airflow.models.DagBag` para verificar configuración del DAG sin ejecutar tareas reales.
- Los tests del Dashboard (9.2, 9.3) usan `streamlit.testing.v1.AppTest`.
- Los property tests se configuran con `@settings(max_examples=100)` según el diseño.
- El archivo `.env` es cargado automáticamente por `load_config()` si existe en la raíz; no se requieren comandos adicionales.

---

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1.1"] },
    { "id": 1, "tasks": ["1.2", "1.3", "2.1"] },
    { "id": 2, "tasks": ["2.2", "2.3", "2.4", "2.5", "4.1"] },
    { "id": 3, "tasks": ["4.2", "4.3", "4.4", "6.1"] },
    { "id": 4, "tasks": ["4.5", "4.6", "4.7", "6.2"] },
    { "id": 5, "tasks": ["6.3"] },
    { "id": 6, "tasks": ["6.4"] },
    { "id": 7, "tasks": ["6.5", "6.6", "6.7", "6.8", "6.9", "6.10", "8.1", "10.1"] },
    { "id": 8, "tasks": ["8.2", "8.3", "8.4", "9.1", "10.2"] },
    { "id": 9, "tasks": ["9.2", "9.3", "11.1", "11.2", "11.3"] }
  ]
}
```
