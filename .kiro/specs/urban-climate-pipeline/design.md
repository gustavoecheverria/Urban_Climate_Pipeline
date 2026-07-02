# Design Document: Urban Climate Pipeline

## Overview

El Urban Climate Pipeline es un sistema local end-to-end que recopila, almacena, transforma y visualiza datos meteorológicos de múltiples ciudades. Sigue una **arquitectura medallón de tres capas** (Bronze → Silver → Gold) sobre una base de datos DuckDB embebida, con transformaciones SQL gestionadas por dbt Core y orquestación automática cada 60 minutos mediante Apache Airflow.

### Objetivos de diseño

- **Reproducibilidad local**: todo el sistema corre en una sola máquina sin dependencias de nube.
- **Observabilidad**: logs estructurados con niveles diferenciados escritos a consola y archivo rotativo.
- **Calidad de datos garantizada**: validación en cada capa, deduplicación y pruebas dbt automatizadas.
- **Separación de responsabilidades**: extracción, almacenamiento, transformación, orquestación y visualización son módulos independientes.

### Stack tecnológico

| Componente | Tecnología | Versión fijada |
|---|---|---|
| Extracción HTTP | `requests` + `pydantic` | requests==2.32.3, pydantic==2.7.4 |
| Base de datos local | DuckDB | duckdb==1.0.0 |
| Transformaciones | dbt-duckdb | dbt-duckdb==1.8.2 |
| Orquestación | Apache Airflow | apache-airflow==2.10.5 |
| Dashboard | Streamlit | streamlit==1.37.0 |
| Carga de .env | python-dotenv | python-dotenv==1.0.1 |
| Testing | pytest + hypothesis | pytest==8.2.2, hypothesis==6.108.5 |

---

## Architecture

### Diagrama general del flujo de datos

```mermaid
flowchart LR
    subgraph Extracción
        OWM[OpenWeatherMap API]
        EXT[Extractor Python\napi_client.py]
        OWM -- HTTP 200 JSON --> EXT
    end

    subgraph Almacenamiento
        DUCK[(DuckDB File\nurban_climate.duckdb)]
        BRZ[Bronze Layer\nraw_weather]
        SLV[Silver Layer\nstg_openweather__weather\nint_weather_deduped]
        GOLD[Gold Layer\nfct_weather_hourly\nfct_weather_latest\ndim_cities]
        EXT -- INSERT raw_json --> BRZ
        BRZ --> DUCK
        SLV --> DUCK
        GOLD --> DUCK
    end

    subgraph Transformación
        DBT[dbt Core\nmodelos SQL]
        BRZ -- source bronze --> DBT
        DBT -- materialize Silver --> SLV
        DBT -- materialize Gold --> GOLD
    end

    subgraph Orquestación
        AIR[Airflow DAG\nurban_climate_dag\ncada 60 min]
        AIR -- trigger --> EXT
        AIR -- dbt run --> DBT
    end

    subgraph Visualización
        STR[Streamlit Dashboard\ndashboard/app.py]
        GOLD -- SELECT --> STR
    end
```

### Arquitectura medallón

```
Bronze Layer (raw_weather)          Silver Layer                        Gold Layer
──────────────────────────          ────────────────────────────        ──────────────────────────
id          UUID PK                 stg_openweather__weather            fct_weather_hourly
raw_json    JSON/VARCHAR            int_weather_deduped                 fct_weather_latest
ingested_at TIMESTAMPTZ                                                 dim_cities
source_url  VARCHAR
```

- **Bronze**: preserva el JSON original sin modificar.
- **Silver**: parseo, tipado, limpieza y deduplicación. Modelos `stg_*` e `int_*`.
- **Gold**: agregaciones y modelos analíticos listos para consumo. Solo modelos `fct_*` y `dim_*`.

---

## Components and Interfaces

### 1. API Client (`src/extractor/api_client.py`)

Responsabilidad: realizar llamadas HTTP a OpenWeatherMap y retornar `RawRecord` validados.

```python
class APIClient:
    def __init__(self, api_key: str, base_url: str, timeout_seconds: int = 30)
    def fetch_city(self, city: str) -> RawRecord          # lanza APIError si falla
    def fetch_all_cities(self, cities: list[str]) -> list[RawRecord]
```

- Lee `WEATHER_API_KEY` desde variables de entorno.
- Reintentos: hasta 3 intentos con backoff de 10 s entre intentos (usando `tenacity`).
- Añade `ingested_at` (UTC ISO 8601) y `source_url` al `RawRecord` antes de retornarlo.

### 2. Extractor (`src/extractor/extractor.py`)

Responsabilidad: orquestar la extracción y delegarla a la Bronze Layer.

```python
class Extractor:
    def __init__(self, api_client: APIClient, bronze_repo: BronzeRepository, logger: Logger)
    def run(self, cities: list[str]) -> ExtractionResult    # retorna conteos OK/rechazados
```

- Valida que cada `RawRecord` contenga `temperature`, `city`, `timestamp`.
- Rechaza registros inválidos (log WARNING) sin abortar el resto.

### 3. Bronze Repository (`src/storage/bronze_repository.py`)

Responsabilidad: persistir `RawRecord` en DuckDB dentro de una sola transacción.

```python
class BronzeRepository:
    def __init__(self, db_path: str)
    def ensure_schema(self) -> None                          # CREATE TABLE IF NOT EXISTS
    def insert_batch(self, records: list[RawRecord]) -> int  # retorna filas insertadas
```

- `insert_batch` encapsula todas las inserciones en una transacción atómica.
- Si la transacción falla, se hace rollback completo y se propaga excepción.

### 4. dbt Models (`dbt/models/`)

```
dbt/
├── dbt_project.yml
├── profiles.yml              # apunta a DuckDB_FILE vía variable de entorno
├── sources.yml               # define source('bronze', 'raw_weather')
└── models/
    ├── staging/              # Capa Silver — parseo del JSON, cast de tipos
    │   └── stg_openweather__weather.sql
    ├── intermediate/         # Capa Silver — lógica de negocio y deduplicación
    │   └── int_weather_deduped.sql
    └── marts/                # Capa Gold — modelos analíticos fct_ y dim_
        ├── fct_weather_hourly.sql
        └── fct_weather_latest.sql
```

Los modelos `stg_*` e `int_*` se materializan en el esquema `silver`. Los modelos `fct_*` y `dim_*` se materializan en el esquema `gold`. Todos usan estrategia `incremental` con `unique_key = ['city', 'timestamp_medicion']` para garantizar idempotencia.

### 5. Airflow DAG (`dags/urban_climate_dag.py`)

```python
# Estructura del DAG
validate_env >> extract_load >> dbt_run >> dbt_test >> notify_success
                    |                |
                 (on_failure)   (on_failure)
                    └──────────────┘
                         notify_failure
```

- `schedule_interval = '0 * * * *'` — cada hora en punto.
- `retries = 2`, `retry_delay = timedelta(seconds=30)` por tarea.
- Historial limitado a `max_active_runs=1`, `max_dagruns_to_keep=30`.

### 6. Dashboard Streamlit (`dashboard/app.py`)

```python
# Componentes de la UI
st.sidebar     → DateRangePicker (default: últimos 7 días)
st.plotly_chart → Serie de tiempo de temperatura por ciudad
st.plotly_chart → Temperatura promedio por hora del día
st.dataframe   → Últimos 10 registros (ordenados por ingested_at DESC)
st_autorefresh → refresco automático cada 60 segundos
```

- Se conecta al DuckDB_File como lectura: `duckdb.connect(db_path, read_only=True)`.
- Maneja excepción de conexión mostrando mensaje de error en lugar de traceback.

### 7. Config Module (`src/config.py`)

```python
@dataclass
class Config:
    weather_api_key: str
    duckdb_path: str
    cities: list[str]   # split por coma desde CITIES env var (1–50 ciudades)
    api_base_url: str

def load_config() -> Config:
    """Carga .env si existe, valida variables requeridas, lanza ConfigError si falta alguna."""
```

---

## Data Models

### Bronze Layer: `raw_weather`

```sql
CREATE TABLE IF NOT EXISTS bronze.raw_weather (
    id          UUID    DEFAULT gen_random_uuid() PRIMARY KEY,
    raw_json    JSON    NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL,
    source_url  VARCHAR(2048) NOT NULL
);
```

Sin índices adicionales en Bronze para mantener inserciones rápidas.

### Gold Layer: `stg_openweather__weather` (staging — Capa Silver)

```sql
-- stg_openweather__weather.sql: extrae y tipifica campos del JSON crudo
-- Materializado en esquema: silver
SELECT
    id,
    raw_json->>'city'                                AS city,
    (raw_json->>'temperature')::DOUBLE               AS temperature_celsius,
    (raw_json->>'humidity')::INTEGER                 AS humidity_pct,
    raw_json->>'condition'                           AS weather_condition,
    (raw_json->>'timestamp')::TIMESTAMPTZ            AS timestamp_medicion,
    ingested_at,
    source_url
FROM {{ source('bronze', 'raw_weather') }}
WHERE raw_json->>'city'        IS NOT NULL
  AND raw_json->>'temperature' IS NOT NULL
  AND raw_json->>'timestamp'   IS NOT NULL
```

### Silver Layer: `int_weather_deduped` (deduplicación — Capa Silver)

```sql
-- int_weather_deduped.sql: retiene solo el registro más reciente por (city, timestamp_medicion)
-- Materializado en esquema: silver
SELECT * EXCLUDE (row_num)
FROM (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY city, timestamp_medicion
               ORDER BY ingested_at DESC
           ) AS row_num
    FROM {{ ref('stg_openweather__weather') }}
)
WHERE row_num = 1
```

### Gold Layer: `fct_weather_hourly` (modelo principal — Capa Gold)

```sql
-- fct_weather_hourly.sql: agregación por ciudad e intervalo horario
-- Materializado en esquema: gold
-- Estrategia: incremental, unique_key = ['city', 'hour_bucket']
SELECT
    city,
    DATE_TRUNC('hour', timestamp_medicion) AS hour_bucket,
    AVG(temperature_celsius)               AS avg_temp_celsius,
    MIN(temperature_celsius)               AS min_temp_celsius,
    MAX(temperature_celsius)               AS max_temp_celsius,
    COUNT(*)                               AS observation_count,
    MAX(ingested_at)                       AS last_ingested_at
FROM {{ ref('int_weather_deduped') }}
GROUP BY city, DATE_TRUNC('hour', timestamp_medicion)
```

### Gold Layer: `fct_weather_latest` (Capa Gold)

```sql
-- fct_weather_latest.sql: último registro válido por ciudad
-- Materializado en esquema: gold
SELECT DISTINCT ON (city) *
FROM {{ ref('int_weather_deduped') }}
ORDER BY city, timestamp_medicion DESC
```

### Esquema OpenWeatherMap (campos relevantes del Raw_Record)

```json
{
  "city": "Madrid",
  "temperature": 28.4,
  "humidity": 45,
  "condition": "clear sky",
  "timestamp": "2024-07-01T14:00:00Z",
  "ingested_at": "2024-07-01T14:01:32.104Z",
  "source_url": "https://api.openweathermap.org/data/2.5/weather?q=Madrid&appid=..."
}
```

---


## Correctness Properties

*Una propiedad es una característica o comportamiento que debe ser verdadero en todas las ejecuciones válidas del sistema — esencialmente, una declaración formal sobre lo que el software debe hacer. Las propiedades sirven de puente entre especificaciones legibles por humanos y garantías de corrección verificables automáticamente.*

Las propiedades se implementarán usando **Hypothesis** (Python), la librería estándar de property-based testing para Python. Cada test se configurará con un mínimo de 100 iteraciones (`settings(max_examples=100)`).

---

### Property 1: Parseo de Raw_Record preserva todos los campos requeridos

*Para cualquier* respuesta HTTP 200 con cuerpo JSON que contenga los campos `city`, `temperature`, `humidity`, `condition` y `timestamp`, el resultado deserializado SHALL ser un `RawRecord` válido con exactamente esos campos presentes y con los mismos valores del JSON original.

**Validates: Requirements 1.2, 7.1**

---

### Property 2: Metadatos de ingesta siempre presentes en Raw_Records

*Para cualquier* nombre de ciudad y URL de API válidos, el `RawRecord` producido por el `Extractor` SHALL contener siempre un campo `ingested_at` con un timestamp UTC en formato ISO 8601 válido, y un campo `source_url` no nulo de longitud entre 1 y 2048 caracteres que incluya el identificador de la ciudad.

**Validates: Requirements 1.5**

---

### Property 3: Rechazo y logging de registros con campos faltantes

*Para cualquier* subconjunto no vacío de los campos requeridos `{temperature, city, timestamp}` que esté ausente en un `RawRecord`, el `Extractor` SHALL rechazar ese registro (no insertarlo en Bronze) y SHALL escribir una entrada de log de nivel WARNING que contenga: el timestamp del intento, los nombres exactos de los campos faltantes y una referencia al registro rechazado.

**Validates: Requirements 7.1, 7.2**

---

### Property 4: Round-trip de inserción en Bronze preserva los datos

*Para cualquier* `RawRecord` válido (con `ingested_at` TIMESTAMPTZ, `source_url` no nulo, y `raw_json` JSON bien formado), después de insertar mediante `BronzeRepository.insert_batch`, una consulta que recupere la fila por su `id` SHALL retornar exactamente los mismos valores de `raw_json`, `ingested_at` y `source_url` que se insertaron.

**Validates: Requirements 2.1**

---

### Property 5: Bronze acepta cualquier JSON bien formado en raw_json

*Para cualquier* valor JSON bien formado — independientemente de su estructura, profundidad de anidación, tipos de valores o nombres de campos — la operación `BronzeRepository.insert_batch` SHALL completarse sin error y la fila SHALL estar disponible para consulta posterior.

**Validates: Requirements 2.4**

---

### Property 6: Atomicidad de transacciones en Bronze

*Para cualquier* lote de N registros válidos donde se inyecta un fallo de base de datos en una posición aleatoria k (1 ≤ k ≤ N), después del rollback de la transacción la Bronze_Layer SHALL contener exactamente 0 filas nuevas provenientes de ese lote, sin filas parcialmente insertadas.

**Validates: Requirements 2.5**

---

### Property 7: Invariantes de la Gold Layer después de transformación dbt

*Para cualquier* dataset en la Bronze_Layer que pueda contener duplicados por `(city, timestamp_medicion)`, valores nulos en campos clave, y timestamps en formatos variados, después de ejecutar `dbt run` la Gold_Layer SHALL satisfacer simultáneamente: (a) ningún par de filas tiene la misma combinación `(city, timestamp_medicion)`, (b) ninguna fila tiene valor nulo en `city`, `timestamp_medicion` o `temperature_celsius`, y (c) cuando existen duplicados por `(city, timestamp_medicion)`, se retiene únicamente el registro con el mayor valor de `ingested_at`.

**Validates: Requirements 3.1, 3.2**

---

### Property 8: Conversión de timestamps produce TIMESTAMPTZ UTC válido

*Para cualquier* cadena de texto que represente una fecha/hora en un formato soportado (ISO 8601 con offset, ISO 8601 naive, timestamp Unix en segundos), la transformación dbt SHALL producir un valor `TIMESTAMP WITH TIME ZONE` equivalente en UTC que, al formatearse como ISO 8601, represente el mismo instante absoluto que la cadena de entrada.

**Validates: Requirements 3.3**

---

### Property 9: Agregación horaria produce exactamente una fila por grupo

*Para cualquier* dataset de observaciones que contenga M ciudades distintas y observaciones distribuidas en H intervalos horarios distintos, el modelo `fct_weather_hourly` SHALL producir exactamente M × H filas, y para cada grupo `(city, hour_bucket)` el valor de `avg_temp_celsius` SHALL ser igual a la media aritmética de todos los valores de `temperature_celsius` de las observaciones de esa ciudad en ese intervalo horario.

**Validates: Requirements 3.4**

---

### Property 10: Idempotencia de los modelos dbt

*Para cualquier* dataset en la Bronze_Layer, ejecutar `dbt run` dos veces consecutivas sobre el mismo conjunto de datos SHALL producir en la Gold_Layer el mismo número de filas e idénticos valores en las columnas `city`, `timestamp_medicion` y `temperature_celsius` en ambas ejecuciones, sin duplicar ninguna fila.

**Validates: Requirements 3.6**

---

### Property 11: Notificación de fallo contiene task name y retry count

*Para cualquier* nombre de tarea y número de reintentos en el rango [0, 2], cuando un Pipeline_Run es marcado como fallido, el mensaje de notificación enviado por el Scheduler SHALL contener el nombre exacto de la tarea fallida y el número exacto de reintentos realizados.

**Validates: Requirements 4.4**

---

### Property 12: Historial de Pipeline_Runs limitado a 30 entradas

*Para cualquier* secuencia de N > 30 finalizaciones de Pipeline_Runs (en cualquier combinación de éxito/fallo), el historial mantenido por el Scheduler SHALL contener siempre exactamente 30 entradas, y las entradas presentes SHALL ser las N más recientes (es decir, la entrada más antigua de la secuencia original ya no aparecerá en el historial).

**Validates: Requirements 4.6**

---

### Property 13: Filtrado del Dashboard refleja exclusivamente el rango de fechas seleccionado

*Para cualquier* rango de fechas `[start, end]` seleccionado en el Dashboard, todos los registros devueltos por la consulta a la Gold_Layer SHALL tener `timestamp_medicion` dentro del intervalo `[start, end]` (inclusivo en ambos extremos), y ningún registro fuera de ese rango SHALL aparecer en los gráficos ni en la tabla.

**Validates: Requirements 5.3**

---

### Property 14: Carga de configuración refleja exactamente los valores de las variables de entorno

*Para cualquier* combinación de valores asignados a las variables `WEATHER_API_KEY`, `DUCKDB_PATH` y `CITIES`, la función `load_config()` SHALL retornar un objeto `Config` con exactamente esos valores; y *para cualquier* subconjunto no vacío de esas variables que esté ausente o vacío, `load_config()` SHALL lanzar un `ConfigError` cuyo mensaje identifique exactamente las variables faltantes, sin ejecutar ninguna tarea del pipeline.

**Validates: Requirements 6.1, 6.6**

---

### Property 15: Parsing de la lista de ciudades preserva todas las ciudades configuradas

*Para cualquier* cadena de texto que contenga entre 1 y 50 nombres de ciudades separados por coma (incluyendo nombres con espacios internos), la función de parseo de la variable `CITIES` SHALL retornar una lista con exactamente esos nombres en el mismo orden, sin ciudades adicionales ni faltantes, y preservando los espacios internos de cada nombre.

**Validates: Requirements 6.2**

---

### Property 16: Validación del rango de temperatura

*Para cualquier* valor numérico de `temperature_celsius`, la función de validación de rango SHALL retornar `True` si y solo si el valor está en el intervalo cerrado `[-90, 60]`, y SHALL retornar `False` para cualquier valor estrictamente menor que -90 o estrictamente mayor que 60.

**Validates: Requirements 7.4**

---

### Property 17: Log entry de Pipeline_Run contiene conteos correctos

*Para cualquier* ejecución de `Extractor.run()` que resulte en `extracted` registros intentados, `inserted` registros exitosos y `rejected` registros rechazados, la entrada de log de nivel INFO escrita al finalizar SHALL contener exactamente esos tres valores numéricos más un timestamp de inicio válido, con `extracted == inserted + rejected`.

**Validates: Requirements 7.5**

---

## Error Handling

### Estrategia de errores por capa

| Capa | Tipo de error | Comportamiento |
|---|---|---|
| Config | Variable de entorno faltante | `ConfigError` → aborta inmediatamente, log ERROR |
| API Client | HTTP no-200 | Omite ciudad, log WARNING con código |
| API Client | Timeout (30s) | Reintento ×3 (10s intervalo), luego omite, log WARNING/ERROR |
| API Client | JSON malformado | Omite ciudad, log ERROR |
| Extractor | Campos requeridos faltantes | Omite registro, log WARNING con campos faltantes |
| Bronze | Transacción fallida | Rollback completo, propaga excepción, log ERROR |
| dbt | Fallo de materialización | Exit code ≠ 0, nombre de modelo en stderr |
| Dashboard | DuckDB inaccesible | Mensaje de error en UI con ruta y causa, sin traceback |
| Dashboard | Gold Layer vacía | Mensaje informativo en lugar de gráfico vacío |

### Jerarquía de excepciones Python

```python
class PipelineError(Exception): ...
class ConfigError(PipelineError): ...      # variables de entorno
class APIError(PipelineError): ...         # errores HTTP
class APITimeoutError(APIError): ...       # timeout agotado
class ValidationError(PipelineError): ... # campos faltantes en Raw_Record
class StorageError(PipelineError): ...     # fallo de transacción DuckDB
```

### Logging

Se usa `logging` estándar de Python con dos handlers:
- `StreamHandler` → consola (nivel INFO en producción, DEBUG en desarrollo)
- `TimedRotatingFileHandler(when='midnight', backupCount=7)` → archivo `logs/pipeline.log`

```
INFO  [2024-07-01 14:00:00] Pipeline_Run started. Cities: Madrid, Berlin, Buenos Aires
INFO  [2024-07-01 14:00:05] Extracted 3 records. Inserted: 3. Rejected: 0.
WARNING [2024-07-01 14:01:00] HTTP 429 from API for city=London. Skipping.
ERROR [2024-07-01 14:01:30] Transaction failed: DuckDB constraint violation. Rolled back.
```

---

## Testing Strategy

### Enfoque dual de testing

El proyecto usa dos tipos de prueba complementarias:

**1. Property-based tests (Hypothesis)** — para las 17 propiedades de corrección definidas arriba. Cada test se configura con `settings(max_examples=100)` y se etiqueta con:

```python
# Feature: urban-climate-pipeline, Property 4: Round-trip de inserción en Bronze preserva los datos
@given(st.builds(RawRecord, ...))
@settings(max_examples=100)
def test_bronze_insert_round_trip(record):
    ...
```

**2. Unit tests / Integration tests (pytest)** — para comportamientos específicos y de configuración:
- Retry logic con timeout (Property clasificada como EXAMPLE)
- Comportamiento del Scheduler con mock de Airflow
- Smoke tests de configuración (dbt source references, requirements.txt con versiones fijadas)
- Edge cases: DuckDB_File no existe, .env cargado automáticamente, Gold Layer vacía

### Estructura de tests

```
tests/
├── unit/
│   ├── test_api_client.py          # parseo, manejo de errores HTTP
│   ├── test_extractor.py           # validación de campos, metadatos
│   ├── test_bronze_repository.py   # round-trip, atomicidad, JSON flexible
│   ├── test_config.py              # carga de config, variables faltantes
│   └── test_transformations.py     # lógica de deduplicación, agregación, tipos
├── property/
│   ├── test_prop_extractor.py      # Properties 1, 2, 3, 15, 17
│   ├── test_prop_bronze.py         # Properties 4, 5, 6
│   ├── test_prop_dbt_logic.py      # Properties 7, 8, 9, 10
│   ├── test_prop_scheduler.py      # Properties 11, 12
│   ├── test_prop_dashboard.py      # Property 13
│   ├── test_prop_config.py         # Properties 14, 16
│   └── conftest.py                 # fixtures compartidas (DuckDB en memoria)
├── integration/
│   ├── test_pipeline_e2e.py        # Pipeline_Run completo con API mock
│   └── test_dbt_tests.py           # dbt run + dbt test sobre datos de prueba
└── smoke/
    └── test_config_smoke.py        # verificación de archivos de configuración
```

### Herramientas

| Herramienta | Uso |
|---|---|
| `pytest` | Runner principal |
| `hypothesis` | Property-based testing |
| `responses` | Mock de HTTP para `requests` |
| `pytest-duckdb` | DuckDB en memoria para tests |
| `freezegun` | Control del tiempo en tests de timestamps |
| `structlog` | Logging estructurado (facilita asserts en logs) |

### Decisiones técnicas de testing

- Los tests de propiedades dbt (7, 8, 9, 10) ejecutan la **lógica SQL pura** en DuckDB en memoria, sin necesidad de `dbt run` en el test. Se extraen las queries de los modelos `.sql` y se ejecutan directamente con `duckdb.connect(':memory:')`.
- Los tests de Airflow usan `airflow.models.DagBag` para cargar el DAG y verificar configuración sin ejecutar tareas reales.
- Los tests del Dashboard usan `streamlit.testing.v1.AppTest` para verificar componentes renderizados.
