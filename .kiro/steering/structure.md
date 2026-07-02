# Project Structure

```
urban-climate-pipeline/
│
├── .kiro/                        # Archivos autogenerados por Kiro (no editar)
│   ├── specs/                    # Especificaciones de features/bugs
│   │   └── urban-climate-pipeline/
│   │       ├── requirements.md   # Historias de usuario y criterios de aceptación
│   │       ├── design.md         # Arquitectura y decisiones técnicas
│   │       └── tasks.md          # Plan de implementación paso a paso
│   ├── steering/                 # Reglas persistentes y arquitectura
│   │   ├── product.md            # Resumen del producto
│   │   ├── tech.md               # Stack y comandos comunes
│   │   ├── structure.md          # Esta estructura (meta)
│   │   ├── conventions.md        # Convenciones de nombres y estilo de código
│   │   └── foundational.md       # Estándares del proyecto, stack y patrones
│   └── Hooks/                    # Hooks de automatización
│       └── hooks.json
│
├── src/                          # Código fuente (Python)
│   ├── extractor/
│   │   ├── api_client.py         # Llamadas HTTP a OpenWeatherMap
│   │   └── extractor.py          # Orquesta extracción y valida registros
│   ├── storage/
│   │   └── bronze_repository.py  # Persistencia en Bronze Layer (DuckDB)
│   └── config.py                 # Carga de variables de entorno y validación
│
├── dbt/                          # Modelos de transformación dbt
│   ├── dbt_project.yml           # Configuración del proyecto dbt
│   ├── profiles.yml              # Conexión a DuckDB
│   ├── sources.yml               # Definición de fuentes (Bronze Layer)
│   └── models/
│       ├── staging/
│       │   └── stg_weather.sql   # Parseo del JSON, cast de tipos
│       ├── intermediate/
│       │   └── int_weather_deduped.sql  # Deduplicación
│       └── marts/
│           ├── fct_weather_hourly.sql   # Agregación horaria
│           └── fct_weather_latest.sql   # Último registro por ciudad
│
├── dags/                         # DAGs de Apache Airflow
│   └── urban_climate_dag.py      # DAG principal (ejecuta cada 60 min)
│
├── dashboard/                    # Dashboard Streamlit
│   └── app.py                    # Aplicación principal del dashboard
│
├── tests/                        # Pruebas automatizadas
│   ├── unit/                     # Tests unitarios
│   ├── property/                 # Property-based tests (Hypothesis)
│   ├── integration/              # Tests E2E
│   └── smoke/                    # Smoke tests de configuración
│
├── logs/                         # Logs rotativos del pipeline (7 días retención)
│   └── pipeline.log
│
├── .env                          # Variables de entorno (NO commitear)
├── requirements.txt              # Dependencias Python con versiones fijadas
└── README.md                     # Documentación de setup e instalación
```

## Separación de responsabilidades
- **src/extractor/**: Solo extracción y validación inicial
- **src/storage/**: Solo persistencia (Bronze Layer)
- **dbt/**: Solo transformaciones SQL (Gold Layer)
- **dags/**: Solo orquestación
- **dashboard/**: Solo visualización (lectura de Gold Layer)

## Arquitectura medallón en DuckDB
- **Bronze Layer** (esquema `bronze.raw_weather`): Datos crudos sin modificar
- **Gold Layer** (esquema `gold.*`): Modelos limpios, deduplicados y agregados

No hay capa Silver explícita; las transformaciones de staging (`stg_*`) funcionan como capa conceptual intermedia.
