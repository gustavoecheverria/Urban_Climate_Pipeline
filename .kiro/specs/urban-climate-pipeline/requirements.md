# Requirements Document

## Introduction

Este documento describe los requisitos funcionales y no funcionales para el **Urban Climate Pipeline**, un sistema local end-to-end que extrae datos de clima en tiempo real desde una API pública gratuita, los almacena en DuckDB, los transforma con dbt Core y los visualiza mediante un dashboard Streamlit que se actualiza automáticamente.

El flujo de datos sigue una arquitectura medallón de tres capas:

```
[ API Pública ] → ( Extractor Python ) → [ DuckDB: Capa Bronze ]
                                                   |
                                           ( dbt Core / SQL )
                                                   ↓
                               [ DuckDB: Capa Silver ]  ← stg_openweather__weather, int_weather_deduped
                                                   |
                                           ( dbt Core / SQL )
                                                   ↓
                               [ DuckDB: Capa Gold ] → ( Dashboard Streamlit )
```

El pipeline es orquestado por Apache Airflow para ejecutarse automáticamente cada hora.

---

## Glossary

- **Extractor**: Módulo Python responsable de conectarse a la API de clima y descargar datos.
- **API_Client**: Componente Python que realiza las llamadas HTTP a la API pública (p. ej., OpenWeatherMap).
- **Raw_Record**: Documento JSON tal como llega desde la API, sin ninguna modificación.
- **Bronze_Layer**: Tabla DuckDB que almacena Raw_Records sin transformar, con metadatos de ingesta.
- **Silver_Layer**: Tablas DuckDB resultantes de los modelos `stg_*` e `int_*`. Contienen datos parseados, tipados y deduplicados.
- **Gold_Layer**: Tabla(s) DuckDB resultantes de los modelos `fct_*` y `dim_*`, limpias y agregadas para consumo analítico.
- **dbt_Model**: Archivo SQL gestionado por dbt Core que define una transformación sobre la Bronze_Layer.
- **Aggregation_Model**: dbt_Model específico que calcula promedios y otras métricas por ventanas de tiempo (p. ej., temperatura promedio por hora).
- **Scheduler**: Componente de Apache Airflow (DAG) o Prefect (Flow) encargado de disparar el pipeline cada hora.
- **Dashboard**: Aplicación Streamlit que lee la Gold_Layer y muestra gráficos interactivos actualizados.
- **Pipeline_Run**: Ejecución completa de un ciclo: extracción → carga Bronze → transformación Gold.
- **DuckDB_File**: Archivo `.duckdb` local que contiene tanto la Bronze_Layer como la Gold_Layer.
- **Deduplication**: Proceso de identificación y eliminación de Raw_Records duplicados en la capa Gold.

---

## Requirements

### Requirement 1: Extracción de datos desde la API pública

**User Story:** Como ingeniero de datos, quiero extraer datos de clima en tiempo real desde una API pública gratuita, para disponer de información actualizada que alimente el pipeline.

#### Acceptance Criteria

1. WHEN el Scheduler dispara un Pipeline_Run, THE Extractor SHALL invocar la API_Client para obtener los datos meteorológicos de cada ciudad en la lista configurada.
2. WHEN la API_Client recibe una respuesta HTTP 200 con un cuerpo no vacío, THE Extractor SHALL deserializar el cuerpo como un Raw_Record JSON válido que contenga al menos los campos: nombre de ciudad, temperatura, humedad, condición meteorológica y timestamp de observación.
3. IF la API_Client recibe un código de respuesta HTTP distinto de 200, THEN THE Extractor SHALL registrar el código de error y el mensaje en el log del Pipeline_Run, SHALL omitir la carga de ese Raw_Record y SHALL continuar con las ciudades restantes de la lista configurada.
4. IF la API_Client no obtiene respuesta en 30 segundos, THEN THE Extractor SHALL registrar un timeout y SHALL reintentar la solicitud hasta 3 veces con un intervalo de espera de 10 segundos entre intentos; IF los 3 reintentos se agotan, THEN THE Extractor SHALL registrar el fallo final, omitir esa ciudad y continuar con las ciudades restantes.
5. THE Extractor SHALL añadir al Raw_Record los metadatos `ingested_at` (timestamp UTC en formato ISO 8601) y `source_url` (URL de la solicitud, entre 1 y 2048 caracteres) antes de persistirlo.
6. THE API_Client SHALL leer la clave de autenticación de la API desde una variable de entorno llamada `WEATHER_API_KEY`, sin codificarla en el código fuente.
7. IF la variable de entorno `WEATHER_API_KEY` está ausente o vacía al inicio del Pipeline_Run, THEN THE Extractor SHALL abortar la ejecución inmediatamente y registrar un mensaje de error que indique la variable faltante, sin realizar ninguna solicitud a la API.

---

### Requirement 2: Almacenamiento en la capa Bronze (DuckDB)

**User Story:** Como ingeniero de datos, quiero guardar el JSON crudo en DuckDB como capa Bronze, para preservar los datos originales y garantizar trazabilidad.

#### Acceptance Criteria

1. WHEN el Extractor produce un Raw_Record cuyo `source_url` es no nulo y cuyo cuerpo JSON no está vacío, THE Bronze_Layer SHALL almacenar el registro como una fila con las columnas: `id` (UUID autogenerado, único), `raw_json` (tipo JSON o VARCHAR), `ingested_at` (TIMESTAMP WITH TIME ZONE en UTC) y `source_url` (VARCHAR).
2. THE Bronze_Layer SHALL utilizar el DuckDB_File único configurado mediante la variable de entorno `DUCKDB_PATH`.
3. IF el DuckDB_File no existe en la ruta configurada al iniciar el pipeline, THEN THE Bronze_Layer SHALL crearlo automáticamente junto con el esquema definido en el Criterio 1.
4. THE Bronze_Layer SHALL aceptar cualquier valor JSON bien formado en el campo `raw_json` sin rechazar filas por cambios en la estructura de los campos anidados.
5. WHEN se insertan múltiples Raw_Records en un mismo Pipeline_Run, THE Bronze_Layer SHALL encapsular las inserciones en una sola transacción de base de datos; IF la transacción falla, THEN no se persistirán filas parciales y el pipeline propagará un error indicando el fallo de la transacción.

---

### Requirement 3: Transformación de datos con dbt Core (capas Silver y Gold)

**User Story:** Como analista de datos, quiero transformar los datos crudos con dbt Core usando SQL avanzado, para obtener tablas limpias y agregadas que pueda consultar directamente.

#### Acceptance Criteria

1. WHEN se ejecuta el comando `dbt run`, THE dbt_Model SHALL leer desde la Bronze_Layer y producir modelos en la Silver_Layer (`stg_openweather__weather`, `int_weather_deduped`) y en la Gold_Layer (`fct_*`, `dim_*`); la Gold_Layer SHALL: no contener duplicados por la clave compuesta `(city, timestamp_medicion)`, tener el campo `timestamp_medicion` en tipo `TIMESTAMP WITH TIME ZONE`, y no tener valores nulos en las columnas `city`, `timestamp_medicion` y `temperature_celsius`.
2. THE dbt_Model SHALL aplicar Deduplication sobre los Raw_Records reteniendo únicamente el registro con el valor más reciente de `ingested_at` por cada clave compuesta `(city, timestamp_medicion)`.
3. THE dbt_Model SHALL convertir los campos de fecha y hora presentes en el Raw_Record al tipo `TIMESTAMP WITH TIME ZONE` en formato ISO 8601, con zona horaria UTC, en el modelo `stg_openweather__weather` de la Silver_Layer.
4. THE Aggregation_Model SHALL producir exactamente una fila por combinación de ciudad e intervalo de hora calendario, donde el valor de temperatura representa el promedio de todas las observaciones de esa ciudad dentro de ese intervalo de una hora.
5. WHEN se ejecuta el comando `dbt test`, THE dbt_Model SHALL pasar las pruebas de unicidad y no nulidad sobre las columnas `city` y `timestamp_medicion`; IF alguna prueba falla, THEN dbt SHALL terminar con código de salida no cero e incluir el nombre del modelo fallido en el mensaje de error.
6. THE dbt_Model SHALL ser idempotente: ejecutar `dbt run` más de una vez sobre el mismo conjunto de datos SHALL producir en la Gold_Layer la misma cantidad de filas e idénticos valores en las columnas clave, sin duplicar filas.
7. IF el comando `dbt run` falla durante la materialización de cualquier modelo, THEN dbt SHALL terminar con código de salida no cero e incluir el nombre del modelo fallido y el mensaje de error de la base de datos en la salida estándar.

---

### Requirement 4: Orquestación y scheduling automático

**User Story:** Como operador, quiero que el pipeline se ejecute automáticamente cada hora sin intervención manual, para garantizar que los datos estén siempre actualizados.

#### Acceptance Criteria

1. WHILE el Scheduler está activo, THE Scheduler SHALL ejecutar un Pipeline_Run completo (extracción → carga Bronze → ejecución dbt) con una frecuencia de exactamente 60 minutos medidos desde el inicio de una ejecución hasta el inicio de la siguiente.
2. WHEN un Pipeline_Run finaliza con éxito, THE Scheduler SHALL registrar en el log de ejecución la hora de finalización, la duración en segundos y el número de registros ingeridos.
3. IF una tarea del Pipeline_Run falla, THEN THE Scheduler SHALL reintentar esa tarea hasta 2 veces con un intervalo de espera de 30 segundos entre intentos, antes de marcar el Pipeline_Run como fallido.
4. IF un Pipeline_Run es marcado como fallido, THEN THE Scheduler SHALL enviar una notificación de fallo al canal configurado que incluya el nombre de la tarea fallida y el número de reintentos realizados.
5. IF un Pipeline_Run está marcado como fallido, THEN THE Scheduler SHALL retener el próximo Pipeline_Run programado hasta que el operador realice una acción explícita de reconocimiento, o hasta que hayan transcurrido 60 minutos desde el fallo, lo que ocurra primero.
6. WHILE el Scheduler está en ejecución, THE Scheduler SHALL mantener un historial de los últimos 30 Pipeline_Runs (incluyendo ejecuciones manuales) con estado (éxito/fallo), hora de inicio y duración en segundos; WHEN se registra la entrada número 31, THE Scheduler SHALL eliminar el registro más antiguo.
7. THE Scheduler SHALL permitir disparar un Pipeline_Run manualmente sin modificar la hora programada para el siguiente Pipeline_Run automático.

---

### Requirement 5: Visualización con Streamlit (Dashboard)

**User Story:** Como usuario final, quiero un dashboard Streamlit conectado a DuckDB que muestre gráficos de temperatura actualizados automáticamente, para monitorizar las condiciones climáticas urbanas en tiempo real.

#### Acceptance Criteria

1. WHEN el Dashboard es iniciado, THE Dashboard SHALL conectarse al DuckDB_File configurado y cargar los datos de la Gold_Layer en menos de 5 segundos, sin requerir credenciales adicionales.
2. WHEN el Dashboard es iniciado, THE Dashboard SHALL mostrar al menos los siguientes elementos: (a) serie de tiempo de temperatura por ciudad, (b) temperatura promedio por hora del día para el período seleccionado, y (c) tabla de los últimos 10 registros ingestados ordenados de forma descendente por fecha de ingestión.
3. WHEN el usuario selecciona un rango de fechas en el filtro del Dashboard, THE Dashboard SHALL actualizar todos los gráficos para reflejar únicamente los datos del rango seleccionado en menos de 3 segundos; el rango de fechas por defecto SHALL ser los últimos 7 días con datos disponibles.
4. WHILE el Dashboard está en ejecución, THE Dashboard SHALL re-ejecutar las consultas a la Gold_Layer y re-renderizar todos los gráficos visibles cada 60 segundos sin requerir intervención del usuario.
5. IF la Gold_Layer no contiene datos para el rango de fechas seleccionado, THEN THE Dashboard SHALL mostrar un mensaje informativo indicando que no hay datos disponibles para ese período, en lugar de un gráfico vacío sin contexto.
6. IF el DuckDB_File no es accesible al iniciar el Dashboard, THEN THE Dashboard SHALL mostrar un mensaje de error que indique la ruta configurada y la causa del fallo, sin lanzar una excepción no controlada.
7. THE Dashboard SHALL ser ejecutable con el comando `streamlit run dashboard/app.py` desde la raíz del proyecto sin configuración adicional más allá de la variable de entorno `DUCKDB_PATH`.

---

### Requirement 6: Configuración y portabilidad del proyecto

**User Story:** Como desarrollador, quiero que el proyecto sea configurable mediante variables de entorno y reproducible en cualquier máquina local, para facilitar el despliegue y la colaboración.

#### Acceptance Criteria

1. THE Pipeline_Run SHALL leer todos los parámetros de configuración (ruta del DuckDB_File, clave de la API, ciudades a monitorizar, URL base de la API) exclusivamente desde variables de entorno o desde un archivo `.env` cargado al inicio.
2. THE Extractor SHALL soportar la configuración de una lista de entre 1 y 50 ciudades a monitorizar mediante la variable de entorno `CITIES` con valores separados por coma (p. ej., `CITIES=Madrid,Berlin,Buenos Aires`).
3. THE dbt_Model SHALL referenciar la Bronze_Layer únicamente a través del alias de fuente (`source('bronze', 'raw_weather')`) definido en el archivo `sources.yml` de dbt, sin rutas absolutas ni relativas codificadas en los modelos SQL.
4. THE Pipeline_Run SHALL incluir un archivo `requirements.txt` o `pyproject.toml` con versiones exactas y fijadas de todas las dependencias Python del proyecto.
5. IF el archivo `.env` está presente en la raíz del proyecto, THEN THE Pipeline_Run SHALL cargarlo automáticamente al inicio sin requerir comandos adicionales del usuario.
6. IF alguna variable de entorno requerida (`WEATHER_API_KEY`, `DUCKDB_PATH`, `CITIES`) está ausente o vacía al inicio del Pipeline_Run, THEN THE Pipeline_Run SHALL abortar la ejecución inmediatamente y registrar un mensaje de error que identifique la variable faltante, sin ejecutar ninguna tarea del pipeline.

---

### Requirement 7: Calidad de datos y logging

**User Story:** Como ingeniero de datos, quiero que el sistema registre errores y valide la calidad de los datos en cada capa, para detectar y corregir problemas rápidamente.

#### Acceptance Criteria

1. THE Extractor SHALL validar que cada Raw_Record contenga al menos los campos `temperature`, `city` y `timestamp` antes de insertarlo en la Bronze_Layer; IF todos los campos están presentes, THEN THE Extractor SHALL insertar el registro en la Bronze_Layer.
2. IF alguno de los campos requeridos (`temperature`, `city`, `timestamp`) está ausente en un Raw_Record, THEN THE Extractor SHALL registrar en el log de errores una entrada que incluya el timestamp del intento, los nombres de los campos faltantes y una referencia al registro rechazado, y SHALL omitir su inserción.
3. THE dbt_Model SHALL incluir pruebas `dbt test` de tipo `not_null` sobre las columnas `city`, `timestamp_medicion` y `temperature_celsius` en la Gold_Layer.
4. THE dbt_Model SHALL incluir una prueba `dbt test` que verifique que los valores de `temperature_celsius` estén en el rango [-90, 60] grados Celsius.
5. WHEN se ejecuta un Pipeline_Run, THE Extractor SHALL escribir en el archivo de log una entrada por ejecución que incluya: timestamp de inicio, cantidad de registros extraídos, cantidad de registros insertados correctamente y cantidad de registros rechazados.
6. THE Pipeline_Run SHALL producir logs con nivel de severidad diferenciado: INFO para inicio/fin de Pipeline_Run e inserciones exitosas, WARNING para registros rechazados por validación y reintentos de API, y ERROR para fallos de transacción, timeouts agotados y variables de entorno faltantes; los logs SHALL escribirse simultáneamente a consola y a un archivo de log rotativo diario con retención de al menos 7 días.
