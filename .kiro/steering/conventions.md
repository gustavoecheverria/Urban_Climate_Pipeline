# Code Style and Naming Conventions

## 1. Convenciones de Nombres en dbt (Capa de Modelado)
Kiro debe estructurar y nombrar los modelos en la carpeta `models/` usando los siguientes prefijos mandatorios:
*   `stg_` (Staging - Capa Silver): Transformación uno a uno de la fuente cruda (ej. `stg_api__clima.sql`).
*   `int_` (Intermediate - Capa Silver): Lógica de negocio compleja o joins entre stagings (ej. `int_clima__unificado.sql`).
*   `fct_` (Facts - Capa Gold): Tablas de hechos con métricas e históricos analíticos (ej. `fct_clima_historico_diario.sql`).
*   `dim_` (Dimensions - Capa Gold): Entidades de contexto (ej. `dim_ciudades.sql`).

## 2. Estilo SQL Estricto
*   Palabras clave en MAYÚSCULAS (`SELECT`, `FROM`, `WITH`, `AS`, `WHERE`, `JOIN`, `GROUP BY`).
*   Nombres de columnas y tablas en minúsculas usando `snake_case`.
*   Uso mandatorio de CTEs (*Common Table Expressions*) para modularizar el código. Prohibidas las subconsultas anidadas en el `FROM`.
*   Colocación de comas al inicio de la línea en las selecciones para facilitar el debug.

## 3. Estilo Python
*   Cumplimiento riguroso de la norma **PEP 8**.
*   Tipado explícito (*Type Hinting*) en todos los argumentos y retornos de funciones.
*   Documentación de funciones mediante *Docstrings* triples explicando propósito, argumentos y salidas.