# Foundational Steering Guidelines

## 1. Core Tech Stack
*   **Lenguaje:** Python 3.11+
*   **Base de Datos Analítica:** DuckDB v1.0+
*   **Transformación de Datos:** dbt Core v1.8+
*   **Orquestación:** Apache Airflow v2.10+

## 2. Patrones de Diseño de Arquitectura
*   **Arquitectura de Medallón:** Los datos se segmentan estrictamente en DuckDB mediante tres esquemas lógicos: 
    *   `bronze`: Datos crudos tal como se reciben de las fuentes (estructuras JSON/text).
    *   `silver`: Limpieza, deduplicación, tipado correcto y renombrado.
    *   `gold`: Modelado analítico (Tablas de Hechos y Dimensiones) listo para consumir.
*   **Idempotencia Obligatoria:** Todo pipeline o script debe poder ejecutarse múltiples veces sin duplicar datos ni corromper el histórico.

## 3. Restricciones Críticas
*   ❌ PROHIBIDO el uso de Pandas para transformaciones pesadas. Toda manipulación de volumen se delega nativamente a DuckDB mediante SQL o PySpark.
*   ❌ PROHIBIDO hardcodear credenciales, tokens o rutas locales. Usar el módulo `os` para leer variables de entorno (`.env`).
*   ❌ PROHIBIDO que Kiro modifique código de forma autónoma sin previa aprobación de su plan en la carpeta `specs/`.