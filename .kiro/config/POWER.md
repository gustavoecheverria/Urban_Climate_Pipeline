# Kiro Powers & MCP Configurations

## 1. Database Power (DuckDB Execution Context)
*   **Herramienta Conectada:** Cliente CLI nativo de DuckDB.
*   **Permiso:** Autorizado para conectarse a archivos `.duckdb` locales en modo desarrollo.
*   **Regla de Operación:** Kiro debe invocar este Power para ejecutar y validar consultas de prueba antes de dar por buena una tarea de dbt o un script de transformación.

## 2. Filesystem & Environment Power
*   **Permiso:** Lectura y escritura dentro del directorio raíz del proyecto actual.
*   **Restricciones:** Prohibido modificar archivos fuera del área de trabajo o alterar logs autogenerados en la carpeta `.kiro/`.