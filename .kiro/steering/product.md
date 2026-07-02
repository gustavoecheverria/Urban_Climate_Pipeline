# Urban Climate Pipeline — Product

## Descripción
Pipeline local end-to-end que extrae datos meteorológicos en tiempo real desde la API pública OpenWeatherMap, los almacena en DuckDB, los transforma con dbt Core y los visualiza en un dashboard Streamlit con actualización automática cada 60 segundos.

## Flujo de datos
```
[ OpenWeatherMap API ] → [ Extractor Python ] → [ DuckDB: Bronze Layer ]
                                                          ↓
                                                    [ dbt Core (SQL) ]
                                                          ↓
                                         [ DuckDB: Gold Layer ] → [ Dashboard Streamlit ]
```

## Casos de uso principales
- Monitoreo de condiciones climáticas de múltiples ciudades configurables (1–50).
- Análisis histórico de temperatura por ciudad e intervalo horario.
- Detección y alerta de fallos en la extracción mediante logging estructurado.

## Ciudades y configuración
Las ciudades a monitorear se definen vía la variable de entorno `CITIES` (separadas por coma). Todos los parámetros se leen desde variables de entorno o archivo `.env`.
