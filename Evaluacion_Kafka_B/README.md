# Evaluación Kafka y Spark Structured Streaming — Abastecimiento Bicing (`Monj3L0k0`)

## Arquitectura y flujo del pipeline
1. **Ingesta (`productor_citybikes.py`):** obtiene datos de estaciones de Bicing y publica eventos JSON en el tópico de Kafka `bicing_abastecimiento_Monj3L0k0`.
2. **Procesamiento (`procesamiento_spark.py`):** consume el tópico con Spark Structured Streaming (`foreachBatch`), aplica esquema explícito y checkpoint, conserva la última observación por `station_id` según `last_reported` y guarda los resultados en `resultados/indicadores.json`.
3. **Visualización (Google Sheets y Looker Studio):** los indicadores del corte se cargaron en Google Sheets y se visualizaron en un informe público de Looker Studio.

## Indicadores del corte (`resultados/indicadores.json`)
- **Fecha de cálculo:** `2026-12-03 19:21:36 UTC`
- **Total de estaciones:** `547`
- **Estaciones con bicicletas:** `471`
- **Estaciones sin bicicletas:** `76`
- **Porcentaje de estaciones sin bicicletas:** `13.89%`

## Tablero en Looker Studio
- [Dashboard Looker Studio — Abastecimiento Bicing (Corte 2026-12-03 19:21:36 UTC)](https://datastudio.google.com/reporting/86fb53c0-1bb0-4327-91ae-5d5d061aeb68)

## Evidencias
- Kafka: `evidencias/kafka.png`
- Spark: `evidencias/spark.png`
