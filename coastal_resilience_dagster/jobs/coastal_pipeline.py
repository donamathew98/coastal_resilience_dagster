from dagster import job
from ..ops.coastal_etl_ops import (
    ingest_tidal_raw,
    ingest_wave_raw,
    ingest_weather_raw,
    clean_tidal,
    clean_wave,
    clean_weather,
)
from ..ops.store_processed_ops import (
    store_tidal_clean_sql,
    store_wave_clean_sql,
    store_weather_clean_sql,
    build_integrated_table,
)

@job
def coastal_resilience_pipeline():
    # 1. Fetch raw
    tidal_raw = ingest_tidal_raw()
    wave_raw  = ingest_wave_raw()
    weather_raw = ingest_weather_raw()

    # 2. Clean
    tidal_clean = clean_tidal(tidal_raw)
    wave_clean  = clean_wave(wave_raw)
    weather_clean = clean_weather(weather_raw)

    # 3. Store in PostgreSQL
    tidal_table = store_tidal_clean_sql(tidal_clean)
    wave_table = store_wave_clean_sql(wave_clean)
    weather_table = store_weather_clean_sql(weather_clean)

    # 4. Build integrated analytics table AFTER all are saved
    integrated = build_integrated_table()
