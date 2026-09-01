from dagster import op
import pandas as pd


# ----------------------------------------------------------
# SAVE CLEAN TABLES TO POSTGRES
# ----------------------------------------------------------

@op(required_resource_keys={"postgres_resource"})
def store_tidal_clean_sql(context, df: pd.DataFrame):
    engine = context.resources.postgres_resource
    df.to_sql("tidal_clean", engine, if_exists="replace", index=False)
    context.log.info(f"Saved tidal_clean ({len(df)} rows) to PostgreSQL")
    return "tidal_clean"


@op(required_resource_keys={"postgres_resource"})
def store_wave_clean_sql(context, df: pd.DataFrame):
    engine = context.resources.postgres_resource
    df.to_sql("wave_clean", engine, if_exists="replace", index=False)
    context.log.info(f"Saved wave_clean ({len(df)} rows) to PostgreSQL")
    return "wave_clean"


@op(required_resource_keys={"postgres_resource"})
def store_weather_clean_sql(context, df: pd.DataFrame):
    engine = context.resources.postgres_resource
    df.to_sql("weather_clean", engine, if_exists="replace", index=False)
    context.log.info(f"Saved weather_clean ({len(df)} rows) to PostgreSQL")
    return "weather_clean"


# ----------------------------------------------------------
# BUILD INTEGRATED TABLE (TIME-SYNCHRONIZED)
# ----------------------------------------------------------


@op(required_resource_keys={"postgres_resource"})
def build_integrated_table(context):
    engine = context.resources.postgres_resource

    tidal = pd.read_sql("SELECT * FROM tidal_clean", engine)
    wave = pd.read_sql("SELECT * FROM wave_clean", engine)
    weather = pd.read_sql("SELECT * FROM weather_clean", engine)

    # Ensure each DF has a 'time' column; if only 'date' exists, convert it
    for name, df in [("tidal", tidal), ("wave", wave), ("weather", weather)]:
        if "time" not in df.columns:
            if "date" in df.columns:
                context.log.warning(
                    f"{name}_clean has 'date' but no 'time'; "
                    "creating 'time' from 'date' in-memory."
                )
                df["time"] = pd.to_datetime(df["date"], errors="coerce", utc=True)
            else:
                raise Exception(
                    f"{name}_clean has neither 'time' nor 'date' – got: {list(df.columns)}"
                )

        # Normalise times: parse, drop bad, make naive, floor to hour
        df["time"] = pd.to_datetime(df["time"], errors="coerce", utc=True)
        df.dropna(subset=["time"], inplace=True)
        df["time"] = df["time"].dt.tz_convert(None).dt.floor("H")

    # Inner joins → keep only timestamps where all three datasets overlap
    merged = (
        tidal
        .merge(wave, on="time", how="inner", suffixes=("_tide", "_wave"))
        .merge(weather, on="time", how="inner", suffixes=("", "_wx"))
    )

    merged.to_sql("coastal_integrated", engine, if_exists="replace", index=False)
    context.log.info(
        f"Saved coastal_integrated ({len(merged)} rows) to PostgreSQL. "
        f"Columns: {list(merged.columns)}"
    )
    return len(merged)