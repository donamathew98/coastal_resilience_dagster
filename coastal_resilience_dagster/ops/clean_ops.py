# coastal_resilience_dagster/ops/clean_ops.py

from dagster import op
import pandas as pd
from datetime import datetime, timedelta


def _cut_last_3_years(df: pd.DataFrame, time_col: str) -> pd.DataFrame:
    """Keep only last 3 years based on a datetime column."""
    df[time_col] = pd.to_datetime(df[time_col], errors="coerce", utc=True)
    cutoff = datetime.utcnow() - timedelta(days=365 * 3)
    return df[df[time_col] >= cutoff].copy()



@op
def clean_tidal(context, df_raw: pd.DataFrame):
    if df_raw.empty:
        context.log.warning("No tidal data to clean")
        return df_raw

    df = df_raw.drop(columns=["_id"], errors="ignore")

    df["Water_Level_LAT"] = pd.to_numeric(df["Water_Level_LAT"], errors="coerce")
    df = _cut_last_3_years(df, "time")

    if "station_id" in df.columns:
        df = df[df["station_id"] == "Dublin Port"]

    df = df.dropna(subset=["Water_Level_LAT"])
    context.log.info(f"Clean tidal rows: {len(df)}")
    return df



@op
def clean_wave(context, df_raw: pd.DataFrame):
    if df_raw.empty:
        context.log.warning("No wave data to clean")
        return df_raw

    df = df_raw.drop(columns=["_id"], errors="ignore")

    num_cols = [
        "SignificantWaveHeight",
        "EnergyPeriod",
        "MeanWavePeriod_Tm01",
        "MeanWavePeriod_Tm02",
        "PeakPeriod",
    ]
    for col in num_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    df = _cut_last_3_years(df, "time")
    df = df.dropna(subset=["SignificantWaveHeight"])
    context.log.info(f"Clean wave rows: {len(df)}")
    return df


@op
def clean_weather(context, df_raw: pd.DataFrame):
    if df_raw.empty:
        context.log.warning("No weather data to clean")
        return df_raw

    df = df_raw.drop(columns=["_id"], errors="ignore")

    if "date" not in df.columns:
        raise Exception(
            f"weather_raw has no 'date' column – got: {list(df.columns)}"
        )

    
    df["date"] = pd.to_datetime(df["date"], errors="coerce", utc=True)

    
    df = df.rename(columns={"date": "time"})

    df = df.dropna(subset=["time"])

    
    df = _cut_last_3_years(df, "time")

    context.log.info(f"Clean weather rows: {len(df)}; columns: {list(df.columns)}")
    return df
