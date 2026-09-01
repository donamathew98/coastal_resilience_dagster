from dagster import op, Out
import pandas as pd
import requests
from pymongo import MongoClient
from sqlalchemy import create_engine, text
import os

MONGO_URI = os.getenv("MONGO_URI")
POSTGRES_URI = os.getenv("POSTGRES_URI")

TIDAL_URL = os.getenv("TIDAL_URL")
WAVE_URL = os.getenv("WAVE_URL")
WEATHER_URL = os.getenv("WEATHER_URL")

# Helper DB connections
def get_mongo():
    return MongoClient(MONGO_URI)

def get_pg():
    return create_engine(POSTGRES_URI)


# ---------------- RAW OPS ---------------- #

@op(out=Out(pd.DataFrame))
def ingest_tidal_raw():
    resp = requests.get(TIDAL_URL)
    data = resp.json()["table"]
    df = pd.DataFrame(data["rows"], columns=data["columnNames"])

    client = get_mongo()
    col = client["coastal_raw"]["tidal_raw_json"]
    col.delete_many({})
    col.insert_many(df.to_dict("records"))

    return df


@op(out=Out(pd.DataFrame))
def ingest_wave_raw():
    df = pd.read_csv(WAVE_URL)
    df = df.dropna(how="all")

    client = get_mongo()
    col = client["coastal_raw"]["wave_raw_csv"]
    col.delete_many({})
    col.insert_many(df.to_dict("records"))

    return df


@op(out=Out(pd.DataFrame))
def ingest_weather_raw():
    df = pd.read_csv(WEATHER_URL, skiprows=24)
    df = df.dropna(how="all")

    client = get_mongo()
    col = client["coastal_raw"]["weather_raw_csv"]
    col.delete_many({})
    col.insert_many(df.to_dict("records"))

    return df


@op(out=Out(pd.DataFrame))
def clean_tidal(tidal_df: pd.DataFrame):
    tidal_df["time"] = pd.to_datetime(tidal_df["time"], errors="coerce")
    tidal_df["Water_Level_LAT"] = pd.to_numeric(tidal_df["Water_Level_LAT"], errors="coerce")
    tidal_df = tidal_df.dropna(subset=["time", "Water_Level_LAT"])
    return tidal_df


@op(out=Out(pd.DataFrame))
def clean_wave(wave_df: pd.DataFrame):
    if "time" in wave_df.columns:
        wave_df["time"] = pd.to_datetime(wave_df["time"], errors="coerce")
    return wave_df.dropna(subset=["time"])


@op(out=Out(pd.DataFrame))
def clean_weather(weather_df: pd.DataFrame):
    weather_df.columns = [c.lower() for c in weather_df.columns]
    if "date" in weather_df.columns:
        weather_df["date"] = pd.to_datetime(weather_df["date"], errors="coerce")
    return weather_df.dropna(subset=["date"])
    


@op
def store_cleaned_data(tidal_clean, wave_clean, weather_clean):
    engine = get_pg()
    tidal_clean.to_sql("tidal_clean", engine, if_exists="replace", index=False)
    wave_clean.to_sql("wave_clean", engine, if_exists="replace", index=False)
    weather_clean.to_sql("weather_clean", engine, if_exists="replace", index=False)
    print("Saved cleaned tables to PostgreSQL.")
