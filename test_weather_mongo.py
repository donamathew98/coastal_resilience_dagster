import pandas as pd
from pymongo import MongoClient

WEATHER_URL = "http://cli.fusio.net/cli/climate_data/webdata/dly532.csv"

def load_weather_raw_to_mongo():
    print("Downloading weather CSV...")
    
    # Skip metadata rows
    df = pd.read_csv(WEATHER_URL, skiprows=24)
    
    print(df.head())
    print("Rows loaded:", len(df))

    # Convert NaN → None
    df = df.where(pd.notnull(df), None)

    client = MongoClient("mongodb://localhost:27017/")
    raw_db = client["coastal_raw"]

    # Insert all rows as JSON documents
    raw_db["weather_raw_csv"].insert_many(df.to_dict(orient="records"))

    print("Weather data inserted into MongoDB!")

load_weather_raw_to_mongo()
