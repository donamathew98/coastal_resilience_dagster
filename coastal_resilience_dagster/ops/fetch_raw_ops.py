from dagster import op
import pandas as pd
import requests
from datetime import datetime, timedelta

# ---------- Helper for last 3 years ----------
def get_last_3_years_range():
    end = datetime.utcnow()
    start = end - timedelta(days=365 * 3)
    return (
        start.strftime("%Y-%m-%dT00:00:00Z"),
        end.strftime("%Y-%m-%dT23:59:59Z"),
    )

# ---------- TIDAL (JSON, ERDDAP) ----------

@op(required_resource_keys={"mongo_resource"})
def fetch_and_store_tidal_raw(context):
    start, end = get_last_3_years_range()
    base_url = (
        "https://erddap.marine.ie/erddap/tabledap/"
        "IrishNationalTideGaugeNetwork.json?"
    )
    params = (
        "time,station_id,latitude,longitude,Water_Level_LAT"
        f"&time>={start}&time<={end}"
    )
    url = base_url + params
    context.log.info(f"Fetching tidal JSON from {url}")
    resp = requests.get(url, timeout=60)
    resp.raise_for_status()
    data = resp.json()

    rows = data["table"]["rows"]
    cols = data["table"]["columnNames"]
    df = pd.DataFrame(rows, columns=cols)

    # store raw in Mongo
    collection = context.resources.mongo_resource["tidal_raw"]
    collection.delete_many({})  # simple way to avoid duplicates for dev
    if not df.empty:
        collection.insert_many(df.to_dict("records"))

    context.log.info(f"Stored {len(df)} tidal records in Mongo (tidal_raw)")
    return len(df)

@op(required_resource_keys={"mongo_resource"})
def load_tidal_raw_from_mongo(context):
    collection = context.resources.mongo_resource["tidal_raw"]
    docs = list(collection.find({}))
    df = pd.DataFrame(docs)
    context.log.info(f"Loaded {len(df)} tidal rows from Mongo")
    return df


# ---------- WAVE / COASTAL (CSV, ERDDAP) ----------

@op(required_resource_keys={"mongo_resource"})
def fetch_and_store_wave_raw(context):
    start, end = get_last_3_years_range()
    base_url = (
        "https://erddap.marine.ie/erddap/tabledap/"
        "IWaveBNetwork_spectral.csv?"
    )
    params = (
        "buoy_id,station_id,instrument,longitude,latitude,time,"
        "PeakDirection,PeakSpread,SignificantWaveHeight,EnergyPeriod,"
        "MeanWavePeriod_Tm01,MeanWavePeriod_Tm02,PeakPeriod,qcflag,"
        "data_modified,qc_modified"
        f"&time>={start}&time<={end}"
    )
    url = base_url + params
    context.log.info(f"Fetching wave CSV from {url}")
    df = pd.read_csv(url)

    collection = context.resources.mongo_resource["wave_raw"]
    collection.delete_many({})
    if not df.empty:
        collection.insert_many(df.to_dict("records"))

    context.log.info(f"Stored {len(df)} wave rows in Mongo (wave_raw)")
    return len(df)

@op(required_resource_keys={"mongo_resource"})
def load_wave_raw_from_mongo(context):
    collection = context.resources.mongo_resource["wave_raw"]
    docs = list(collection.find({}))
    df = pd.DataFrame(docs)
    context.log.info(f"Loaded {len(df)} wave rows from Mongo")
    return df


# ---------- WEATHER (CSV, Met Éireann) ----------

@op(required_resource_keys={"mongo_resource"})
def fetch_and_store_weather_raw(context):
    # Dublin Airport hourly climate data
    url = "http://cli.fusio.net/cli/climate_data/webdata/hly532.csv"
    context.log.info(f"Fetching weather CSV from {url}")

    # FIX: skip 23 metadata rows
    df = pd.read_csv(url, skiprows=23)

    collection = context.resources.mongo_resource["weather_raw"]
    collection.delete_many({})
    if not df.empty:
        collection.insert_many(df.to_dict("records"))

    context.log.info(f"Stored {len(df)} weather rows in Mongo (weather_raw)")
    return len(df)



@op(required_resource_keys={"mongo_resource"})
def load_weather_raw_from_mongo(context):
    collection = context.resources.mongo_resource["weather_raw"]
    docs = list(collection.find({}))
    df = pd.DataFrame(docs)
    context.log.info(f"Loaded {len(df)} weather rows from Mongo")
    return df
