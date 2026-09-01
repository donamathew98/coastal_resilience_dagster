from dagster import resource
from pymongo import MongoClient
from sqlalchemy import create_engine
from dotenv import load_dotenv
import os

load_dotenv()  # loads .env from project root

@resource
def mongo_resource(_):
    uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    db_name = os.getenv("MONGO_DB", "coastal_resilience")
    client = MongoClient(uri)
    return client[db_name]


@resource
def postgres_resource(_):
    uri = os.getenv(
        "POSTGRES_URI",
        "postgresql+psycopg2://user:password@localhost:5432/coastal_resilience",
    )
    engine = create_engine(uri)
    return engine
