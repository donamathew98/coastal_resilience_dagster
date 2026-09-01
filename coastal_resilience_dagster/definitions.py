from dagster import Definitions
from .jobs.coastal_pipeline import coastal_resilience_pipeline
from .resources.db_resources import postgres_resource, mongo_resource

defs = Definitions(
    jobs=[coastal_resilience_pipeline],
    resources={
        "postgres_resource": postgres_resource,
        "mongo_resource": mongo_resource,
    }
)
