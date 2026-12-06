import dlt
from dlt.sources.helpers import requests

NBP_URL = "https://api.nbp.pl/api/exchangerates/tables/A/last/{days}/?format=json"


@dlt.resource(
    name="nbp_rates",
    write_disposition="merge",      # upsert: re-runs don't create duplicates
    primary_key="effective_date",   # dlt renames effectiveDate -> effective_date
)
def nbp_rates(days: int = 30):
    response = requests.get(NBP_URL.format(days=days))
    response.raise_for_status()
    yield response.json()          # a list of daily tables


def run(days: int = 30):
    pipeline = dlt.pipeline(
        pipeline_name="nbp",
        destination="postgres",
        dataset_name="nbp_raw",     # becomes a Postgres schema
    )
    load_info = pipeline.run(nbp_rates(days))
    print(load_info)
    return load_info


if __name__ == "__main__":
    run()