import subprocess
from pathlib import Path

from prefect import flow, task, get_run_logger

from load_nbp import run as run_dlt

DBT_DIR = Path(__file__).resolve().parent.parent / "nbp_dbt"


@task(retries=3, retry_delay_seconds=60)
def extract_load(days: int) -> str:
    return str(run_dlt(days))


@task
def transform():
    logger = get_run_logger()
    result = subprocess.run(
        ["dbt", "build", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)],
        capture_output=True,
        text=True,
    )
    logger.info(result.stdout)
    if result.returncode != 0:
        raise RuntimeError("dbt build failed - see log above")


@flow(name="nbp-daily", log_prints=True)
def nbp_pipeline(days: int = 30):
    extract_load(days)
    transform()


if __name__ == "__main__":
    # weekdays at 13:00 UTC, after NBP publishes table A around noon
    nbp_pipeline.serve(name="nbp-daily", cron="0 13 * * 1-5")