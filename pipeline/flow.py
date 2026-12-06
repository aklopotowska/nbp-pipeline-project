import subprocess
import sys
from pathlib import Path

from load_nbp import run as run_dlt
from prefect import flow, get_run_logger, task

DBT_DIR = Path(__file__).resolve().parent.parent / "nbp_dbt"


@task(retries=3, retry_delay_seconds=60)
def extract_load(days: int) -> str:
    return str(run_dlt(days))


@task
def transform():
    logger = get_run_logger()
    result = subprocess.run(
        [sys.executable, "-m", "dbt.cli.main", "build",
         "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)],
        capture_output=True,
        text=True,
        check=False,
    )
    logger.info(result.stdout)
    if result.returncode != 0:
        raise RuntimeError("dbt build failed - see log above")


@flow(name="nbp-daily", log_prints=True)
def nbp_pipeline(days: int = 30):
    extract_load(days)
    transform()


if __name__ == "__main__":
    nbp_pipeline.serve(name="nbp-daily", cron="0 13 * * 1-5")