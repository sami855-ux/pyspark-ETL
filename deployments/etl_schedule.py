# Import Deployment class to create and manage Prefect deployments
from prefect.deployments import Deployment
from prefect.server.schemas.schedules import CronSchedule
# Import the ETL flow you want to deploy and schedule
from orchestrator import etl_pipeline


# -----------------------------
# Create a Scheduled Deployment
# -----------------------------
deployment = Deployment.build_from_flow(
    # The Prefect flow to be deployed
    flow=etl_pipeline,

    # Name of the deployment (appears in Prefect UI)
    name="daily-etl",

    # Schedule: run every day at 2:00 AM
    # Cron format: minute hour day month day-of-week
    schedule=CronSchedule(cron="0 2 * * *"),

    # Work queue where agents will pick up this deployment
    work_queue_name="default"
)

deployment.apply()
