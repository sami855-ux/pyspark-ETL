from prefect.deployments import Deployment
from prefect.server.schemas.schedules import CronSchedule
from orchestrator import etl_pipeline

# Scheduled Execution Deployment

# This deployment ensures that the ETL pipeline runs automatically at a defined schedule
# without manual intervention.
deployment = Deployment.build_from_flow(
    flow=etl_pipeline,
    name="daily-etl",
    schedule=CronSchedule(cron="0 2 * * *"),  # Runs every day at 2 AM
    work_queue_name="default"
)

# Apply the deployment 
deployment.apply()
