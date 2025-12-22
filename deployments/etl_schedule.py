from prefect.deployments import Deployment
from prefect.server.schemas.schedules import CronSchedule
from orchestrator import etl_pipeline

# Scheduled Execution Deployment
deployment = Deployment.build_from_flow(
    flow=etl_pipeline,
    name="daily-etl",
    schedule=CronSchedule(cron="0 2 * * *"),  
    work_queue_name="default"
)

# Apply the deployment 
deployment.apply()
