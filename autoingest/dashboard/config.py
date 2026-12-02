import os

from autoingest.resources.database import WorkflowDatabase


def get_db():
    return WorkflowDatabase(
        host=os.environ["WORKFLOW_PG_HOST"],
        port=int(os.environ.get("WORKFLOW_PG_PORT", "5432")),
        username=os.environ["WORKFLOW_PG_USERNAME"],
        password=os.environ["WORKFLOW_PG_PASSWORD"],
        db_name=os.environ["WORKFLOW_PG_DB"],
    )


REFRESH_SECONDS = int(os.environ.get("DASHBOARD_REFRESH", "60"))
MAX_ROWS = int(os.environ.get("DASHBOARD_MAX_ROWS", "500"))

CELERY_BROKER_URL = os.environ.get("CELERY_BROKER_URL", "redis://localhost:6379/0")
CELERY_INSPECT_TIMEOUT = float(os.environ.get("CELERY_INSPECT_TIMEOUT", "1.5"))

EXPECTED_CELERY_WORKERS = [
    {
        "name": "encoder@bk-ci-data4",
        "role": "Encoding",
        "queues": ["encoding"],
        "concurrency": 20,
    },
    {
        "name": "encoder@bk-ci-data10",
        "role": "Encoding",
        "queues": ["encoding"],
        "concurrency": 20,
    },
    {
        "name": "encoder@bk-ci-data11",
        "role": "Encoding",
        "queues": ["encoding"],
        "concurrency": 20,
    },
    {
        "name": "encoder@bk-ci-data12",
        "role": "Encoding",
        "queues": ["encoding"],
        "concurrency": 20,
    },
    {
        "name": "encoder@bk-ci-data13",
        "role": "Encoding",
        "queues": ["encoding"],
        "concurrency": 20,
    },
    {
        "name": "checksum-dedicated@bk-ci-data9",
        "role": "Checksum",
        "queues": ["checksum"],
        "concurrency": 8,
    },
    {
        "name": "flexible@bk-ci-data9",
        "role": "Flexible",
        "queues": ["checksum", "encoding"],
        "concurrency": 12,
    },
    {
        "name": "dagster@bk-ci-data15",
        "role": "Dagster control",
        "queues": ["dagster"],
        "concurrency": None,
    },
]
