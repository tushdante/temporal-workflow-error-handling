import asyncio
import logging
import os

from dotenv import load_dotenv
from temporalio.client import Client
from temporalio.worker import Worker

from activities import process_item
from shared_objects import get_client_connect_config
from workflow import OrderProcessingWorkflow

logging.basicConfig(level=logging.INFO)


load_dotenv()
TEMPORAL_TASK_QUEUE = os.getenv("TEMPORAL_TASK_QUEUE", "order-processing")


async def main():
    # Connect to Temporal (uses env vars or CLI profile, see shared_objects.py)
    config = get_client_connect_config()
    print(
        f"Connecting to Temporal at {config.get('target_host')} in namespace {config.get('namespace')}"
    )
    client = await Client.connect(**config)

    # Register the workflow and activity implementations, then listen
    # for tasks on the configured queue. This runs indefinitely.
    print("Starting worker...")
    worker = Worker(
        client,
        task_queue=TEMPORAL_TASK_QUEUE,
        workflows=[OrderProcessingWorkflow],
        activities=[process_item],
    )

    print(f"Worker started for task queue: {TEMPORAL_TASK_QUEUE}")
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
