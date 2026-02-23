import argparse
import asyncio
import os

from dotenv import load_dotenv
from temporalio.client import Client
from temporalio.exceptions import WorkflowAlreadyStartedError

from shared_objects import ResolveInput, get_client_connect_config
from workflow import OrderProcessingWorkflow

load_dotenv()
TEMPORAL_TASK_QUEUE = os.getenv("TEMPORAL_TASK_QUEUE", "order-processing")

DEFAULT_ITEMS = ["item1", "invalid_item", "item3", "another_invalid_item"]


async def main():
    # Parse CLI arguments for workflow ID and items to process
    parser = argparse.ArgumentParser(description="Run an order processing workflow")
    parser.add_argument("--workflow-id", default="order-ORDER-123", help="Workflow ID")
    parser.add_argument(
        "--items", nargs="+", default=DEFAULT_ITEMS, help="Items to process"
    )
    args = parser.parse_args()

    # Connect to Temporal (uses env vars or CLI profile, see shared_objects.py)
    config = get_client_connect_config()
    print(
        f"Connecting to Temporal at {config.get('target_host')} "
        f"in namespace {config.get('namespace')}"
    )
    client = await Client.connect(**config)

    workflow_id = args.workflow_id
    items = args.items

    # Start the workflow, or re-attach if it's already running with this ID
    try:
        handle = await client.start_workflow(
            OrderProcessingWorkflow.run,
            args=[items],
            id=workflow_id,
            task_queue=TEMPORAL_TASK_QUEUE,
        )
        print(f"Started workflow with ID: {handle.id}")
    except WorkflowAlreadyStartedError:
        handle = client.get_workflow_handle(workflow_id)
        print(f"Workflow already started, got handle for ID: {handle.id}")

    # Block until the workflow has attempted all items (success or failure).
    # After this returns, the error list is fully populated and safe to query.
    print("Len of items to process:", len(items))
    await handle.execute_update(
        OrderProcessingWorkflow.wait_until_all_items_processed,
        len(items),
    )

    # Inspect the workflow's internal state to see what failed
    state = await handle.query(OrderProcessingWorkflow.get_state)
    print(f"Is degraded: {state['is_degraded']}")
    print(f"Errors: {state['errors']}")

    # Prompt the user before resolving errors -- the workflow stays paused
    # in the meantime, so there's no rush
    n_errors = len(state["errors"])
    if n_errors > 0:
        confirm = input(f"Resolve all {n_errors} error(s)? [y/N]: ").strip().lower()
        if confirm not in ("y", "yes"):
            print(
                "Skipped resolution. Workflow is still waiting for errors to be resolved."
            )
            return

    # Send a resolve signal for each error. We always pop index 0 because
    # the list shifts after each removal.
    for i in range(n_errors):
        await handle.signal(
            OrderProcessingWorkflow.resolve_error,
            ResolveInput(
                error_index=0,
                resolution=f"Auto-resolved error #{i + 1}",
            ),
        )

    # Confirm the workflow is no longer degraded after resolution
    state_after = await handle.query(OrderProcessingWorkflow.get_state)
    print(f"After resolution - Is degraded: {state_after['is_degraded']}")
    print(f"After resolution - Errors: {state_after['errors']}")

    # Wait for the workflow to finish and print the final result
    result = await handle.result()
    print("Result:", result)


if __name__ == "__main__":
    asyncio.run(main())
