from dataclasses import asdict
from datetime import timedelta
from typing import List

from temporalio import workflow
from temporalio.common import (
    SearchAttributeKey,
    SearchAttributePair,
    TypedSearchAttributes,
)
from temporalio.exceptions import ActivityError

from activities import process_item
from shared_objects import ResolveInput, WorkflowState

# Search attribute used to flag workflows that need manual review in the Temporal UI
requires_review_key = SearchAttributeKey.for_bool("RequiresReview")


@workflow.defn
class OrderProcessingWorkflow:
    def __init__(self):
        self.state = WorkflowState()

    @workflow.run
    async def run(self, items: List[str]) -> str:
        order_id = workflow.info().workflow_id

        # Initialize search attribute so the workflow is visible in filtered queries
        workflow.upsert_search_attributes(
            TypedSearchAttributes([SearchAttributePair(requires_review_key, False)])
        )

        # Process each item sequentially, recording any failures
        for item in items:
            try:
                await workflow.execute_activity(
                    process_item,
                    args=[item],
                    start_to_close_timeout=timedelta(minutes=5),
                )

            except ActivityError:
                # Track the error internally and mark workflow as degraded
                error_msg = f"Failed to process {item}"
                self.state.errors.append(error_msg)
                self.state.is_degraded = True

                # Make the degraded state externally visible via search attributes
                workflow.upsert_search_attributes(
                    TypedSearchAttributes(
                        [SearchAttributePair(requires_review_key, True)]
                    )
                )

                workflow.logger.error(
                    f"Workflow {order_id} entered degraded state: {error_msg}"
                )

            # Count every item attempt (success or failure) so the
            # wait_until_all_items_processed update knows when we're done
            self.state.items_processed += 1

        # If there were errors, pause and wait for external resolution via signals.
        # The workflow will block here until all errors are cleared or the timeout expires.
        if self.state.errors:
            await workflow.wait_condition(
                lambda: len(self.state.errors) == 0,
                timeout=timedelta(days=7),
            )
            workflow.logger.info(f"Workflow {order_id} resumed from degraded state")

        # All errors resolved (or none occurred) -- clear the review flag and complete
        workflow.upsert_search_attributes(
            TypedSearchAttributes([SearchAttributePair(requires_review_key, False)])
        )

        return (
            f"Order {order_id} completed. Processed {self.state.items_processed} items."
        )

    @workflow.signal
    async def resolve_error(self, resolve_input: ResolveInput):
        """Remove a single error by index. When the last error is resolved,
        the workflow exits degraded state and the wait_condition in run() unblocks."""
        error_index = resolve_input.error_index
        resolution = resolve_input.resolution

        if 0 <= error_index < len(self.state.errors):
            resolved_error = self.state.errors.pop(error_index)
            workflow.logger.info(
                f"Resolved error: {resolved_error}. Resolution: {resolution}"
            )

            if len(self.state.errors) == 0:
                self.state.is_degraded = False

    @workflow.signal
    async def clear_all_errors(self):
        """Bulk-resolve all errors at once and immediately resume the workflow."""
        self.state.errors.clear()
        self.state.is_degraded = False
        workflow.upsert_search_attributes(
            TypedSearchAttributes([SearchAttributePair(requires_review_key, False)])
        )

    @workflow.query
    def get_state(self) -> dict:
        """Return a snapshot of internal state for external inspection."""
        return asdict(self.state)

    @workflow.update
    async def wait_until_all_items_processed(self, total_items: int) -> None:
        """Block the caller until all items have been attempted (success or failure).
        Used by the client to know when it's safe to query for errors."""
        await workflow.wait_condition(lambda: self.state.items_processed >= total_items)
