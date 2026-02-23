from temporalio import activity
from temporalio.exceptions import ApplicationError


@activity.defn
async def process_item(item: str) -> str:
    # Simulate activity that might fail
    if "invalid" in item.lower():
        # Explicit ApplicationError with type and non_retryable flag
        raise ApplicationError(
            f"Invalid item: {item}",
            type="InvalidItem",
            non_retryable=True,
        )
    return f"Processed {item}"
