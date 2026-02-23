# Order Processing Workflow - Error Handling

A Python example using the [Temporal](https://temporal.io) SDK that illustrates three patterns for building resilient workflows:

1. **Internal state tracking** -- A `WorkflowState` dataclass tracks errors, degraded status, and items processed within the workflow.
2. **External visibility via search attributes** -- A `RequiresReview` boolean search attribute is set when the workflow enters a degraded state, making it discoverable through Temporal's visibility APIs.
3. **Explicit wait/signal patterns for resolution** -- When errors occur, the workflow pauses with `wait_condition` until all errors are resolved via signals (`resolve_error` or `clear_all_errors`).

## How it works

The `OrderProcessingWorkflow` processes a list of items sequentially. Each item is sent to the `process_item` activity. If an item fails (e.g. contains "invalid"), the error is recorded in internal state and the workflow continues processing remaining items.

After all items are attempted, if any errors exist the workflow enters a wait state (up to 7 days) for manual resolution. External callers can:

- **Query** `get_state` to inspect errors, degraded status, and items processed
- **Signal** `resolve_error` to resolve a specific error by index
- **Signal** `clear_all_errors` to clear all errors at once
- **Update** `wait_until_all_items_processed` to block until all items have been attempted

Once all errors are resolved, the workflow resumes and completes.

## Project structure

| File | Description |
|------|-------------|
| `workflow.py` | Workflow definition with state, signals, queries, and updates |
| `activities.py` | `process_item` activity that simulates success/failure |
| `shared_objects.py` | Shared dataclasses (`WorkflowState`, `ResolveInput`) and connection helper |
| `worker.py` | Starts a Temporal worker listening on the task queue |
| `client.py` | Starts a workflow, waits for processing, prompts for error resolution |

## Prerequisites

- Python 3.13+
- [uv](https://docs.astral.sh/uv/) package manager
- A Temporal Cloud namespace with a `RequiresReview` boolean search attribute. Create it with:

```bash
temporal operator search-attribute create \
  --namespace <your-namespace> \
  --name RequiresReview \
  --type Bool
```

## Setup

```bash
uv sync
```

Copy the example env file and fill in your values:

```bash
cp .env.example .env
```

### Connecting to Temporal

There are two ways to configure the connection:

**Option 1: Environment variables** -- Set `TEMPORAL_API_KEY` and `TEMPORAL_NAMESPACE` directly in `.env`. TLS is enabled automatically.

```
TEMPORAL_API_KEY=your-api-key
TEMPORAL_NAMESPACE=your-namespace.your-account
```

**Option 2: Temporal CLI config profile** -- If `TEMPORAL_API_KEY` is not set, the app loads a [Temporal CLI config profile](https://docs.temporal.io/cli/env). Set `TEMPORAL_PROFILE` to the profile name (defaults to `cloud`).

```
TEMPORAL_PROFILE=cloud
```

You can also override the task queue in either case:

```
TEMPORAL_TASK_QUEUE=order-processing
```

## Running

Start the worker in one terminal:

```bash
uv run worker.py
```

Run the client in another terminal:

```bash
uv run client.py
```

The client accepts optional arguments:

```bash
uv run client.py --workflow-id my-order-001 --items item1 invalid_item item3
```
