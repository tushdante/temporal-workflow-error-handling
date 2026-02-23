import os
from dataclasses import dataclass, field
from typing import List

from temporalio.envconfig import ClientConfigProfile


@dataclass
class WorkflowState:
    """Internal state tracking"""

    errors: List[str] = field(default_factory=list)
    is_degraded: bool = False
    items_processed: int = 0


@dataclass
class ResolveInput:
    error_index: int
    resolution: str


def get_client_connect_config() -> dict:
    """Build Temporal client connection config.

    Uses TEMPORAL_API_KEY + TEMPORAL_NAMESPACE env vars if available,
    otherwise falls back to loading a Temporal CLI config profile.
    """
    api_key = os.getenv("TEMPORAL_API_KEY")
    namespace = os.getenv("TEMPORAL_NAMESPACE")

    # Direct connection via env vars -- TLS is enabled automatically when
    # an API key is provided (required for Temporal Cloud)
    if api_key and namespace:
        return {
            "target_host": f"{namespace}.tmprl.cloud:7233",
            "namespace": namespace,
            "api_key": api_key,
            "tls": True,
        }

    # Fall back to a Temporal CLI config profile (e.g. `temporal env set cloud ...`)
    profile = os.getenv("TEMPORAL_PROFILE", "cloud")
    return dict(ClientConfigProfile.load(profile).to_client_connect_config())
