"""
OpenLineage transport that posts supported events to AWS Glue lineage.

Shaped like the upstream ``openlineage.client.transport.amazon_datazone`` transport.

This module relies only on the public Glue model in the installed AWS SDK. It
fails open when setup or publishing fails.

Configuration keys (all optional):

- ``region``: AWS region of the Glue endpoint. Defaults to the environment's region.
- ``max_attempts``: Total attempts per event, 1 to 10. Defaults to 3.
- ``connect_timeout``: Connect timeout in seconds, 1 to 60. Defaults to 5.
- ``read_timeout``: Read timeout in seconds, 1 to 60. Defaults to 10.
"""

from __future__ import annotations

# Python imports
import logging
import os
import threading
import time
from dataclasses import dataclass
from typing import Any

# 3rd-party imports
from openlineage.client import event_v2
from openlineage.client.run import DatasetEvent, RunEvent
from openlineage.client.serde import Serde
from openlineage.client.transport.transport import Config, Transport

# Our imports
from mwaa.lineage import CHECK_PUBLIC_GLUE_LINEAGE_MODEL

logger = logging.getLogger(__name__)

_OPERATION_NAME = "PostLineageEvent"
_USER_AGENT_EXTRA = "MWAA-OpenLineage"
_DEFAULT_MAX_ATTEMPTS = 3
_DEFAULT_CONNECT_TIMEOUT_SECONDS = 5
_DEFAULT_READ_TIMEOUT_SECONDS = 10
# Inclusive (minimum, maximum) for each customer-tunable integer setting.
_INT_SETTING_BOUNDS = {
    "max_attempts": (1, 10),
    "connect_timeout": (1, 60),
    "read_timeout": (1, 60),
}
# After a permission denial, wait this long before trying Glue again, so a
# customer who adds the IAM grant later recovers without a restart.
_PERMISSION_COOLDOWN_SECONDS = 300
_PERMISSION_ERROR_CODES = frozenset(
    {
        "AccessDenied",
        "AccessDeniedException",
        "Unauthorized",
        "UnauthorizedException",
    }
)


class _UnsupportedGlueLineageOperation(RuntimeError):
    """The installed public Glue model lacks the lineage operation."""


def _bounded_int(params: dict[str, Any], key: str, default: int) -> int:
    """Return one bounded integer setting, or ``default`` when invalid."""
    if key not in params:
        return default
    minimum, maximum = _INT_SETTING_BOUNDS[key]
    try:
        value = int(params[key])
    except (TypeError, ValueError):
        value = None
    if value is None or not minimum <= value <= maximum:
        logger.warning(
            "Ignoring invalid Glue transport setting %s; expected %d to %d",
            key,
            minimum,
            maximum,
        )
        return default
    return value


@dataclass
class GlueApiConfig(Config):
    """Configuration of :class:`GlueApiTransport`."""

    region: str | None = None
    max_attempts: int = _DEFAULT_MAX_ATTEMPTS
    connect_timeout: int = _DEFAULT_CONNECT_TIMEOUT_SECONDS
    read_timeout: int = _DEFAULT_READ_TIMEOUT_SECONDS

    @classmethod
    def from_dict(cls, params: dict[str, Any]) -> "GlueApiConfig":
        """Build the config without accepting unsupported network overrides."""
        unsupported = set(params) - {"type", "region", *_INT_SETTING_BOUNDS}
        if unsupported:
            keys = ", ".join(sorted(unsupported))
            logger.warning("Ignoring unsupported Glue transport settings: %s", keys)
        return cls(
            region=params.get("region"),
            max_attempts=_bounded_int(params, "max_attempts", _DEFAULT_MAX_ATTEMPTS),
            connect_timeout=_bounded_int(
                params, "connect_timeout", _DEFAULT_CONNECT_TIMEOUT_SECONDS
            ),
            read_timeout=_bounded_int(
                params, "read_timeout", _DEFAULT_READ_TIMEOUT_SECONDS
            ),
        )


class GlueApiTransport(Transport):
    """Post OpenLineage RunEvents and DatasetEvents to AWS Glue."""

    kind = "amazon_glue_api"
    config_class = GlueApiConfig

    def __init__(self, config: GlueApiConfig) -> None:
        """Create the transport without making an AWS call."""
        self.config = config
        self._client = None
        self._client_lock = threading.Lock()
        self._pid = os.getpid()
        self._disabled_reason: str | None = None
        self._cooldown_until = 0.0

    def emit(self, event: Any) -> None:
        """
        Post one event to Glue.

        JobEvents and unknown event types are skipped. Every setup, serialization,
        and publish failure drops the event without affecting customer workloads.
        A permission failure pauses publishes for a cooldown, then retries.
        """
        if not isinstance(
            event,
            (RunEvent, DatasetEvent, event_v2.RunEvent, event_v2.DatasetEvent),
        ):
            logger.warning(
                "Glue lineage does not accept %s; skipping event",
                type(event).__name__,
            )
            return
        self._reset_after_fork()
        if self._disabled_reason is not None or self._in_cooldown():
            return

        try:
            payload = Serde.to_json(event)
        except Exception as error:
            logger.warning(
                "Glue lineage serialization failed (%s); dropping event",
                type(error).__name__,
            )
            return

        client = self._get_client()
        if client is None:
            return

        try:
            # Public Glue API: one required string member, ``Event``.
            client.post_lineage_event(Event=payload)
        except Exception as error:
            error_code = _error_code(error)
            if error_code in _PERMISSION_ERROR_CODES:
                self._cooldown_until = time.monotonic() + _PERMISSION_COOLDOWN_SECONDS
                logger.warning(
                    "Glue lineage publish was denied (%s); "
                    "pausing publishes for %d seconds",
                    error_code,
                    _PERMISSION_COOLDOWN_SECONDS,
                )
            else:
                logger.warning(
                    "Glue lineage publish failed (%s); dropping event",
                    error_code,
                )

    def close(self, timeout: float = -1) -> bool:
        """Close the Glue client when one was created."""
        if timeout >= 0:
            logger.debug("GlueApiTransport does not support a close timeout")
        self._reset_after_fork()
        with self._client_lock:
            client = self._client
            self._client = None
            # Closing is final: a later emit must not build a new client.
            if self._disabled_reason is None:
                self._disabled_reason = "closed"
        if client is not None:
            try:
                client.close()
            except Exception as error:
                logger.warning(
                    "Glue lineage client close failed (%s)",
                    type(error).__name__,
                )
        return True

    def _in_cooldown(self) -> bool:
        """Return whether a recent permission denial is still pausing publishes."""
        return time.monotonic() < self._cooldown_until

    def _reset_after_fork(self) -> None:
        """
        Drop state a forked child must not share with its parent.

        A boto client holds pooled sockets, and a lock may have been held by
        another parent thread at fork time. The child builds its own of both. The
        parent's client is dropped, not closed, so the parent's sockets stay open.
        """
        pid = os.getpid()
        if pid == self._pid:
            return
        self._pid = pid
        self._client = None
        self._client_lock = threading.Lock()

    def _get_client(self):
        """Create the Glue client lazily, returning ``None`` on failure."""
        if self._disabled_reason is not None:
            return None
        if self._client is not None:
            return self._client
        with self._client_lock:
            if self._disabled_reason is not None:
                return None
            if self._client is not None:
                return self._client
            try:
                client = _build_client(self.config)
            except _UnsupportedGlueLineageOperation:
                self._disabled_reason = "unsupported_sdk"
                logger.warning(
                    "The installed AWS SDK lacks Glue lineage support; "
                    "disabling publishes for this process"
                )
                return None
            except Exception as error:
                logger.warning(
                    "Glue lineage client setup failed (%s); dropping event",
                    type(error).__name__,
                )
                return None
            self._client = client
            logger.debug(
                "Constructed Glue OpenLineage transport (region=%s)",
                getattr(getattr(client, "meta", None), "region_name", None),
            )
            return client


def _client_kwargs(config: GlueApiConfig) -> dict[str, Any]:
    from botocore.config import Config as BotoConfig

    # This marker identifies MWAA lineage calls in AWS service telemetry.
    # Short timeouts keep a slow Glue endpoint from holding a provider worker.
    boto_config = BotoConfig(
        retries={"mode": "standard", "max_attempts": config.max_attempts},
        connect_timeout=config.connect_timeout,
        read_timeout=config.read_timeout,
        user_agent_extra=_USER_AGENT_EXTRA,
    )
    kwargs: dict[str, Any] = {"config": boto_config}
    if config.region:
        kwargs["region_name"] = config.region
    return kwargs


def _error_code(error: Exception) -> str:
    """Return a safe SDK error code without logging its message or request data."""
    response = getattr(error, "response", None)
    if isinstance(response, dict):
        error_details = response.get("Error")
        if isinstance(error_details, dict):
            code = error_details.get("Code")
            if isinstance(code, str) and code:
                return code
    return type(error).__name__


def _build_client(config: GlueApiConfig):
    """Return a public Glue client that exposes ``post_lineage_event``."""
    import boto3

    client = boto3.Session().client("glue", **_client_kwargs(config))
    # TODO(glue-lineage-ga): Remove this check once PostLineageEvent is in
    # public botocore. See CHECK_PUBLIC_GLUE_LINEAGE_MODEL.
    if (
        CHECK_PUBLIC_GLUE_LINEAGE_MODEL
        and _OPERATION_NAME not in client.meta.service_model.operation_names
    ):
        try:
            client.close()
        except Exception:
            pass
        raise _UnsupportedGlueLineageOperation
    return client
