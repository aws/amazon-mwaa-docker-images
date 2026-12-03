"""
OpenLineage transport that adds ``aws_runContext`` to every RunEvent, then delegates.

The Airflow OpenLineage provider only runs ``custom_run_facets`` for task events, so
DAG-run events cannot be enriched provider-side. This transport wraps the real one
(built from a nested ``transport`` config, the way the built-in ``composite``
transport builds its children) and enriches every event it is handed. Per-run
fields come from the event's own Airflow facet, so DAG-run and task events are
treated alike.
"""

from __future__ import annotations

# Python imports
import copy
import logging
import os
import threading
from collections.abc import Mapping
from typing import Any

# 3rd-party imports
import attr
from openlineage.client import event_v2
from openlineage.client.run import RunEvent
from openlineage.client.transport.transport import Config, Transport

# Our imports
from mwaa.lineage.run_context_facet import FACET_KEY, build_aws_run_context

logger = logging.getLogger(__name__)

# The provider puts the DAG run under ``airflow.dagRun`` on task events and under
# ``airflowDagRun.dagRun`` on DAG-run events.
_AIRFLOW_FACET_KEYS = ("airflow", "airflowDagRun")


@attr.define
class AwsRunContextConfig(Config):
    """Configuration of :class:`AwsRunContextTransport`: the nested transport."""

    transport: dict = attr.field(factory=dict)

    @classmethod
    def from_dict(cls, params: dict[str, Any]) -> "AwsRunContextConfig":
        """Build the config without throwing during Airflow startup."""
        inner = params.get("transport")
        if not isinstance(inner, dict):
            logger.warning(
                "aws_run_context received no valid nested transport; "
                "lineage events will be dropped"
            )
            return cls()
        return cls(transport=copy.deepcopy(inner))


class AwsRunContextTransport(Transport):
    """Enrich each event with ``aws_runContext`` and pass it to the nested transport."""

    kind = "aws_run_context"
    config_class = AwsRunContextConfig

    def __init__(self, config: AwsRunContextConfig) -> None:
        """Create the wrapper without constructing its nested transport."""
        self.config = config
        self.inner: Transport | None = None
        self._inner_lock = threading.Lock()
        self._inner_failed = False
        self._pid = os.getpid()

    def emit(self, event: Any) -> Any:
        """Enrich and emit an event without affecting customer workloads."""
        inner = self._get_inner()
        if inner is None:
            return None
        try:
            return inner.emit(enrich(event))
        except Exception as error:
            logger.warning(
                "Nested OpenLineage transport failed (%s); dropping event",
                type(error).__name__,
            )
            return None

    def close(self, timeout: float = -1) -> bool:
        """Close the nested transport when one was created."""
        if self.inner is None:
            return True
        try:
            return self.inner.close(timeout)
        except Exception as error:
            logger.warning(
                "Nested OpenLineage transport close failed (%s)",
                type(error).__name__,
            )
            return True

    def _get_inner(self) -> Transport | None:
        """Create the nested transport lazily, returning ``None`` on failure."""
        if os.getpid() != self._pid:
            # Another parent thread may have held the lock at fork time. The
            # nested transport resets its own fork-unsafe state.
            self._pid = os.getpid()
            self._inner_lock = threading.Lock()
        if self._inner_failed:
            return None
        if self.inner is not None:
            return self.inner
        with self._inner_lock:
            if self._inner_failed:
                return None
            if self.inner is not None:
                return self.inner
            if "type" not in self.config.transport:
                self._inner_failed = True
                logger.warning(
                    "aws_run_context has no nested transport type; dropping events"
                )
                return None
            try:
                from openlineage.client.transport import get_default_factory

                # The factory pops keys from its input; keep our config intact.
                self.inner = get_default_factory().create(
                    copy.deepcopy(self.config.transport)
                )
            except Exception as error:
                self._inner_failed = True
                logger.warning(
                    "Nested OpenLineage transport setup failed (%s); dropping events",
                    type(error).__name__,
                )
                return None
            return self.inner


def _get(obj: Any, key: str) -> Any:
    if obj is None:
        return None
    if isinstance(obj, Mapping):
        return obj.get(key)
    return getattr(obj, key, None)


def _dag_run(facets: Mapping[str, Any]) -> Any:
    for key in _AIRFLOW_FACET_KEYS:
        dag_run = _get(facets.get(key), "dagRun")
        if dag_run is not None:
            return dag_run
    return None


def enrich(event: Any) -> Any:
    """
    Return ``event`` with ``aws_runContext`` added to its run facets.

    Returns the event unchanged when it is not a RunEvent, already carries the
    facet, or enrichment fails: enrichment must never stop an event from being
    sent. The input event is never mutated.
    """
    if not isinstance(event, (RunEvent, event_v2.RunEvent)):
        return event
    try:
        facets = dict(event.run.facets or {})
        if FACET_KEY in facets:
            return event
        dag_run = _dag_run(facets)
        facets[FACET_KEY] = build_aws_run_context(
            platform_run_id=_get(dag_run, "run_id"),
            # Airflow 3 only; Airflow 2 DAG runs carry no triggering user.
            submitted_by=_get(dag_run, "triggering_user_name"),
        )
        return attr.evolve(event, run=attr.evolve(event.run, facets=facets))
    except Exception as error:
        logger.warning(
            "aws_runContext enrichment skipped (%s)",
            type(error).__name__,
        )
        return event
