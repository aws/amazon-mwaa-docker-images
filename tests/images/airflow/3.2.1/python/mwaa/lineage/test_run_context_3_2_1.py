"""Tests for mwaa.lineage.run_context_facet and mwaa.lineage.run_context_transport."""

# Python imports
import json
from unittest.mock import MagicMock

# 3rd-party imports
import attr
import pytest

# Project and OpenLineage imports
from mwaa.lineage import run_context_facet as facet_module
from mwaa.lineage import run_context_transport as transport_module
from openlineage.client import event_v2
from openlineage.client.facet_v2 import RunFacet, parent_run
from openlineage.client.serde import Serde
from openlineage.client.transport import get_default_factory
from openlineage.client.transport.transport import Config, Transport

_DAG_RUN_UUID = "01a11ee0-2e4e-7cbd-86f4-767d089fb6cb"
_TASK_RUN_UUID = "01a11ee0-2e4e-7b7c-bf8a-fe0c57d47ba4"
_AIRFLOW_RUN_ID = "manual__2026-10-09T04:16:10+00:00"
_USER = "test-user"
_ACCOUNT = "123456789012"
_ARN = f"arn:aws:sts::{_ACCOUNT}:assumed-role/mwaa-execution-role/AmazonMWAA-airflow"
_ENV_NAME = "test-env"
_ENV_ARN = f"arn:aws:airflow:us-east-1:{_ACCOUNT}:environment/{_ENV_NAME}"


# Shapes of the provider's facets (airflow.providers.openlineage.plugins.facets):
# ``dagRun`` is a DagRunInfo, which is a dict subclass.
@attr.define
class _AirflowDagRunFacet(RunFacet):
    dag: dict
    dagRun: dict


@attr.define
class _AirflowRunFacet(RunFacet):
    dag: dict
    dagRun: dict
    task: dict
    taskInstance: dict
    taskUuid: str


def _dag_run_info():
    return {
        "dag_id": "dag",
        "run_id": _AIRFLOW_RUN_ID,
        "run_type": "manual",
        "triggering_user_name": _USER,
    }


def _event(run_id, facets, job_name):
    return event_v2.RunEvent(
        eventType=event_v2.RunState.START,
        eventTime="2026-10-09T04:16:11+00:00",
        run=event_v2.Run(runId=run_id, facets=facets),
        job=event_v2.Job(namespace="ns", name=job_name),
        producer="https://github.com/apache/airflow/tree/providers-openlineage",
    )


def _dag_run_event():
    facet = _AirflowDagRunFacet(dag={"dag_id": "dag"}, dagRun=_dag_run_info())
    return _event(_DAG_RUN_UUID, {"airflowDagRun": facet}, "dag")


def _task_event():
    airflow = _AirflowRunFacet(
        dag={"dag_id": "dag"},
        dagRun=_dag_run_info(),
        task={},
        taskInstance={"try_number": 1},
        taskUuid=_TASK_RUN_UUID,
    )
    parent = parent_run.ParentRunFacet(
        run=parent_run.Run(runId=_DAG_RUN_UUID),
        job=parent_run.Job(namespace="ns", name="dag"),
    )
    return _event(_TASK_RUN_UUID, {"airflow": airflow, "parent": parent}, "dag.task")


_REAL_CALLER_IDENTITY = facet_module._caller_identity


def test_sts_client_uses_short_timeouts(monkeypatch):
    """Bound STS lookups so a slow endpoint cannot hold a provider worker."""
    captured = {}

    class _Sts:
        def get_caller_identity(self):
            return {"Account": _ACCOUNT, "Arn": _ARN}

    def fake_client(service, **kwargs):
        captured["service"] = service
        captured.update(kwargs)
        return _Sts()

    import boto3

    monkeypatch.setattr(boto3, "client", fake_client)
    _REAL_CALLER_IDENTITY.cache_clear()
    try:
        assert _REAL_CALLER_IDENTITY()["Account"] == _ACCOUNT
    finally:
        _REAL_CALLER_IDENTITY.cache_clear()
    assert captured["service"] == "sts"
    assert captured["config"].connect_timeout == 5
    assert captured["config"].read_timeout == 10


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    facet_module._caller_identity.cache_clear()
    monkeypatch.setattr(
        facet_module, "_caller_identity", lambda: {"Account": _ACCOUNT, "Arn": _ARN}
    )
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("CUSTOMER_ACCOUNT_ID", _ACCOUNT)
    monkeypatch.setenv("AIRFLOW_ENV_NAME", _ENV_NAME)
    monkeypatch.delenv("MWAA_ENVIRONMENT_ARN", raising=False)


# --- facet -----------------------------------------------------------------


def test_facet_is_built_from_environment_and_per_run_fields():
    """Build the AWS run context from safe runtime fields."""
    f = facet_module.build_aws_run_context(platform_run_id="run", submitted_by="user")
    assert f.accountId == _ACCOUNT
    assert f.region == "us-east-1"
    assert f.platform == "MWAA"
    assert f.resourceId == _ENV_ARN
    assert f.platformRunId == "run"
    assert f.identity.executionRole == _ARN
    assert f.identity.submittedBy == "user"


def test_facet_region_falls_back_to_default_region(monkeypatch):
    """Use AWS_DEFAULT_REGION when AWS_REGION is absent."""
    monkeypatch.delenv("AWS_REGION")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "eu-west-1")
    assert facet_module.build_aws_run_context().region == "eu-west-1"


def test_facet_never_raises_when_sts_fails(monkeypatch):
    """Keep emitting lineage when STS lookup fails."""

    def boom():
        raise RuntimeError("no credentials")

    monkeypatch.setattr(facet_module, "_caller_identity", boom)
    f = facet_module.build_aws_run_context(platform_run_id="run")
    assert f.accountId is None
    assert f.identity.executionRole is None
    assert f.region == "us-east-1"
    assert f.platformRunId == "run"


@pytest.mark.parametrize(
    "region,partition",
    [
        ("us-east-1", "aws"),
        ("cn-north-1", "aws-cn"),
        ("us-gov-west-1", "aws-us-gov"),
    ],
)
def test_resource_id_uses_the_region_partition(monkeypatch, region, partition):
    """Build the environment ARN with the partition of its region."""
    monkeypatch.setenv("AWS_REGION", region)
    expected = f"arn:{partition}:airflow:{region}:{_ACCOUNT}:environment/{_ENV_NAME}"
    assert facet_module.build_aws_run_context().resourceId == expected


def test_resource_id_falls_back_to_the_sts_account(monkeypatch):
    """Use the STS account when CUSTOMER_ACCOUNT_ID is not set."""
    monkeypatch.delenv("CUSTOMER_ACCOUNT_ID")
    assert facet_module.build_aws_run_context().resourceId == _ENV_ARN


@pytest.mark.parametrize("missing", ["AIRFLOW_ENV_NAME", "AWS_REGION"])
def test_resource_id_is_omitted_when_a_part_is_missing(monkeypatch, missing):
    """Leave resourceId empty when an ARN part is missing."""
    monkeypatch.delenv(missing)
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)
    assert facet_module.build_aws_run_context().resourceId is None


def test_resource_id_is_omitted_when_partition_lookup_fails(monkeypatch):
    """Leave resourceId empty instead of guessing a partition."""

    def boom(region):
        raise RuntimeError("no partition")

    monkeypatch.setattr(facet_module, "_partition", boom)
    assert facet_module.build_aws_run_context().resourceId is None


# --- enrich ----------------------------------------------------------------


@pytest.mark.parametrize(
    "make_event",
    [_dag_run_event, _task_event],
    ids=["dag_run", "task"],
)
def test_enrich_reads_per_run_fields_from_the_airflow_facet(make_event):
    """Read DAG run details from task and DAG events."""
    f = transport_module.enrich(make_event()).run.facets["aws_runContext"]
    assert f.accountId == _ACCOUNT
    assert f.resourceId == _ENV_ARN
    assert f.platformRunId == _AIRFLOW_RUN_ID
    assert f.identity.executionRole == _ARN
    assert f.identity.submittedBy == _USER


def test_enrich_keeps_existing_facets_and_does_not_mutate_input():
    """Keep prior facets without changing the input event."""
    original = _task_event()
    enriched = transport_module.enrich(original)
    assert set(enriched.run.facets) == {"airflow", "parent", "aws_runContext"}
    assert "aws_runContext" not in original.run.facets
    assert enriched.run.runId == original.run.runId
    assert enriched.job == original.job


def test_enrich_is_idempotent():
    """Do not replace an existing AWS run context."""
    once = transport_module.enrich(_dag_run_event())
    assert transport_module.enrich(once) is once


def test_enrich_without_airflow_facet_still_adds_environment_context():
    """Add environment context when Airflow details are absent."""
    f = transport_module.enrich(_event(_DAG_RUN_UUID, {}, "job")).run.facets[
        "aws_runContext"
    ]
    assert f.accountId == _ACCOUNT
    assert f.platformRunId is None
    assert f.identity.submittedBy is None


def test_enrich_passes_non_run_events_through():
    """Pass unsupported event types through unchanged."""
    job_event = event_v2.JobEvent(
        eventTime="2026-10-09T04:16:11+00:00",
        job=event_v2.Job(namespace="ns", name="j"),
        producer="p",
    )
    assert transport_module.enrich(job_event) is job_event


def test_enrich_never_raises(monkeypatch):
    """Return the original event when enrichment fails."""

    def boom(**_):
        raise RuntimeError("facet build failed")

    monkeypatch.setattr(transport_module, "build_aws_run_context", boom)
    event = _dag_run_event()
    assert transport_module.enrich(event) is event


def test_enriched_event_serializes_with_the_facet():
    """Serialize all required AWS run context fields."""
    payload = json.loads(Serde.to_json(transport_module.enrich(_dag_run_event())))
    facet = payload["run"]["facets"]["aws_runContext"]
    assert facet["_schemaURL"] == (
        "https://raw.githubusercontent.com/aws/amazon-mwaa-docker-images/main/"
        "spec/facets/1-0-0/AwsRunContextRunFacet.json"
        "#/$defs/AwsRunContextRunFacet"
    )
    assert (
        "/amazon-mwaa-docker-images/amazon-mwaa-docker-images/"
        not in facet["_schemaURL"]
    )
    assert facet["_producer"]
    for key in (
        "accountId",
        "region",
        "platform",
        "resourceId",
        "platformRunId",
        "identity",
    ):
        assert key in facet
    assert facet["identity"] == {"executionRole": _ARN, "submittedBy": _USER}


# --- transport -------------------------------------------------------------


class RecordingTransport(Transport):
    """Nested transport stub, built by the factory from its dotted path."""

    kind = "recording"
    config_class = Config

    def __init__(self, config):
        """Record nothing yet."""
        self.emitted = []
        self.closed_with = None

    def emit(self, event):
        """Record the event."""
        self.emitted.append(event)
        return "event-id"

    def close(self, timeout=-1):
        """Record the close timeout."""
        self.closed_with = timeout
        return True


_CONFIG = {
    "type": "mwaa.lineage.run_context_transport.AwsRunContextTransport",
    "transport": {"type": f"{__name__}.RecordingTransport"},
}


def test_transport_builds_nested_transport_and_delegates():
    """Build the nested transport on first emit, then delegate."""
    transport = get_default_factory().create(json.loads(json.dumps(_CONFIG)))
    assert isinstance(transport, transport_module.AwsRunContextTransport)
    assert transport.inner is None
    # The factory must not consume the nested config.
    assert transport.config.transport == _CONFIG["transport"]

    assert transport.emit(_dag_run_event()) == "event-id"
    assert isinstance(transport.inner, RecordingTransport)
    sent = transport.inner.emitted[0]
    assert sent.run.facets["aws_runContext"].platformRunId == _AIRFLOW_RUN_ID

    assert transport.close(5) is True
    assert transport.inner.closed_with == 5


def test_transport_wraps_the_glue_transport(monkeypatch):
    """Build the wrapped Glue transport on first emit."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    from mwaa.lineage import glue_transport
    from mwaa.lineage.glue_transport import GlueApiTransport

    monkeypatch.setattr(glue_transport, "_build_client", lambda _: MagicMock())
    transport = get_default_factory().create(
        {
            "type": "mwaa.lineage.run_context_transport.AwsRunContextTransport",
            "transport": {"type": "mwaa.lineage.glue_transport.GlueApiTransport"},
        }
    )
    assert transport.inner is None
    transport.emit(_dag_run_event())
    assert isinstance(transport.inner, GlueApiTransport)


@pytest.mark.parametrize(
    "params",
    [{}, {"transport": {"region": "us-east-1"}}, {"transport": "invalid"}],
)
def test_invalid_nested_transport_fails_open(params):
    """Drop events when the nested transport config is invalid."""
    config = transport_module.AwsRunContextConfig.from_dict(params)
    transport = transport_module.AwsRunContextTransport(config)
    assert transport.emit(_dag_run_event()) is None
    assert transport.emit(_dag_run_event()) is None
    assert transport.inner is None


def test_nested_transport_emit_failure_fails_open():
    """Drop an event when the nested transport raises."""
    transport = transport_module.AwsRunContextTransport(
        transport_module.AwsRunContextConfig()
    )
    transport.inner = MagicMock()
    transport.inner.emit.side_effect = RuntimeError("publish failed")
    assert transport.emit(_dag_run_event()) is None


def test_nested_transport_close_failure_fails_open():
    """Close safely when the nested transport raises."""
    transport = transport_module.AwsRunContextTransport(
        transport_module.AwsRunContextConfig()
    )
    transport.inner = MagicMock()
    transport.inner.close.side_effect = RuntimeError("close failed")
    assert transport.close() is True


def test_wrapper_replaces_its_lock_after_fork(monkeypatch):
    """Use a fresh lock in a forked child."""
    import os

    transport = transport_module.AwsRunContextTransport(
        transport_module.AwsRunContextConfig.from_dict(
            {"transport": {"type": "console"}}
        )
    )
    parent_lock = transport._inner_lock
    monkeypatch.setattr(os, "getpid", lambda: transport._pid + 1)
    assert transport._get_inner() is not None
    assert transport._inner_lock is not parent_lock
