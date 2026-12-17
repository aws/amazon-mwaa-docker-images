"""Tests for mwaa.lineage.glue_transport."""

# Python imports
import json
import os
from types import SimpleNamespace
from unittest.mock import MagicMock

# 3rd-party imports
import boto3
import pytest
from botocore.exceptions import ClientError

# Project and OpenLineage imports
from mwaa.lineage import glue_transport
from mwaa.lineage.glue_transport import GlueApiConfig, GlueApiTransport
from openlineage.client import event_v2
from openlineage.client.run import Dataset, DatasetEvent, Job, Run, RunEvent, RunState
from openlineage.client.serde import Serde
from openlineage.client.transport import get_default_factory

_RUN_ID = "d2e7c111-8f3c-4f5b-9ebd-cb1d7995082a"


@pytest.fixture(autouse=True)
def _fake_credentials(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-west-2")
    monkeypatch.delenv("AWS_REGION", raising=False)


@pytest.fixture
def glue_client(monkeypatch):
    """Return a public Glue client with the lineage operation."""
    client = MagicMock()
    client.meta = SimpleNamespace(
        service_model=SimpleNamespace(operation_names=["PostLineageEvent"]),
        region_name=None,
        endpoint_url=None,
        config=None,
    )
    session = MagicMock()

    def build_client(service_name, **kwargs):
        assert service_name == "glue"
        region = kwargs.get("region_name") or os.environ["AWS_DEFAULT_REGION"]
        client.meta.region_name = region
        client.meta.endpoint_url = kwargs.get(
            "endpoint_url", f"https://glue.{region}.amazonaws.com"
        )
        client.meta.config = kwargs["config"]
        return client

    session.client.side_effect = build_client
    monkeypatch.setattr(boto3, "Session", lambda: session)
    return client


def _run_event(job_name="dag.task"):
    return RunEvent(
        eventType=RunState.COMPLETE,
        eventTime="2026-10-08T00:00:00Z",
        run=Run(runId=_RUN_ID),
        job=Job(namespace="ns", name=job_name),
        producer="https://example.com",
        schemaURL="https://openlineage.io/spec/2-0-0/OpenLineage.json#/definitions/RunEvent",
    )


def _dataset_event():
    return DatasetEvent(
        eventTime="2026-10-08T00:00:00Z",
        producer="https://example.com",
        schemaURL="https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/DatasetEvent",
        dataset=Dataset(namespace="ns", name="dataset"),
    )


def _transport(**params):
    return GlueApiTransport(GlueApiConfig.from_dict({"region": "us-east-1", **params}))


def test_from_dict_reads_region():
    """Read only the supported region setting."""
    cfg = GlueApiConfig.from_dict({"type": "ignored", "region": "us-east-1"})
    assert cfg.region == "us-east-1"


def test_from_dict_uses_default_retry_settings():
    """Use the MWAA retry and timeout defaults."""
    cfg = GlueApiConfig.from_dict({})
    assert (cfg.max_attempts, cfg.connect_timeout, cfg.read_timeout) == (3, 5, 10)


def test_from_dict_reads_bounded_retry_settings():
    """Let a customer-owned transport tune retries and timeouts."""
    cfg = GlueApiConfig.from_dict(
        {"max_attempts": "5", "connect_timeout": 2, "read_timeout": "30"}
    )
    assert (cfg.max_attempts, cfg.connect_timeout, cfg.read_timeout) == (5, 2, 30)


@pytest.mark.parametrize(
    "key,value",
    [
        ("max_attempts", 0),
        ("max_attempts", 11),
        ("connect_timeout", 61),
        ("read_timeout", "slow"),
        ("read_timeout", None),
    ],
)
def test_from_dict_rejects_out_of_range_retry_settings(key, value, caplog):
    """Fall back to defaults for invalid retry settings."""
    cfg = GlueApiConfig.from_dict({key: value})
    assert getattr(cfg, key) == getattr(GlueApiConfig(), key)
    assert key in caplog.text


def test_retry_settings_reach_the_client(glue_client):
    """Pass tuned retry settings to botocore."""
    transport = GlueApiTransport(
        GlueApiConfig.from_dict(
            {"region": "us-east-1", "max_attempts": 2, "read_timeout": 20}
        )
    )
    transport.emit(_run_event())
    config = transport._client.meta.config
    assert config.retries["max_attempts"] == 2
    assert config.read_timeout == 20


@pytest.mark.parametrize("key", ["endpoint_url", "proxies", "unexpected"])
def test_from_dict_ignores_unsupported_settings(key, caplog):
    """Ignore endpoint, proxy, and unknown settings without logging values."""
    cfg = GlueApiConfig.from_dict({key: "secret-value"})
    assert cfg.region is None
    assert key in caplog.text
    assert "secret-value" not in caplog.text


def test_factory_builds_transport_from_dotted_type(glue_client):
    """Build the transport lazily through the OpenLineage factory."""
    transport = get_default_factory().create(
        json.loads(json.dumps({"type": "mwaa.lineage.glue_transport.GlueApiTransport"}))
    )
    assert isinstance(transport, GlueApiTransport)
    assert transport._client is None


def test_region_defaults_to_environment_region(glue_client):
    """Use the container region when none is configured."""
    transport = GlueApiTransport(GlueApiConfig.from_dict({}))
    transport.emit(_run_event())
    assert transport._client.meta.region_name == "us-west-2"


def test_client_rejects_sdk_without_lineage_operation(glue_client):
    """Disable publishes when the public SDK lacks lineage."""
    glue_client.meta.service_model.operation_names = []
    transport = _transport()
    assert transport.emit(_run_event()) is None
    assert transport.emit(_run_event()) is None
    glue_client.close.assert_called_once_with()
    glue_client.post_lineage_event.assert_not_called()


def test_region_and_user_agent_are_applied(glue_client):
    """Apply the configured region and MWAA user agent."""
    transport = _transport()
    transport.emit(_run_event())
    assert transport._client.meta.region_name == "us-east-1"
    assert transport._client.meta.endpoint_url == "https://glue.us-east-1.amazonaws.com"
    assert "MWAA-OpenLineage" in transport._client.meta.config.user_agent_extra
    assert transport._client.meta.config.connect_timeout == 5
    assert transport._client.meta.config.read_timeout == 10


# The public PostLineageEvent request shape (botocore 1.44.14+, glue 2017-03-31).
_PUBLIC_POST_LINEAGE_EVENT_MODEL = {
    "version": "2.0",
    "metadata": {
        "apiVersion": "2017-03-31",
        "endpointPrefix": "glue",
        "jsonVersion": "1.1",
        "protocol": "json",
        "serviceId": "Glue",
        "signatureVersion": "v4",
        "targetPrefix": "AWSGlue",
        "uid": "glue-2017-03-31",
    },
    "operations": {
        "PostLineageEvent": {
            "name": "PostLineageEvent",
            "http": {"method": "POST", "requestUri": "/"},
            "input": {"shape": "PostLineageEventRequest"},
            "output": {"shape": "PostLineageEventResponse"},
        }
    },
    "shapes": {
        "PostLineageEventRequest": {
            "type": "structure",
            "required": ["Event"],
            "members": {"Event": {"shape": "LineageEvent"}},
        },
        "LineageEvent": {"type": "string", "max": 300000, "min": 1},
        "PostLineageEventResponse": {"type": "structure", "members": {}},
    },
}


def test_emit_call_matches_the_public_api_shape(glue_client):
    """Validate the exact call against the public PostLineageEvent request shape."""
    from botocore.model import ServiceModel
    from botocore.validate import ParamValidator

    transport = _transport()
    transport.emit(_run_event())
    kwargs = glue_client.post_lineage_event.call_args.kwargs
    shape = ServiceModel(_PUBLIC_POST_LINEAGE_EVENT_MODEL).operation_model("PostLineageEvent").input_shape
    report = ParamValidator().validate(kwargs, shape)
    assert not report.has_errors(), report.generate_report()


def test_emit_posts_serialized_event(glue_client):
    """Post the serialized RunEvent without extra API fields."""
    transport = _transport()
    expected = Serde.to_json(_run_event())
    assert transport.emit(_run_event()) is None
    glue_client.post_lineage_event.assert_called_once_with(Event=expected)


@pytest.mark.parametrize(
    "event",
    [
        _dataset_event(),
        event_v2.DatasetEvent(
            eventTime="2026-10-08T00:00:00Z",
            producer="https://example.com",
            dataset=event_v2.StaticDataset(namespace="ns", name="dataset"),
        ),
    ],
)
def test_emit_posts_dataset_events(glue_client, event):
    """Post both supported DatasetEvent models."""
    transport = _transport()
    expected = Serde.to_json(event)
    assert transport.emit(event) is None
    glue_client.post_lineage_event.assert_called_once_with(Event=expected)


def test_emit_skips_job_events(glue_client):
    """Skip JobEvents unsupported by Glue lineage."""
    transport = _transport()
    job_event = event_v2.JobEvent(
        eventTime="2026-10-08T00:00:00Z",
        job=event_v2.Job(namespace="ns", name="j"),
        producer="p",
    )
    assert transport.emit(job_event) is None
    assert transport._client is None
    glue_client.post_lineage_event.assert_not_called()


def _denied():
    return ClientError(
        {
            "Error": {
                "Code": "AccessDeniedException",
                "Message": "do-not-log-this",
            }
        },
        "PostLineageEvent",
    )


def test_permission_error_pauses_then_retries(glue_client, caplog, monkeypatch):
    """Pause publishes after a denial, then retry after the cooldown."""
    now = [1000.0]
    monkeypatch.setattr(glue_transport.time, "monotonic", lambda: now[0])
    transport = _transport()
    glue_client.post_lineage_event.side_effect = [_denied(), None]
    assert transport.emit(_run_event()) is None
    assert transport.emit(_run_event()) is None
    assert glue_client.post_lineage_event.call_count == 1
    assert transport._disabled_reason is None
    assert "AccessDeniedException" in caplog.text
    assert "do-not-log-this" not in caplog.text

    now[0] += glue_transport._PERMISSION_COOLDOWN_SECONDS + 1
    assert transport.emit(_run_event()) is None
    assert glue_client.post_lineage_event.call_count == 2


def test_transient_publish_error_fails_open_and_retries(glue_client, caplog):
    """Drop a transient failure and allow the next event to retry."""
    transport = _transport()
    glue_client.post_lineage_event.side_effect = [
        RuntimeError("do-not-log-this"),
        None,
    ]
    assert transport.emit(_run_event()) is None
    assert transport.emit(_run_event()) is None
    assert glue_client.post_lineage_event.call_count == 2
    assert transport._disabled_reason is None
    assert "do-not-log-this" not in caplog.text


def test_client_setup_error_fails_open_and_retries(glue_client, monkeypatch):
    """Drop one setup failure and retry setup for the next event."""
    build_client = MagicMock(
        side_effect=[RuntimeError("temporary setup failure"), glue_client]
    )
    monkeypatch.setattr(glue_transport, "_build_client", build_client)
    transport = _transport()
    assert transport.emit(_run_event()) is None
    assert transport.emit(_run_event()) is None
    assert build_client.call_count == 2
    glue_client.post_lineage_event.assert_called_once()


def test_serialization_error_fails_open(glue_client, monkeypatch, caplog):
    """Drop an event when serialization fails."""
    monkeypatch.setattr(
        glue_transport.Serde,
        "to_json",
        MagicMock(side_effect=TypeError("do-not-log-this")),
    )
    transport = _transport()
    assert transport.emit(_run_event()) is None
    assert transport._client is None
    assert "TypeError" in caplog.text
    assert "do-not-log-this" not in caplog.text


def test_airflow_adapter_remains_safe_on_permission_error(glue_client):
    """Keep a denied lineage publish from affecting Airflow task execution."""
    from airflow.providers.openlineage.plugins import adapter as adapter_module

    transport = _transport()
    glue_client.post_lineage_event.side_effect = ClientError(
        {"Error": {"Code": "AccessDeniedException", "Message": "denied"}},
        "PostLineageEvent",
    )
    client = SimpleNamespace(transport=transport, emit=transport.emit)
    adapter = adapter_module.OpenLineageAdapter.__new__(
        adapter_module.OpenLineageAdapter
    )
    adapter._client = client
    adapter._redacter = SimpleNamespace(redact=lambda event, max_depth: event)

    assert adapter.emit(_run_event()) == _run_event()


def test_transport_has_no_private_service_model(glue_client):
    """Never install or load a private Glue service model."""
    _transport()
    assert not hasattr(glue_transport, "_MODEL_DIR")


def test_close_closes_the_client(glue_client):
    """Close the public Glue client."""
    transport = _transport()
    transport.emit(_run_event())
    assert transport.close() is True
    glue_client.close.assert_called_once_with()


def test_close_before_first_emit_is_safe(glue_client):
    """Close safely when no Glue client was created."""
    transport = _transport()
    assert transport.close() is True
    glue_client.close.assert_not_called()


def test_child_process_builds_its_own_client(glue_client, monkeypatch):
    """Drop the parent's client and lock after a fork."""
    transport = _transport()
    transport.emit(_run_event())
    parent_client = transport._client
    parent_lock = transport._client_lock
    assert parent_client is not None

    monkeypatch.setattr(glue_transport.os, "getpid", lambda: transport._pid + 1)
    transport._reset_after_fork()
    assert transport._client is None
    assert transport._client_lock is not parent_lock
    parent_client.close.assert_not_called()

    transport.emit(_run_event())
    assert transport._client is not None


def test_model_check_can_be_turned_off(glue_client, monkeypatch):
    """Use the client without a model check once the GA flag is off."""
    glue_client.meta.service_model.operation_names = []
    monkeypatch.setattr(glue_transport, "CHECK_PUBLIC_GLUE_LINEAGE_MODEL", False)
    transport = _transport()
    transport.emit(_run_event())
    glue_client.post_lineage_event.assert_called_once()


def test_emit_after_close_does_not_rebuild_client(glue_client):
    """Treat close as final so a late event cannot leak a new client."""
    transport = _transport()
    transport.emit(_run_event())
    assert transport.close() is True
    glue_client.post_lineage_event.reset_mock()
    assert transport.emit(_run_event()) is None
    glue_client.post_lineage_event.assert_not_called()
    assert transport._client is None
