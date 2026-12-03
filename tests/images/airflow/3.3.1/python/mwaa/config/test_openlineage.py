"""Tests for MWAA's safe OpenLineage default configuration."""

# Python imports
import json
import logging

# 3rd-party imports
import pytest

# Our imports
from mwaa.config import openlineage

_REAL_GLUE_LINEAGE_API_AVAILABLE = openlineage._glue_lineage_api_available


@pytest.fixture(autouse=True)
def _public_glue_lineage_api(monkeypatch):
    monkeypatch.setattr(openlineage, "_glue_lineage_api_available", lambda: True)


def _get_config(
    *,
    flag="true",
    command="worker",
    environ=None,
    startup=None,
    user=None,
):
    user_config = {openlineage.ENABLE_GLUE_LINEAGE_ENV: flag}
    if user:
        user_config.update(user)
    return openlineage.get_default_openlineage_config(
        command=command,
        environ=environ or {},
        startup_script_environ=startup or {},
        user_airflow_config=user_config,
    )


def test_adds_default_transport_when_enabled():
    """Add the MWAA transport when the master switch is on."""
    assert (
        openlineage.ENABLE_GLUE_LINEAGE_ENV
        == "AIRFLOW__MWAA__ENABLE_GLUE_LINEAGE_TRANSPORT"
    )
    result = _get_config(flag=" TRUE ")
    transport = json.loads(result[openlineage.OPENLINEAGE_TRANSPORT_ENV])
    assert transport == {
        "type": "mwaa.lineage.run_context_transport.AwsRunContextTransport",
        "transport": {"type": "mwaa.lineage.glue_transport.GlueApiTransport"},
    }


@pytest.mark.parametrize("flag", ["", "false", "1", "t", "yes", "invalid"])
def test_does_not_add_default_when_switch_is_not_true(flag):
    """Only ``true`` turns the switch on."""
    assert _get_config(flag=flag) == {}


def test_switch_unset_leaves_default_off():
    """Keep the default off when the customer does not set the switch."""
    assert (
        openlineage.get_default_openlineage_config(
            command="worker",
            environ={},
            startup_script_environ={},
            user_airflow_config={},
        )
        == {}
    )


@pytest.mark.parametrize(
    "key",
    [
        "USE_OPENLINEAGE",
        "MWAA_ENABLE_GLUE_LINEAGE",
        openlineage.ENABLE_GLUE_LINEAGE_ENV,
    ],
)
def test_container_environment_does_not_enable_default(key):
    """Ignore retired flags and any service-set switch value."""
    result = openlineage.get_default_openlineage_config(
        command="worker",
        environ={key: "true"},
        startup_script_environ={},
        user_airflow_config={},
    )
    assert result == {}


def test_startup_script_can_turn_on_default():
    """Let a startup script variable turn the switch on."""
    result = openlineage.get_default_openlineage_config(
        command="worker",
        environ={},
        startup_script_environ={openlineage.ENABLE_GLUE_LINEAGE_ENV: "true"},
        user_airflow_config={},
    )
    assert openlineage.OPENLINEAGE_TRANSPORT_ENV in result


def test_airflow_configuration_wins_over_startup_script():
    """Apply Airflow configuration over startup script variables."""
    key = openlineage.ENABLE_GLUE_LINEAGE_ENV
    assert _get_config(flag="false", startup={key: "true"}) == {}
    result = _get_config(flag="true", startup={key: "false"})
    assert openlineage.OPENLINEAGE_TRANSPORT_ENV in result


def test_switch_key_is_case_insensitive():
    """Match the switch name regardless of key case."""
    result = openlineage.get_default_openlineage_config(
        command="worker",
        environ={},
        startup_script_environ={},
        user_airflow_config={openlineage.ENABLE_GLUE_LINEAGE_ENV.lower(): "true"},
    )
    assert openlineage.OPENLINEAGE_TRANSPORT_ENV in result


def test_customer_transport_wins_over_enabled_switch():
    """Keep a customer transport even when the customer enables the switch."""
    assert _get_config(user={"AIRFLOW__OPENLINEAGE__TRANSPORT": "{}"}) == {}


def test_does_not_add_default_for_database_migration():
    """Skip lineage setup for database migration."""
    assert _get_config(command="migrate-db") == {}


@pytest.mark.parametrize(
    "source,key",
    [
        ("container", "AIRFLOW__OPENLINEAGE__TRANSPORT"),
        ("container", "AIRFLOW__OPENLINEAGE__CONFIG_CONN_ID"),
        ("container", "AIRFLOW__OPENLINEAGE__CONFIG_PATH"),
        ("startup", "OPENLINEAGE_CONFIG"),
        ("startup", "OPENLINEAGE_URL"),
        ("user", "OPENLINEAGE__TRANSPORT__TYPE"),
        ("user", "airflow__openlineage__transport"),
    ],
)
def test_customer_transport_setting_disables_default(source, key):
    """Never replace a customer-owned OpenLineage transport."""
    environ = {}
    startup = {}
    user = {}
    {"container": environ, "startup": startup, "user": user}[source][key] = ""
    assert _get_config(environ=environ, startup=startup, user=user) == {}


@pytest.mark.parametrize(
    "key",
    [
        "AIRFLOW__OPENLINEAGE__NAMESPACE",
        "AIRFLOW__OPENLINEAGE__SELECTIVE_ENABLE",
        "AIRFLOW__OPENLINEAGE__SPARK_INJECT_PARENT_JOB_INFO",
        "OPENLINEAGE_API_KEY",
        "OPENLINEAGE_DISABLED",
        "OPENLINEAGE_ENDPOINT",
        "OPENLINEAGE_NAMESPACE",
    ],
)
def test_non_transport_setting_merges_with_default(key):
    """Add the MWAA transport beside other customer OpenLineage settings."""
    result = _get_config(startup={key: "customer"})
    assert openlineage.OPENLINEAGE_TRANSPORT_ENV in result


def test_customer_secret_value_is_not_logged(caplog):
    """Never log a customer OpenLineage secret."""
    caplog.set_level(logging.INFO)
    secret = "do-not-log-this"
    result = _get_config(startup={"OPENLINEAGE_API_KEY": secret})
    assert openlineage.OPENLINEAGE_TRANSPORT_ENV in result
    assert secret not in caplog.text


def test_does_not_add_default_when_public_sdk_lacks_operation(monkeypatch):
    """Skip the default when the public Glue SDK lacks lineage."""
    monkeypatch.setattr(openlineage, "_glue_lineage_api_available", lambda: False)
    assert _get_config() == {}


def test_model_check_can_be_turned_off(monkeypatch):
    """Skip the SDK model check once the GA flag is off."""
    import botocore.session

    def no_model(*_args, **_kwargs):
        raise AssertionError("model inspected")

    monkeypatch.setattr(botocore.session.Session, "get_service_model", no_model)
    monkeypatch.setattr(openlineage, "CHECK_PUBLIC_GLUE_LINEAGE_MODEL", False)
    assert _REAL_GLUE_LINEAGE_API_AVAILABLE() is True


def test_model_check_reports_missing_operation(monkeypatch):
    """Report the operation as missing while the GA flag is on."""
    import botocore.session

    monkeypatch.setattr(
        botocore.session.Session,
        "get_service_model",
        lambda *_a, **_k: type("M", (), {"operation_names": ["GetTable"]})(),
    )
    assert _REAL_GLUE_LINEAGE_API_AVAILABLE() is False
