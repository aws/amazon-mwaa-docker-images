"""Tests for airflow configuration module."""

import json
from unittest.mock import patch
import pytest

from .version_guard import assert_loaded_from_airflow_version
from mwaa.config.airflow import (
    _get_essential_airflow_executor_config,
    _get_essential_airflow_core_config,
    _get_opinionated_airflow_core_config,
    _get_opinionated_airflow_api_config,
    get_user_airflow_config,
    _get_essential_airflow_db_config,
    _get_opinionated_airflow_db_config,
    _get_essential_airflow_auth_config,
    _get_essential_airflow_api_auth_config,
    _get_essential_aiflow_execution_api_config,
    _get_essential_airflow_logging_config,
    _get_mwaa_cloudwatch_integration_config,
    _get_essential_airflow_scheduler_config,
    _get_opinionated_airflow_scheduler_config,
    _get_opinionated_airflow_secrets_config,
    _get_opinionated_airflow_usage_data_config,
    _get_essential_airflow_webserver_config,
    _get_essential_airflow_triggerer_config,
    _is_valid_linux_folder_name,
)

# ---------------------------
# Executor Config Tests
# ---------------------------

def test_local_executor_config():
    result = _get_essential_airflow_executor_config("LocalExecutor")
    assert result == {
        "AIRFLOW__CORE__EXECUTOR": "LocalExecutor",
    }

@pytest.mark.parametrize("executor_name, expected_executor", [
    ("LocalExecutor", "LocalExecutor"),
    ("localexecutor", "LocalExecutor"),
    ("CeleryExecutor", "CeleryExecutor"),
    ("celeryexecutor", "CeleryExecutor"),
])
def test_essential_airflow_executor_config(monkeypatch, executor_name, expected_executor):
    if expected_executor == "LocalExecutor":
        result = _get_essential_airflow_executor_config(executor_name)
        assert result == {"AIRFLOW__CORE__EXECUTOR": expected_executor}
    elif expected_executor == "CeleryExecutor":
        monkeypatch.setattr("mwaa.config.airflow.get_sqs_endpoint", lambda: "sqs://endpoint")
        monkeypatch.setattr("mwaa.config.airflow.get_sqs_queue_name", lambda: "test-queue")
        monkeypatch.setattr("mwaa.config.airflow.get_db_connection_string", lambda: "postgresql://db")

        with \
            patch("mwaa.config.sqs.get_sqs_queue_url", return_value="https://sqs.us-east-1.amazonaws.com/123456789/test-queue"), \
            patch("mwaa.config.sqs.get_sqs_queue_name", return_value="test-queue"), \
            patch("mwaa.config.sqs.should_use_ssl", return_value=True), \
            patch("mwaa.config.aws.get_aws_region", return_value="us-east-1"), \
            patch("mwaa.utils.qualified_name", return_value="mocked.transport.Transport"):

            result = _get_essential_airflow_executor_config(executor_name)

        assert result["AIRFLOW__CORE__EXECUTOR"] == expected_executor
        assert result["AIRFLOW__CELERY__BROKER_URL"] == "sqs://endpoint"
        assert result["AIRFLOW__OPERATORS__DEFAULT_QUEUE"] == "test-queue"
        assert result["AIRFLOW__CELERY__RESULT_BACKEND"] == "db+postgresql://db"
        assert result["AIRFLOW__CELERY__WORKER_ENABLE_REMOTE_CONTROL"] == "False"
        assert result["AIRFLOW__CELERY__CELERY_CONFIG_OPTIONS"] == "mwaa.config.celery.MWAA_CELERY_CONFIG"
        # Verify extra_celery_config is set as JSON — it should match the
        # output of get_broker_transport_config() (the shared single source of truth).
        extra_config = json.loads(result["AIRFLOW__CELERY__EXTRA_CELERY_CONFIG"])
        assert "broker_transport" in extra_config
        assert extra_config["broker_transport"] == "mocked.transport.Transport"
        assert extra_config["broker_transport_options"]["visibility_timeout"] == 43200
        assert extra_config["broker_transport_options"]["is_secure"] is True
        assert extra_config["broker_transport_options"]["region"] == "us-east-1"
        assert "test-queue" in extra_config["broker_transport_options"]["predefined_queues"]

@pytest.mark.parametrize("invalid_executor", ["UnknownExecutor", "unknownexecutor"])
def test_invalid_executor(invalid_executor):
    with pytest.raises(ValueError):
        _get_essential_airflow_executor_config(invalid_executor)

# ---------------------------------------------------
# Customer Extra Celery Config Merge Tests
# ---------------------------------------------------

MOCK_BROKER_TRANSPORT_CONFIG = {
    "broker_transport": "mocked.transport.Transport",
    "broker_transport_options": {
        "visibility_timeout": 43200,
        "region": "us-east-1",
    },
}


def _get_celery_executor_config(monkeypatch):
    """Call _get_essential_airflow_executor_config with mocked dependencies."""
    monkeypatch.setattr("mwaa.config.airflow.get_sqs_endpoint", lambda: "sqs://endpoint")
    monkeypatch.setattr("mwaa.config.airflow.get_sqs_queue_name", lambda: "test-queue")
    monkeypatch.setattr("mwaa.config.airflow.get_db_connection_string", lambda: "postgresql://db")

    with patch(
        "mwaa.config.celery.get_broker_transport_config",
        return_value=dict(MOCK_BROKER_TRANSPORT_CONFIG),
    ):
        return _get_essential_airflow_executor_config("CeleryExecutor")


def test_customer_extra_celery_config_is_merged(monkeypatch, env_helper):
    """Customer-provided extra_celery_config keys must survive the merge with
    MWAA's broker transport config (regression test for GitHub issue #571)."""
    env_helper.set({
        "MWAA__CORE__CUSTOM_AIRFLOW_CONFIGS": json.dumps({
            "AIRFLOW__CELERY__EXTRA_CELERY_CONFIG": json.dumps(
                {"worker_max_tasks_per_child": 50}
            )
        })
    })

    result = _get_celery_executor_config(monkeypatch)

    extra_config = json.loads(result["AIRFLOW__CELERY__EXTRA_CELERY_CONFIG"])
    # Customer key survives.
    assert extra_config["worker_max_tasks_per_child"] == 50
    # MWAA broker transport config remains intact.
    assert extra_config["broker_transport"] == "mocked.transport.Transport"
    assert (
        extra_config["broker_transport_options"]
        == MOCK_BROKER_TRANSPORT_CONFIG["broker_transport_options"]
    )


def test_mwaa_broker_config_wins_on_collision(monkeypatch, env_helper):
    """MWAA broker transport keys must win when the customer tries to override
    them, while the customer's non-colliding keys survive."""
    env_helper.set({
        "MWAA__CORE__CUSTOM_AIRFLOW_CONFIGS": json.dumps({
            "AIRFLOW__CELERY__EXTRA_CELERY_CONFIG": json.dumps({
                "broker_transport": "customer.transport.Transport",
                "broker_transport_options": {"visibility_timeout": 1},
                "worker_max_tasks_per_child": 50,
            })
        })
    })

    result = _get_celery_executor_config(monkeypatch)

    extra_config = json.loads(result["AIRFLOW__CELERY__EXTRA_CELERY_CONFIG"])
    # MWAA broker keys win on collision.
    assert extra_config["broker_transport"] == "mocked.transport.Transport"
    assert (
        extra_config["broker_transport_options"]
        == MOCK_BROKER_TRANSPORT_CONFIG["broker_transport_options"]
    )
    # Customer's non-colliding key survives.
    assert extra_config["worker_max_tasks_per_child"] == 50


def test_extra_celery_config_secret_wins_over_env_var(monkeypatch, env_helper):
    """The Airflow config secret takes priority over the raw environment
    variable, consistent with the merge order in setup_environment.py."""
    env_helper.set({
        "AIRFLOW__CELERY__EXTRA_CELERY_CONFIG": json.dumps(
            {"worker_max_tasks_per_child": 10, "worker_prefetch_multiplier": 4}
        ),
        "MWAA__CORE__CUSTOM_AIRFLOW_CONFIGS": json.dumps({
            "AIRFLOW__CELERY__EXTRA_CELERY_CONFIG": json.dumps(
                {"worker_max_tasks_per_child": 50}
            )
        }),
    })

    result = _get_celery_executor_config(monkeypatch)

    extra_config = json.loads(result["AIRFLOW__CELERY__EXTRA_CELERY_CONFIG"])
    # Secret value wins on collision.
    assert extra_config["worker_max_tasks_per_child"] == 50
    # Non-colliding env var key survives.
    assert extra_config["worker_prefetch_multiplier"] == 4


@pytest.mark.parametrize("invalid_value", [
    "{not-valid-json",
    '["not", "an", "object"]',
    '"just a string"',
    "42",
])
def test_invalid_customer_extra_celery_config_ignored(
    monkeypatch, env_helper, invalid_value
):
    """Invalid or non-object JSON values are logged and ignored; the broker
    transport config remains intact."""
    env_helper.set({
        "MWAA__CORE__CUSTOM_AIRFLOW_CONFIGS": json.dumps({
            "AIRFLOW__CELERY__EXTRA_CELERY_CONFIG": invalid_value
        })
    })

    result = _get_celery_executor_config(monkeypatch)

    extra_config = json.loads(result["AIRFLOW__CELERY__EXTRA_CELERY_CONFIG"])
    assert extra_config == MOCK_BROKER_TRANSPORT_CONFIG


def test_no_customer_extra_celery_config(monkeypatch):
    """Without any customer-provided value, extra_celery_config is exactly the
    MWAA broker transport config."""
    result = _get_celery_executor_config(monkeypatch)

    extra_config = json.loads(result["AIRFLOW__CELERY__EXTRA_CELERY_CONFIG"])
    assert extra_config == MOCK_BROKER_TRANSPORT_CONFIG


# ---------------------------
# Core Config Tests
# ---------------------------
def test_core_config_with_api_url_and_fernet(env_helper):
    env_helper.set({
        "MWAA__CORE__FERNET_KEY": json.dumps({"FernetKey": "test-key"}),
        "MWAA__CORE__API_SERVER_URL": "api.example.com"
    })

    result = _get_essential_airflow_core_config()

    assert result["AIRFLOW__CORE__LOAD_EXAMPLES"] == "False"
    assert result["AIRFLOW__CORE__FERNET_KEY"] == "test-key"
    assert result["AIRFLOW__CORE__EXECUTION_API_SERVER_URL"] == \
        "https://api.example.com/execution"
    
def test_core_config_multi_team_defaults_to_false(env_helper):
    """MULTI_TEAM defaults to False when USE_MULTI_TEAM is absent."""
    env_helper.delete(["USE_MULTI_TEAM"])

    result = _get_essential_airflow_core_config()

    assert result["AIRFLOW__CORE__MULTI_TEAM"] == "False"


@pytest.mark.parametrize("enabled_value", ["true", "True", "TRUE", "tRuE"])
def test_core_config_multi_team_enabled(env_helper, enabled_value):
    """MULTI_TEAM is True when the control plane enables the multi-team gate."""
    env_helper.set({"USE_MULTI_TEAM": enabled_value})

    result = _get_essential_airflow_core_config()

    assert result["AIRFLOW__CORE__MULTI_TEAM"] == "True"


@pytest.mark.parametrize(
    "disabled_value", ["false", "False", "FALSE", "", " true", "yes", "1", "0", "None"]
)
def test_core_config_multi_team_disabled_or_malformed(env_helper, disabled_value):
    """Anything other than a case-insensitive "true" keeps MULTI_TEAM explicitly False."""
    env_helper.set({"USE_MULTI_TEAM": disabled_value})

    result = _get_essential_airflow_core_config()

    assert result["AIRFLOW__CORE__MULTI_TEAM"] == "False"


@pytest.mark.parametrize("enabled_value", [None, "false", "true"])
def test_core_config_multi_team_key_always_present(env_helper, enabled_value):
    """
    The key must always be emitted so that essential config keeps overriding any
    customer-supplied core.multi_team in MWAA__CORE__CUSTOM_AIRFLOW_CONFIGS.
    """
    if enabled_value is None:
        env_helper.delete(["USE_MULTI_TEAM"])
    else:
        env_helper.set({"USE_MULTI_TEAM": enabled_value})

    result = _get_essential_airflow_core_config()

    assert "AIRFLOW__CORE__MULTI_TEAM" in result


def test_core_config_invalid_fernet(env_helper):
    env_helper.set({
        "MWAA__CORE__FERNET_KEY": "invalid-json"
    })

    result = _get_essential_airflow_core_config()

    assert "AIRFLOW__CORE__FERNET_KEY" not in result


# ---------------------------------------------
# _is_valid_linux_folder_name Tests
# ---------------------------------------------
@pytest.mark.parametrize("name", [
    "team1",
    "team_a",
    "Team-Name_123",
    "a",
    " leading-space-ok-here",   # spaces are legal on Linux filesystems
    "name with spaces",
    "team.name",                # a dot inside the name is fine
    ".hidden",                  # leading dot (not "." itself) is a valid hidden dir
])
def test_is_valid_linux_folder_name_valid(name):
    assert _is_valid_linux_folder_name(name) is True


@pytest.mark.parametrize("name", [
    "",                 # empty
    ".",                # current-dir reference
    "..",               # parent-dir reference (path traversal)
    "a/b",              # contains path separator
    "/absolute",        # contains path separator
    "team/",            # trailing separator
    "bad\x00name",      # NUL byte
])
def test_is_valid_linux_folder_name_invalid(name):
    assert _is_valid_linux_folder_name(name) is False


# ---------------------------------------------
# Multi-Team DAGS_FOLDER / DAG bundle config Tests
# ---------------------------------------------
def test_dags_folder_default_when_multi_team_disabled(env_helper):
    """Without multi-team, DAGS_FOLDER stays at the plain /usr/local/airflow/dags root."""
    env_helper.delete(["USE_MULTI_TEAM", "TEAM_NAMES"])

    result = _get_essential_airflow_core_config()

    assert result["AIRFLOW__CORE__DAGS_FOLDER"] == "/usr/local/airflow/dags"
    assert "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST" not in result


def test_dags_folder_global_subfolder_when_multi_team_enabled(env_helper):
    """With multi-team enabled, global DAGs move to the global-dags subfolder."""
    env_helper.set({"USE_MULTI_TEAM": "true"})
    env_helper.delete(["TEAM_NAMES"])

    result = _get_essential_airflow_core_config()

    assert result["AIRFLOW__CORE__DAGS_FOLDER"] == "/usr/local/airflow/dags/global-dags"
    # No TEAM_NAMES -> no bundle config emitted.
    assert "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST" not in result


def test_dag_bundle_config_absent_when_disabled_even_with_team_names(env_helper):
    """TEAM_NAMES alone (multi-team disabled) must not produce a bundle config."""
    env_helper.set({"USE_MULTI_TEAM": "false", "TEAM_NAMES": "team1,team2"})

    result = _get_essential_airflow_core_config()

    assert result["AIRFLOW__CORE__DAGS_FOLDER"] == "/usr/local/airflow/dags"
    assert "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST" not in result


def test_dag_bundle_config_built_for_teams(env_helper):
    """Multi-team + TEAM_NAMES yields one LocalDagBundle per team plus a shared_dags bundle."""
    env_helper.set({"USE_MULTI_TEAM": "true", "TEAM_NAMES": "team1,team2"})

    result = _get_essential_airflow_core_config()

    assert result["AIRFLOW__CORE__DAGS_FOLDER"] == "/usr/local/airflow/dags/global-dags"

    bundle_config = json.loads(result["AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST"])
    team_bundles = [b for b in bundle_config if "team_name" in b]
    assert team_bundles == [
        {
            "name": "team_team1",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": "/usr/local/airflow/dags/per-team-dags/team1"},
            "team_name": "team1",
        },
        {
            "name": "team_team2",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": "/usr/local/airflow/dags/per-team-dags/team2"},
            "team_name": "team2",
        },
    ]


def test_dag_bundle_config_includes_shared_dags_entry(env_helper):
    """A shared_dags bundle pointing at the global-dags folder must always be present."""
    env_helper.set({"USE_MULTI_TEAM": "true", "TEAM_NAMES": "team1,team2"})

    result = _get_essential_airflow_core_config()

    bundle_config = json.loads(result["AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST"])
    shared_bundles = [b for b in bundle_config if b.get("name") == "shared_dags"]
    assert len(shared_bundles) == 1, "Expected exactly one shared_dags bundle"
    assert shared_bundles[0] == {
        "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
        "kwargs": {"path": "/usr/local/airflow/dags/global-dags"},
        "name": "shared_dags",
    }


def test_dag_bundle_config_trims_and_ignores_empty_team_names(env_helper):
    """Whitespace is trimmed and empty entries (extra/trailing commas) are dropped."""
    env_helper.set({"USE_MULTI_TEAM": "true", "TEAM_NAMES": " team1 , ,team2, "})

    result = _get_essential_airflow_core_config()

    bundle_config = json.loads(result["AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST"])
    team_bundles = [b for b in bundle_config if "team_name" in b]
    team_names = [b["team_name"] for b in team_bundles]
    assert team_names == ["team1", "team2"]
    for bundle in team_bundles:
        assert bundle["kwargs"]["path"] == f"/usr/local/airflow/dags/per-team-dags/{bundle['team_name']}"


def test_dag_bundle_config_absent_when_team_names_all_blank(env_helper):
    """A TEAM_NAMES made up only of separators/blanks yields no bundle config."""
    env_helper.set({"USE_MULTI_TEAM": "true", "TEAM_NAMES": " , , "})

    result = _get_essential_airflow_core_config()

    assert "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST" not in result


def test_dag_bundle_config_raises_on_invalid_team_name(env_helper):
    """An invalid folder-name team (path separator) raises ValueError."""
    env_helper.set({"USE_MULTI_TEAM": "true", "TEAM_NAMES": "team1,bad/team"})

    with pytest.raises(ValueError, match="not permitted in folder names"):
        _get_essential_airflow_core_config()


def test_dag_bundle_config_raises_on_path_traversal_team_name(env_helper):
    """A '..' team name (path traversal attempt) raises ValueError."""
    env_helper.set({"USE_MULTI_TEAM": "true", "TEAM_NAMES": ".."})

    with pytest.raises(ValueError, match="not permitted in folder names"):
        _get_essential_airflow_core_config()


# ---------------------------------
# Opinion Airflow Core Config Tests
# ---------------------------------
def test_get_opinionated_airflow_core_config():
    result = _get_opinionated_airflow_core_config()

    assert result["AIRFLOW__CORE__EXECUTE_TASKS_NEW_PYTHON_INTERPRETER"] == "True"
    assert result["AIRFLOW__CORE__SENSITIVE_VAR_CONN_NAMES"] == "proxy,proxies"

# ---------------------------------
# Opinionated Airflow API Config Tests
# ---------------------------------
def test_get_opinionated_airflow_api_config():
    result = _get_opinionated_airflow_api_config()

    expected = {
        "AIRFLOW__API__SERVER_TYPE": "gunicorn",
        "AIRFLOW__API__WORKER_REFRESH_INTERVAL": "43200",
        "AIRFLOW__API__WORKER_REFRESH_BATCH_SIZE": "1",
    }
    assert result == expected


def test_get_opinionated_airflow_api_config_keys_are_airflow_api_section():
    """All keys must belong to the AIRFLOW__API__ section."""
    result = _get_opinionated_airflow_api_config()

    for key in result:
        assert key.startswith("AIRFLOW__API__"), (
            f"Key {key} does not belong to the AIRFLOW__API__ section"
        )


def test_get_opinionated_airflow_api_config_values_are_strings():
    """All values must be strings (Airflow env-var convention)."""
    result = _get_opinionated_airflow_api_config()

    for key, value in result.items():
        assert isinstance(value, str), f"Value for {key} is not a string: {type(value)}"

# ---------------------------------
# User Airflow Config Tests
# ---------------------------------
def test_get_user_airflow_config_valid_json(env_helper):
    user_defined_config = {
        "AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION": "false",
        "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
    }

    env_helper.set({
        "MWAA__CORE__CUSTOM_AIRFLOW_CONFIGS": json.dumps(user_defined_config)
    })

    result = get_user_airflow_config()

    assert result == user_defined_config


def test_get_user_airflow_config_invalid_json(env_helper):
    env_helper.set({
        "MWAA__CORE__CUSTOM_AIRFLOW_CONFIGS": '{invalid_json}'
    })

    result = get_user_airflow_config()

    # Should fail silently and return empty dict
    assert result == {}

def test_get_user_airflow_config_env_not_set():
    result = get_user_airflow_config()

    assert result == {}

def test_get_user_airflow_config_empty_string(monkeypatch):
    monkeypatch.setenv("MWAA__CORE__CUSTOM_AIRFLOW_CONFIGS", "")

    result = get_user_airflow_config()

    # Empty string behaves like not set
    assert result == {}

# ---------------------------------
# DB Config Tests
# ---------------------------------
def test_db_config(monkeypatch):
    sync_uri = "postgresql+psycopg2://user:pw@host:5432/airflow?sslmode=require"
    monkeypatch.setattr(
        'mwaa.config.airflow.get_db_connection_string', lambda: sync_uri
    )
    result = _get_essential_airflow_db_config()
    assert result == {
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": sync_uri,
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_ASYNC": (
            "postgresql+asyncpg://user:pw@host:5432/airflow?ssl=require"
        ),
    }


@pytest.mark.parametrize(
    ("sync_uri", "expected_drivername", "expected_query"),
    [
        (
            "postgresql+psycopg2://u:pw@h:5432/db?sslmode=require",
            "postgresql+asyncpg",
            {"ssl": "require"},
        ),
        (
            "postgresql://u:pw@h/db?sslmode=verify-full",
            "postgresql+asyncpg",
            {"ssl": "verify-full"},
        ),
        (
            "postgresql+psycopg2://u:pw@h/db?sslmode=disable&application_name=x",
            "postgresql+asyncpg",
            {"ssl": "disable", "application_name": "x"},
        ),
        # No sslmode -> query left untouched.
        ("postgresql+psycopg2://u:pw@h/db", "postgresql+asyncpg", {}),
    ],
)
def test_get_async_conn_uri_from_sync(sync_uri, expected_drivername, expected_query):
    from sqlalchemy.engine import make_url
    from mwaa.config.airflow import _get_async_conn_uri_from_sync

    url = make_url(_get_async_conn_uri_from_sync(sync_uri))
    src = make_url(sync_uri)
    assert url.drivername == expected_drivername
    assert "sslmode" not in url.query
    assert dict(url.query) == expected_query
    assert (url.username, url.password, url.host, url.port, url.database) == (
        src.username, src.password, src.host, src.port, src.database
    )


def test_get_async_conn_uri_preserves_special_char_password():
    from sqlalchemy.engine import make_url
    from mwaa.config.airflow import _get_async_conn_uri_from_sync

    sync_uri = make_url("postgresql+psycopg2://u@h:5432/db?sslmode=require").set(
        password="p:a/s%s?#"
    ).render_as_string(hide_password=False)
    url = make_url(_get_async_conn_uri_from_sync(sync_uri))
    assert url.password == "p:a/s%s?#"
    assert dict(url.query) == {"ssl": "require"}


# ---------------------------------
# Opinionated Airflow DB Config Tests
# ---------------------------------
def test_get_opinionated_airflow_db_config():
    result = _get_opinionated_airflow_db_config()
    assert result == {
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONNECT_ARGS": "mwaa.config.database.MWAA_CONNECT_ARGS"
    }

# ---------------------------------
# Auth Config Tests (Parametrized)
# ---------------------------------
@pytest.mark.parametrize(
    "auth_env, expected_config",
    [
        (
            "mwaa-iam",
            {
                "AIRFLOW__CORE__AUTH_MANAGER":
                    "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
            },
        ),
        (
            "MWAA-IAM",
            {
                "AIRFLOW__CORE__AUTH_MANAGER":
                    "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
            },
        ),
        (
            "",
            {
                "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS": "admin:admin,viewer:viewer",
                "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS": "True",
            },
        ),
        (
            None,
            {
                "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS": "admin:admin,viewer:viewer",
                "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS": "True",
            },
        ),
    ],
)
def test_get_essential_airflow_auth_config(env_helper, auth_env, expected_config):
    if auth_env is not None:
        env_helper.set({"MWAA__CORE__AUTH_TYPE": auth_env})

    result = _get_essential_airflow_auth_config()

    assert result == expected_config


def test_get_essential_airflow_auth_config_idc_sm_creds(env_helper):
    """IDC mode with Secrets Manager ARN sets MwaaAuthManager."""
    env_helper.set({
        "IDC_AUTH_ENABLED": "true",
        "IDC_CLIENT_SECRET_ARN": "arn:aws:secretsmanager:us-east-1:123456789012:secret:idc-creds",
        "IDC_START_URL": "https://d-test.awsapps.com/start",
        "IDC_IDENTITY_STORE_ID": "d-test123",
    })

    result = _get_essential_airflow_auth_config()

    assert result == {
        "AIRFLOW__CORE__AUTH_MANAGER": "aws_mwaa.auth_manager.MwaaAuthManager",
    }


def test_get_essential_airflow_auth_config_idc_direct_creds(env_helper):
    """IDC mode with direct client ID/secret sets MwaaAuthManager."""
    env_helper.set({
        "IDC_AUTH_ENABLED": "true",
        "IDC_CLIENT_ID": "test-client-id",
        "IDC_CLIENT_SECRET": "test-client-secret",
        "IDC_START_URL": "https://d-test.awsapps.com/start",
        "IDC_IDENTITY_STORE_ID": "d-test123",
    })

    result = _get_essential_airflow_auth_config()

    assert result == {
        "AIRFLOW__CORE__AUTH_MANAGER": "aws_mwaa.auth_manager.MwaaAuthManager",
    }


def test_get_essential_airflow_auth_config_idc_missing_creds_raises(env_helper):
    """IDC mode without any client credentials raises EnvironmentError."""
    env_helper.set({
        "IDC_AUTH_ENABLED": "true",
        "IDC_START_URL": "https://d-test.awsapps.com/start",
        "IDC_IDENTITY_STORE_ID": "d-test123",
    })

    with pytest.raises(EnvironmentError, match="IDC client credentials"):
        _get_essential_airflow_auth_config()


def test_get_essential_airflow_auth_config_idc_missing_required_vars_raises(env_helper):
    """IDC mode without required vars raises EnvironmentError listing missing vars."""
    env_helper.set({
        "IDC_AUTH_ENABLED": "true",
        "IDC_CLIENT_SECRET_ARN": "arn:aws:secretsmanager:us-east-1:123456789012:secret:idc-creds",
        # IDC_START_URL and IDC_IDENTITY_STORE_ID intentionally omitted
    })

    with pytest.raises(EnvironmentError, match="IDC_START_URL"):
        _get_essential_airflow_auth_config()


def test_get_essential_airflow_auth_config_idc_disabled_falls_through(env_helper):
    """IDC_AUTH_ENABLED=false falls through to mwaa-iam / FabAuthManager."""
    env_helper.set({
        "IDC_AUTH_ENABLED": "false",
        "MWAA__CORE__AUTH_TYPE": "mwaa-iam",
    })

    result = _get_essential_airflow_auth_config()

    assert result == {
        "AIRFLOW__CORE__AUTH_MANAGER":
            "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
    }


# --------------------------------------------
# Essential Airflow API Auth Config Tests 
# --------------------------------------------
def test_get_essential_airflow_api_auth_config(env_helper):
    env_helper.set({
        "MWAA__CORE__FERNET_KEY": json.dumps({"FernetKey": "test-key"}),
    })

    result = _get_essential_airflow_api_auth_config()

    assert result["AIRFLOW__API_AUTH__JWT_SECRET"] == '{"FernetKey": "test-key"}'
    assert result["AIRFLOW__API_AUTH__JWT_ALGORITHM"] == "HS256"


# --------------------------------------------
# Essential Airflow Execution API Config Tests 
# --------------------------------------------
def test_get_essential_aiflow_execution_api_config():
    result = _get_essential_aiflow_execution_api_config()

    assert result["AIRFLOW__EXECUTION_API__JWT_EXPIRATION_TIME"] == "86400"

# --------------------------------------------
# Essential Airflow Logging Config Tests 
# --------------------------------------------
TASK_LOG_GROUP_ARN = "arn:aws:logs:us-west-2:111122223333:log-group:airflow-env-Task"
BASE_LOGGING_CONFIG = {
    "AIRFLOW__LOGGING__LOGGING_CONFIG_CLASS": "mwaa.logging.config.LOGGING_CONFIG",
    "AIRFLOW__LOGGING__COLORED_CONSOLE_LOG": "False",
}
LOG_FOLDERS_CONFIG = {
    "AIRFLOW__LOGGING__BASE_LOG_FOLDER": "/usr/local/airflow/logs/task",
    "AIRFLOW__LOGGING__DAG_PROCESSOR_CHILD_PROCESS_LOG_DIRECTORY": "/usr/local/airflow/logs/dag_processor",
}
REMOTE_LOGGING_CONFIG = {
    "AIRFLOW__LOGGING__REMOTE_LOGGING": "True",
    "AIRFLOW__LOGGING__REMOTE_BASE_LOG_FOLDER": f"cloudwatch://{TASK_LOG_GROUP_ARN}",
    "AIRFLOW__LOGGING__REMOTE_LOG_CONN_ID": "",
    "AIRFLOW__LOGGING__DELETE_LOCAL_LOGS": "True",
    "AIRFLOW__AWS__CLOUDWATCH_TASK_HANDLER_JSON_SERIALIZER":
        "airflow.providers.amazon.aws.log.cloudwatch_task_handler.json_serialize",
}

@pytest.fixture
def task_logging_env(env_helper):
    def set_env(arn=TASK_LOG_GROUP_ARN, enabled="true", level=None):
        env_helper.delete(["MWAA__LOGGING__AIRFLOW_TASK_LOG_GROUP_ARN", "MWAA__LOGGING__AIRFLOW_TASK_LOGS_ENABLED",
                           "MWAA__LOGGING__AIRFLOW_TASK_LOG_LEVEL"])
        env_helper.set({k: v for k, v in [("MWAA__LOGGING__AIRFLOW_TASK_LOG_GROUP_ARN", arn),
                                           ("MWAA__LOGGING__AIRFLOW_TASK_LOGS_ENABLED", enabled),
                                           ("MWAA__LOGGING__AIRFLOW_TASK_LOG_LEVEL", level)] if v is not None})
    return set_env


def test_get_essential_airflow_logging_config_without_task_log_group(task_logging_env):
    task_logging_env(arn=None)

    assert _get_essential_airflow_logging_config() == BASE_LOGGING_CONFIG


@pytest.mark.parametrize("enabled", ["true", "false", None])
@pytest.mark.parametrize("level", ["WARNING", None])
def test_get_essential_airflow_logging_config_sends_task_logs_to_the_task_log_group(task_logging_env, enabled, level):
    task_logging_env(enabled=enabled, level=level)

    assert _get_essential_airflow_logging_config() == {**BASE_LOGGING_CONFIG, **LOG_FOLDERS_CONFIG, **REMOTE_LOGGING_CONFIG}

# --------------------------------------------
# Essential Airflow Triggerer Config Tests 
# --------------------------------------------
def test_get_essential_airflow_logging_config():
    expected_logging_config = {
        "AIRFLOW__TRIGGERER__QUEUES_ENABLED": "False"
    }
    result = _get_essential_airflow_triggerer_config()

    assert result == expected_logging_config


# --------------------------------------
# CloudWatch Integration Config Tests
# --------------------------------------
@pytest.mark.parametrize("enabled_value", ["false", "False", "FALSE", "", None])
def test_get_mwaa_cloudwatch_integration_config_disabled(env_helper, enabled_value):
    _get_mwaa_cloudwatch_integration_config.cache_clear()
    if enabled_value is not None:
        env_helper.set({"MWAA__CLOUDWATCH_METRICS_INTEGRATION__ENABLED": enabled_value})
    
    result = _get_mwaa_cloudwatch_integration_config()
    
    assert result == {}
    
def test_cloudwatch_metrics_missing_section(monkeypatch):
    from mwaa.config import airflow

    _get_mwaa_cloudwatch_integration_config.cache_clear()

    monkeypatch.setenv(
        "MWAA__CLOUDWATCH_METRICS_INTEGRATION__ENABLED",
        "true",
    )

    monkeypatch.setattr(airflow.conf, "getsection", lambda section: None)

    with pytest.raises(RuntimeError):
        _get_mwaa_cloudwatch_integration_config()

def test_cloudwatch_metrics_enabled(env_helper, monkeypatch):
    from mwaa.config import airflow

    _get_mwaa_cloudwatch_integration_config.cache_clear()

    env_helper.set({"MWAA__CLOUDWATCH_METRICS_INTEGRATION__ENABLED": "true"})

    # Mock metrics section
    monkeypatch.setattr(
        airflow.conf,
        "getsection",
        lambda section: {"statsd_on": "False", "statsd_host": "x", "option1": "value1"},
    )

    monkeypatch.setattr(
        airflow.conf,
        "get_default_value",
        lambda section, option: "default",
    )

    result = _get_mwaa_cloudwatch_integration_config()

    assert result["AIRFLOW__METRICS__STATSD_ON"] == "True"  # forced override
    assert result["AIRFLOW__METRICS__STATSD_HOST"] == "localhost"
    assert result["AIRFLOW__METRICS__STATSD_PORT"] == "8125"
    assert result["AIRFLOW__METRICS__STATSD_PREFIX"] == "airflow"
    assert result["AIRFLOW__METRICS__OPTION1"] == "default"

def test_cloudwatch_metrics_customer_config_write(monkeypatch, env_helper, tmp_path):
    from mwaa.config import airflow

    _get_mwaa_cloudwatch_integration_config.cache_clear()

    env_helper.set({
        "MWAA__CLOUDWATCH_METRICS_INTEGRATION__ENABLED": "true",
        "MWAA__CLOUDWATCH_METRICS_INTEGRATION__CUSTOMER_CONFIG_PATH": str(tmp_path),
    })

    monkeypatch.setattr(
        airflow.conf,
        "getsection",
        lambda section: {"statsd_on": "False"},
    )

    monkeypatch.setattr(
        airflow.conf,
        "get_default_value",
        lambda section, option: "default",
    )

    monkeypatch.setattr(
        airflow,
        "get_user_airflow_config",
        lambda: {
            "AIRFLOW__METRICS__STATSD_ON": "False",
        },
    )

    _get_mwaa_cloudwatch_integration_config()

    # Ensure files were written
    assert (tmp_path / "statsd_on.txt").exists()
    assert (tmp_path / "metrics_block_list.txt").exists()
    assert (tmp_path / "metrics_allow_list.txt").exists()


def _mock_metrics_section(monkeypatch):
    from mwaa.config import airflow

    monkeypatch.setattr(
        airflow.conf,
        "getsection",
        lambda section: {"statsd_influxdb_enabled": "False", "statsd_disabled_tags": "job_id,run_id"},
    )
    monkeypatch.setattr(
        airflow.conf,
        "get_default_value",
        lambda section, option: {"statsd_influxdb_enabled": "False", "statsd_disabled_tags": "job_id,run_id"}[option],
    )


@pytest.mark.parametrize("multi_team_value", ["false", "", None])
def test_cloudwatch_metrics_tags_not_sent_without_multi_team(env_helper, monkeypatch, multi_team_value):
    """Without multi-team, the Airflow defaults apply and tags aren't sent."""
    _get_mwaa_cloudwatch_integration_config.cache_clear()
    env_helper.set({"MWAA__CLOUDWATCH_METRICS_INTEGRATION__ENABLED": "true"})
    if multi_team_value is None:
        env_helper.delete(["USE_MULTI_TEAM"])
    else:
        env_helper.set({"USE_MULTI_TEAM": multi_team_value})
    _mock_metrics_section(monkeypatch)

    result = _get_mwaa_cloudwatch_integration_config()

    assert result["AIRFLOW__METRICS__STATSD_INFLUXDB_ENABLED"] == "False"
    assert result["AIRFLOW__METRICS__STATSD_DISABLED_TAGS"] == "job_id,run_id"


def test_cloudwatch_metrics_team_name_tag_sent_with_multi_team(env_helper, monkeypatch):
    """With multi-team, tags are sent in the InfluxDB format and only team_name is allowed."""
    _get_mwaa_cloudwatch_integration_config.cache_clear()
    env_helper.set({
        "MWAA__CLOUDWATCH_METRICS_INTEGRATION__ENABLED": "true",
        "USE_MULTI_TEAM": "true",
    })
    _mock_metrics_section(monkeypatch)

    result = _get_mwaa_cloudwatch_integration_config()

    assert result["AIRFLOW__METRICS__STATSD_INFLUXDB_ENABLED"] == "True"
    assert result["AIRFLOW__METRICS__STATSD_DISABLED_TAGS"] == r"^(?!team_name$).*"


@pytest.mark.parametrize(
    "validators_module",
    [
        # Airflow core and the Task SDK (workers) vendor separate copies of the validators.
        "airflow._shared.observability.metrics.validators",
        "airflow.sdk._shared.observability.metrics.validators",
    ],
)
@pytest.mark.parametrize(
    "tag_key, blocked",
    [
        ("team_name", False),
        ("dag_id", True),
        ("task_id", True),
        ("pool_name", True),
        ("run_type", True),
        ("team_name_suffix", True),
        ("my_team_name", True),
    ],
)
def test_cloudwatch_metrics_disabled_tags_only_allow_team_name(
    env_helper, monkeypatch, validators_module, tag_key, blocked
):
    """Airflow's tag block list validator lets only the team_name tag through."""
    import importlib

    PatternBlockListValidator = importlib.import_module(validators_module).PatternBlockListValidator

    _get_mwaa_cloudwatch_integration_config.cache_clear()
    env_helper.set({
        "MWAA__CLOUDWATCH_METRICS_INTEGRATION__ENABLED": "true",
        "USE_MULTI_TEAM": "true",
    })
    _mock_metrics_section(monkeypatch)
    disabled_tags = _get_mwaa_cloudwatch_integration_config()["AIRFLOW__METRICS__STATSD_DISABLED_TAGS"]

    # PatternBlockListValidator.test returns True when the tag is allowed.
    assert PatternBlockListValidator(disabled_tags).test(tag_key) is not blocked

# --------------------------------------------
# Essential Airflow Scheduler Config Tests 
# --------------------------------------------
def test_get_essential_airflow_scheduler_config():
    result = _get_essential_airflow_scheduler_config()
    
    assert result == {
        "AIRFLOW__SCHEDULER__STANDALONE_DAG_PROCESSOR": "True",
    }


# --------------------------------------------
# Opinionated Airflow Scheduler Config Tests 
# --------------------------------------------
def test_get_opinionated_airflow_scheduler_config():
    result = _get_opinionated_airflow_scheduler_config()
    
    assert result == {
        "AIRFLOW__SCHEDULER__SCHEDULE_AFTER_TASK_EXECUTION": "False",
        "AIRFLOW__SCHEDULER__TASK_QUEUED_TIMEOUT": "1800.0",
    }


# --------------------------------------------
# Opinionated Airflow Secrets Config Tests 
# --------------------------------------------
def test_get_opinionated_airflow_secrets_config():
    result = _get_opinionated_airflow_secrets_config()
    
    expected_pattern = {"connections_lookup_pattern": "^(?!aws_default$).*$"}
    expected_config = {
        "AIRFLOW__SECRETS__BACKEND_KWARGS": json.dumps(expected_pattern),
        "AIRFLOW__WORKERS__SECRETS_BACKEND_KWARGS": json.dumps(expected_pattern),
    }
    
    assert result == expected_config


# --------------------------------------------
# Opinionated Airflow Usage Data Config Tests 
# --------------------------------------------
def test_get_opinionated_airflow_usage_data_config():
    result = _get_opinionated_airflow_usage_data_config()
    
    assert result == {
        "AIRFLOW__USAGE_DATA_COLLECTION__ENABLED": "False",
    }

# --------------------------------------------
# Webserver Config Tests 
# --------------------------------------------
def test_webserver_config_no_secret():
    result = _get_essential_airflow_webserver_config()

    assert result == {
        "AIRFLOW__FAB__CONFIG_FILE": "/python/mwaa/webserver/webserver_config.py",
        "AIRFLOW__FAB__COOKIE_SECURE": "true",
        "AIRFLOW__FAB__COOKIE_SAMESITE": "Lax",
    }

def test_webserver_config_valid_secret(env_helper):
    env_helper.set({"MWAA__WEBSERVER__SECRET":  json.dumps({"secret_key": "super-secret"})})

    result = _get_essential_airflow_webserver_config()

    assert result == {
        "AIRFLOW__FAB__CONFIG_FILE": "/python/mwaa/webserver/webserver_config.py",
        "AIRFLOW__FAB__COOKIE_SECURE": "true",
        "AIRFLOW__FAB__COOKIE_SAMESITE": "Lax",
        "AIRFLOW__API__SECRET_KEY": "super-secret",
    }

def test_webserver_config_invalid_json(env_helper):
    env_helper.set({"MWAA__WEBSERVER__SECRET": "{invalid-json}"})

    result = _get_essential_airflow_webserver_config()

    assert result == {
        "AIRFLOW__FAB__CONFIG_FILE": "/python/mwaa/webserver/webserver_config.py",
        "AIRFLOW__FAB__COOKIE_SECURE": "true",
        "AIRFLOW__FAB__COOKIE_SAMESITE": "Lax",
    }

def test_webserver_config_missing_secret_key(env_helper):
    env_helper.set({"MWAA__WEBSERVER__SECRET":  json.dumps({"wrong_key": "value"})})

    result = _get_essential_airflow_webserver_config()

    # KeyError is swallowed by broad except
    assert result == {
        "AIRFLOW__FAB__CONFIG_FILE": "/python/mwaa/webserver/webserver_config.py",
        "AIRFLOW__FAB__COOKIE_SECURE": "true",
        "AIRFLOW__FAB__COOKIE_SAMESITE": "Lax",
    }

# ---------------------------
# Final Merge Tests
# ---------------------------
def test_get_essential_airflow_config_merges_all(monkeypatch):
    from mwaa.config import airflow
    # Clear cached cloudwatch if needed
    if hasattr(airflow._get_mwaa_cloudwatch_integration_config, "cache_clear"):
        airflow._get_mwaa_cloudwatch_integration_config.cache_clear()

    monkeypatch.setattr(
        airflow,
        "_get_essential_airflow_executor_config",
        lambda executor: {"EXECUTOR": executor},
    )

    monkeypatch.setattr(
        airflow,
        "_get_essential_airflow_core_config",
        lambda: {"CORE": "1"},
    )

    monkeypatch.setattr(
        airflow,
        "_get_essential_airflow_db_config",
        lambda: {"DB": "1"},
    )

    monkeypatch.setattr(
        airflow,
        "_get_essential_airflow_logging_config",
        lambda: {"LOGGING": "1"},
    )

    monkeypatch.setattr(
        airflow,
        "_get_mwaa_cloudwatch_integration_config",
        lambda: {"CLOUDWATCH": "1"},
    )

    monkeypatch.setattr(
        airflow,
        "_get_essential_airflow_scheduler_config",
        lambda: {"SCHEDULER": "1"},
    )

    monkeypatch.setattr(
        airflow,
        "_get_essential_airflow_webserver_config",
        lambda: {"WEBSERVER": "1"},
    )

    monkeypatch.setattr(
        airflow,
        "_get_essential_airflow_auth_config",
        lambda: {"AUTH": "1"},
    )

    monkeypatch.setattr(
        airflow,
        "_get_essential_airflow_api_auth_config",
        lambda: {"API_AUTH": "1"},
    )

    monkeypatch.setattr(
        airflow,
        "_get_essential_aiflow_execution_api_config",
        lambda: {"EXEC_API": "1"},
    )

    monkeypatch.setattr(
        airflow,
        "_get_essential_airflow_triggerer_config",
        lambda: {"TRIGGERER": "1"},
    )

    result = airflow.get_essential_airflow_config("CeleryExecutor")

    assert result == {
        "EXECUTOR": "CeleryExecutor",
        "CORE": "1",
        "DB": "1",
        "LOGGING": "1",
        "CLOUDWATCH": "1",
        "SCHEDULER": "1",
        "WEBSERVER": "1",
        "AUTH": "1",
        "API_AUTH": "1",
        "EXEC_API": "1",
        "TRIGGERER": "1",
    }

def test_get_opinionated_airflow_config_merges(monkeypatch):
    from mwaa.config import airflow
    
    monkeypatch.setattr(
        airflow,
        "_get_opinionated_airflow_core_config",
        lambda: {"CORE": "1"},
    )

    monkeypatch.setattr(
        airflow,
        "_get_opinionated_airflow_api_config",
        lambda: {"API": "1"},
    )

    monkeypatch.setattr(
        airflow,
        "_get_opinionated_airflow_scheduler_config",
        lambda: {"SCHEDULER": "1"},
    )

    monkeypatch.setattr(
        airflow,
        "_get_opinionated_airflow_triggerer_config",
        lambda: {"TRIGGERER": "1"},
    )

    monkeypatch.setattr(
        airflow,
        "_get_opinionated_airflow_secrets_config",
        lambda: {"SECRETS": "1"},
    )

    monkeypatch.setattr(
        airflow,
        "_get_opinionated_airflow_usage_data_config",
        lambda: {"USAGE": "1"},
    )

    monkeypatch.setattr(
        airflow,
        "_get_opinionated_airflow_db_config",
        lambda: {"DB": "1"},
    )

    result = airflow.get_opinionated_airflow_config()

    assert result == {
        "CORE": "1",
        "API": "1",
        "SCHEDULER": "1",
        "TRIGGERER": "1",
        "SECRETS": "1",
        "USAGE": "1",
        "DB": "1",
    }


def test_opinionated_config_keeps_watcher_lines_out_of_the_scheduler_log_group():
    from mwaa.config import airflow

    assert airflow.get_opinionated_airflow_config()["AIRFLOW__TRIGGERER__WATCHER_LOG_TO_STDOUT"] == "False"

# ---------------------------------
# Airflow Version Guard Tests
# ---------------------------------
@pytest.mark.parametrize("func_name", ["_translate_asyncpg_sslmode", "_get_async_conn_uri_from_sync"])
def test_asyncpg_sslmode_translation_only_applies_to_airflow_3_4_1(func_name):
    """The asyncpg sslmode -> ssl translation was written for Airflow 3.3.1 and reviewed for 3.4.1."""
    from mwaa.config import airflow

    assert_loaded_from_airflow_version(getattr(airflow, func_name), "3.4.1")
