"""Contain functions for building Airflow configuration."""

# Python imports
from functools import cache
from typing import Any, Dict
import json
import logging
import os

# 3rd-party imports
from airflow.configuration import conf
from sqlalchemy.engine import make_url

# Our imports
from mwaa.config.database import get_db_connection_string
from mwaa.config.sqs import get_sqs_endpoint, get_sqs_queue_name


logger = logging.getLogger(__name__)


def _get_essential_airflow_executor_config(executor_type: str) -> Dict[str, str]:
    """
    Retrieve the environment variables required for executor. Currently, two executors
    are supported:
        - LocalExecutor: All tasks are run on a local process
        - CeleryExecutor (Default): All tasks are run on Celery worker processes

    :param executor_type A string indicating the type of executor to use.

    :returns A dictionary containing the environment variables.
    """

    match executor_type.lower():
        case 'localexecutor':
            return {
                "AIRFLOW__CORE__EXECUTOR": "LocalExecutor",
            }
        case 'celeryexecutor':
            celery_config_module_path = "mwaa.config.celery.MWAA_CELERY_CONFIG"
            sqs_queue_name = get_sqs_queue_name()
            # In Airflow 3.2+, CeleryExecutor uses create_celery_app() which calls
            # get_default_celery_config(). This function reads broker_transport_options
            # from getsection("celery_broker_transport_options") which returns all
            # values as strings, breaking predefined_queues (which must be a dict).
            # It also ignores celery_config_options entirely.
            #
            # To work around this, we use extra_celery_config which is parsed via
            # getjson() and properly preserves nested dict types. This config is
            # merged into the Celery config dict built by get_default_celery_config().
            from mwaa.config.celery import get_broker_transport_config
            # Merge customer-provided extra_celery_config with MWAA's broker
            # transport config so the customer's keys survive while MWAA
            # broker keys win on collision. Customer value comes from the
            # Airflow config secret (MWAA__CORE__CUSTOM_AIRFLOW_CONFIGS);
            # the raw env var is only used in local development.

            def _parse_extra_celery_config(raw: str) -> Dict[str, Any]:
                try:
                    parsed = json.loads(raw)
                except json.JSONDecodeError:
                    logger.warning(
                        "AIRFLOW__CELERY__EXTRA_CELERY_CONFIG is not valid "
                        "JSON; ignoring it."
                    )
                    return {}
                if not isinstance(parsed, dict):
                    logger.warning(
                        "AIRFLOW__CELERY__EXTRA_CELERY_CONFIG is not a JSON "
                        "object; ignoring it."
                    )
                    return {}
                return parsed

            user_extra_celery_config = {
                # Raw environment variable (lower priority).
                **_parse_extra_celery_config(
                    os.environ.get("AIRFLOW__CELERY__EXTRA_CELERY_CONFIG", "{}")
                ),
                # Customer Airflow config secret (higher priority, consistent
                # with the merge order in setup_environment.py).
                **_parse_extra_celery_config(
                    get_user_airflow_config().get(
                        "AIRFLOW__CELERY__EXTRA_CELERY_CONFIG", "{}"
                    )
                ),
            }
            extra_celery_config = {
                **user_extra_celery_config,
                **get_broker_transport_config(),
            }
            return {
                "AIRFLOW__CELERY__BROKER_URL": get_sqs_endpoint(),
                "AIRFLOW__CELERY__CELERY_CONFIG_OPTIONS": celery_config_module_path,
                "AIRFLOW__CELERY__EXTRA_CELERY_CONFIG": json.dumps(extra_celery_config),
                "AIRFLOW__CELERY__RESULT_BACKEND": f"db+{get_db_connection_string()}",
                "AIRFLOW__CELERY__WORKER_ENABLE_REMOTE_CONTROL": "False",
                "AIRFLOW__CORE__EXECUTOR": "CeleryExecutor",
                "AIRFLOW__OPERATORS__DEFAULT_QUEUE": sqs_queue_name,
            }
        case _:
            raise ValueError(f"Executor type {executor_type} is not supported.")

def _is_valid_linux_folder_name(name: str) -> bool:
    return bool(name) and name not in (".", "..") and "/" not in name and "\x00" not in name

def _get_essential_airflow_core_config() -> Dict[str, str]:
    """
    Retrieve the environment variables for Airflow's "core" configuration section.

    :returns A dictionary containing the environment variables.
    """

    fernet_key = {}
    api_server_url = {}
    fernet_secret_json = os.environ.get("MWAA__CORE__FERNET_KEY")
    api_server_config = os.environ.get("MWAA__CORE__API_SERVER_URL")
    if api_server_config:
        prefix = "" if "://" in api_server_config else "https://"
        api_server_url = {
            "AIRFLOW__CORE__EXECUTION_API_SERVER_URL": prefix
            + api_server_config
            + "/execution",
        }
    if fernet_secret_json:
        try:
            fernet_key = {
                "AIRFLOW__CORE__FERNET_KEY": json.loads(fernet_secret_json)["FernetKey"]
            }
        except:
            logger.warning(
                "Invalid value for fernet secret. Value not printed for security reasons.",
            )

    multi_team_enabled = os.environ.get("USE_MULTI_TEAM", "").lower() == "true"

    default_dags_folder = "/usr/local/airflow/dags"
    dags_folder = f"{default_dags_folder}/global-dags" if multi_team_enabled else default_dags_folder

    teams_config = None
    if multi_team_enabled and os.environ.get("TEAM_NAMES"):
        team_names = [name.strip() for name in os.environ.get("TEAM_NAMES", "").split(",") if name.strip()]
        teams_root_folder = f"{default_dags_folder}/per-team-dags"

        invalid_folder_team_names = [name for name in team_names if not _is_valid_linux_folder_name(name)]
        if len(invalid_folder_team_names) > 0:
            raise ValueError("Team names contain characters not permitted in folder names: "
                             + ", ".join(invalid_folder_team_names))

        if len(team_names) > 0:
            # as per https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/multi-team.html#dag-bundle-to-team-association
            teams_config = [{"name": f"team_{team}",
                             "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                             "kwargs": {"path": f"{teams_root_folder}/{team}"},
                             "team_name": team,
                             } for team in team_names]
            teams_config.append({"name": f"shared_dags",
                                 "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                                 "kwargs": {"path": f"{dags_folder}"}})
    dag_bundle_config_list = {} if not teams_config \
        else {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(teams_config, sort_keys=True)}
    logger.debug(f"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST: {dag_bundle_config_list}")

    return {
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__CORE__MULTI_TEAM": "True" if multi_team_enabled else "False",
        "AIRFLOW__CORE__DAGS_FOLDER": dags_folder,
        **dag_bundle_config_list,
        **api_server_url,
        **fernet_key,
    }


def _get_opinionated_airflow_core_config() -> Dict[str, str]:
    """
    Retrieve the environment variables for Airflow's "core" configuration section.

    :returns A dictionary containing the environment variables.
    """

    return {
        "AIRFLOW__CORE__EXECUTE_TASKS_NEW_PYTHON_INTERPRETER": "True",
        "AIRFLOW__CORE__SENSITIVE_VAR_CONN_NAMES": "proxy,proxies"
    }

def _get_opinionated_airflow_api_config() -> Dict[str, str]:
    """
    Retrieve the environment variables for Airflow's "api" configuration section.

    :returns A dictionary containing the environment variables.
    """

    return {
        "AIRFLOW__API__SERVER_TYPE": "gunicorn",
        "AIRFLOW__API__WORKER_REFRESH_INTERVAL": "43200",
        "AIRFLOW__API__WORKER_REFRESH_BATCH_SIZE": "1"
    }


def get_user_airflow_config() -> Dict[str, str]:
    """
    Retrieve the user-defined environment variables for Airflow configuration.

    The user is able to specify additional Airflow configuration by using the
    `MWAA__CORE__CUSTOM_AIRFLOW_CONFIGS`, which should be a JSON object, with key-value
    pairs pertaining to what Airflow configuration environment variables the user wants
    to set.

    :returns A dictionary containing the environment variables.
    """

    airflow_config = {}

    airflow_config_secret = os.environ.get("MWAA__CORE__CUSTOM_AIRFLOW_CONFIGS")
    if airflow_config_secret:
        try:
            airflow_config = json.loads(airflow_config_secret)
        except:
            logger.warning(
                "Invalid value for Airflow config secret. Value not printed for security reasons.",
            )

    return {**airflow_config}

def _translate_asyncpg_sslmode(async_uri: str) -> str:
    # NOTE: Applicable to Airflow 3.3.1 and 3.4.1. Review whether this is still needed for later versions
    # (upstream Airflow translates sslmode itself as of apache/airflow@45bad9f). A unit
    # test fails if this code is copied into another image version folder.
    """
    Rename the libpq ``sslmode`` query param to asyncpg's ``ssl`` equivalent.

    asyncpg has no ``sslmode`` connect arg. SQLAlchemy's asyncpg dialect passes URL
    query params straight to ``asyncpg.connect()``, which spells the option ``ssl`` and
    accepts the same libpq mode strings (``disable``/``prefer``/``require``/
    ``verify-ca``/``verify-full``). Without this translation every async DB call raises
    ``TypeError: connect() got an unexpected keyword argument 'sslmode'``.

    Mirrors ``airflow.settings._translate_asyncpg_sslmode`` (apache/airflow@45bad9f).
    https://github.com/apache/airflow/commit/45bad9f54ddb186ba75f7062a76c0770cc125f29

    :param async_uri The asyncpg connection URI.

    :returns The URI with ``sslmode`` renamed to ``ssl``.
    """
    url = make_url(async_uri)
    if "sslmode" not in url.query:
        return async_uri
    query = dict(url.query)
    query["ssl"] = query.pop("sslmode")
    return url.set(query=query).render_as_string(hide_password=False)


def _get_async_conn_uri_from_sync(sync_uri: str) -> str:
    """
    Derive the asyncpg connection URI from the sync Postgres connection URI.

    Any explicit sync driver (e.g. ``+psycopg2``) is replaced with ``+asyncpg``, and
    the libpq ``sslmode`` query param is translated to asyncpg's ``ssl``.

    :param sync_uri The sync connection URI, e.g.
      ``postgresql+psycopg2://user:pw@host:5432/db?sslmode=require``.

    :returns The async connection URI, e.g.
      ``postgresql+asyncpg://user:pw@host:5432/db?ssl=require``.
    """
    url = make_url(sync_uri)
    async_uri = url.set(drivername=f"{url.get_backend_name()}+asyncpg").render_as_string(
        hide_password=False
    )
    return _translate_asyncpg_sslmode(async_uri)


def _get_essential_airflow_db_config() -> Dict[str, str]:
    """
    Retrieve the environment variables for Airflow's "database" configuration section.

    :returns A dictionary containing the environment variables.
    """
    conn_string = get_db_connection_string()
    return {
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": conn_string,
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_ASYNC": _get_async_conn_uri_from_sync(conn_string),
    }

def _get_opinionated_airflow_db_config() -> Dict[str, str]:
    """
    Retrieve the environment variables for Airflow's "database" configuration section.

    The difference between this and _get_essential_airflow_db_config is that the config set
    here can be overridden by the user.

    :returns A dictionary containing the environment variables.
    """
    return {
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONNECT_ARGS": "mwaa.config.database.MWAA_CONNECT_ARGS",
    }

def _get_essential_airflow_auth_config() -> Dict[str, str]:
    idc_auth_enabled = os.environ.get("IDC_AUTH_ENABLED", "").lower() == "true"

    if idc_auth_enabled:
        # IDC mode: user has explicitly opted in via IDC_AUTH_ENABLED=true.
        # Console/API/SDK is responsible for ensuring all required vars are set before
        # calling UpdateEnvironment. If any are missing here, it indicates an internal
        # error — fail loudly rather than silently falling back to V1.

        # Client credentials: production uses IDC_CLIENT_SECRET_ARN (Secrets Manager ARN);
        # dev/test may use IDC_CLIENT_ID + IDC_CLIENT_SECRET directly.
        has_sm_creds = bool(os.environ.get("IDC_CLIENT_SECRET_ARN"))
        has_direct_creds = bool(os.environ.get("IDC_CLIENT_ID")) and bool(os.environ.get("IDC_CLIENT_SECRET"))
        if not has_sm_creds and not has_direct_creds:
            raise EnvironmentError(
                "IDC_AUTH_ENABLED=true but IDC client credentials are not configured. "
                "Set either IDC_CLIENT_SECRET_ARN, or both IDC_CLIENT_ID and IDC_CLIENT_SECRET."
            )

        _IDC_REQUIRED_VARS = [
            "IDC_START_URL",
            "IDC_IDENTITY_STORE_ID",
        ]
        missing = [v for v in _IDC_REQUIRED_VARS if not os.environ.get(v)]
        if missing:
            raise EnvironmentError(
                f"IDC_AUTH_ENABLED=true but required IDC configuration variables are not set: {missing}."
            )
        # MwaaAuthManager is the sole auth manager. Device code is the only login path.
        # IAM authorization enforced via CheckAuthorization endpoint.
        return {
            "AIRFLOW__CORE__AUTH_MANAGER": "aws_mwaa.auth_manager.MwaaAuthManager",
        }

    # V1 default: FabAuthManager, V1 SSO flow, allow-all authorization.
    # Used when customer has not opted into IDC (IDC_AUTH_ENABLED is false or unset).
    if os.environ.get("MWAA__CORE__AUTH_TYPE", "").lower() == "mwaa-iam":
        return {
            "AIRFLOW__CORE__AUTH_MANAGER": "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
        }
    # Use default SimpleAuthManager for development. By setting all admins to true, any user/pwd can be used to login.
    # SIMPLE_AUTH_MANAGER_USERS is in username:role format. Set SIMPLE_AUTH_MANAGER_ALL_ADMINS=false to have dedicated
    # roles. In that case, the password for each username will be printed in webserver logs.
    return {
        "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS": "admin:admin,viewer:viewer",
        "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS": "True",
    }

def _get_essential_airflow_api_auth_config() -> Dict[str, str]:

    """
    Retrieve the environment variables for Airflow's "api_auth" configuration section.

    :returns A dictionary containing the environment variables.
    """
    api_config: Dict[str, str] = {}
    api_config["AIRFLOW__API_AUTH__JWT_SECRET"] = os.environ.get("MWAA__CORE__FERNET_KEY")
    api_config["AIRFLOW__API_AUTH__JWT_ALGORITHM"] = "HS256"

    return api_config

def _get_essential_aiflow_execution_api_config() -> Dict[str, str]:

    """
    Retrieve the environment variables for Airflow's "execution_api" configuration section.

    :returns A dictionary containing the environment variables.
    """
    return {
        "AIRFLOW__EXECUTION_API__JWT_EXPIRATION_TIME": "86400"
    }

def _get_essential_airflow_triggerer_config() -> Dict[str, str]:
    """
    Retrieve the environment variables for Airflow's "triggerer" configuration section.

    We force-disable triggerer queues because MWAA runs a single triggerer
    without --queues CLI support. Enabling queues_enabled would cause all
    deferrable tasks to hang indefinitely.
    """
    return {
        "AIRFLOW__TRIGGERER__QUEUES_ENABLED": "False",
    }


def _get_essential_airflow_logging_config() -> Dict[str, str]:
    """
    Retrieve the environment variables for Airflow's "logging" configuration section.

    :returns A dictionary containing the environment variables.
    """
    config = {
        "AIRFLOW__LOGGING__LOGGING_CONFIG_CLASS": "mwaa.logging.config.LOGGING_CONFIG",
        "AIRFLOW__LOGGING__COLORED_CONSOLE_LOG": "False",
    }
    task_log_group_arn = os.environ.get("MWAA__LOGGING__AIRFLOW_TASK_LOG_GROUP_ARN")
    if not task_log_group_arn:
        return config
    config.update({
        # Fluent Bit ships logs/dag_processor to the DAG processing log group.
        "AIRFLOW__LOGGING__BASE_LOG_FOLDER": "/usr/local/airflow/logs/task",
        "AIRFLOW__LOGGING__DAG_PROCESSOR_CHILD_PROCESS_LOG_DIRECTORY": "/usr/local/airflow/logs/dag_processor",
        # Task, trigger and callback logs go to the Task log group.
        "AIRFLOW__LOGGING__REMOTE_LOGGING": "True",
        "AIRFLOW__LOGGING__REMOTE_BASE_LOG_FOLDER": f"cloudwatch://{task_log_group_arn}",
        # Use the execution role's credentials.
        "AIRFLOW__LOGGING__REMOTE_LOG_CONN_ID": "",
        "AIRFLOW__LOGGING__DELETE_LOCAL_LOGS": "True",
        "AIRFLOW__AWS__CLOUDWATCH_TASK_HANDLER_JSON_SERIALIZER": (
            "airflow.providers.amazon.aws.log.cloudwatch_task_handler.json_serialize"
        ),
    })
    return config


@cache
def _get_mwaa_cloudwatch_integration_config() -> Dict[str, str]:
    """
    Retrieve the environment variables required to enable CloudWatch Metrics integration.

    :returns A dictionary containing the environment variables.
    """
    enabled = (
        os.environ.get("MWAA__CLOUDWATCH_METRICS_INTEGRATION__ENABLED", "false").lower()
        == "true"
    )
    if not enabled:
        # MWAA CloudWatch Metrics integration isn't enabled.
        logging.info("MWAA CloudWatch Metrics integration is NOT enabled.")
        return {}

    logging.info("MWAA CloudWatch Metrics integration is enabled.")

    metrics_section = conf.getsection("metrics")
    if metrics_section is None:
        raise RuntimeError(
            "Unexpected error: couldn't find 'metrics' section in Airflow configuration."
        )
    metrics_defaults = {
        f"AIRFLOW__METRICS__{option.upper()}": conf.get_default_value("metrics", option)  # type: ignore
        for option in metrics_section.keys()
    }

    # In MWAA, we use the metrics for monitoring purposes, hence we don't allow the user
    # to override the Airflow configurations for metrics. However, we still give the
    # customer the ability to control metrics via the options below, which we process in
    # the sidecar. Hence, we save the customer-provided values for these metrics in a
    # volume that the sidecar has access to, but then force enable them in Airflow so
    # the latter always publish metrics.
    customer_config_path = os.environ.get(
        "MWAA__CLOUDWATCH_METRICS_INTEGRATION__CUSTOMER_CONFIG_PATH"
    )
    if customer_config_path:
        user_config = get_user_airflow_config()
        for option, default_value in [
            ("statsd_on", "True"),
            ("metrics_block_list", ""),
            ("metrics_allow_list", ""),
        ]:
            c = user_config.get(f"AIRFLOW__METRICS__{option.upper()}", default_value)
            config_path = os.path.join(customer_config_path, f"{option}.txt")
            try:
                with open(config_path, "w") as f:
                    print(c, file=f)  # type: ignore
            except:
                logger.error(
                    f"Failed to write {option} to {config_path}. This might "
                    f"result in metrics misconfiguration."
                )

    # In multi-team mode, Airflow tags team-owned resources' metrics with team_name, but plain
    # StatsD drops tags. Send them in the InfluxDB format, which the sidecar's CloudWatch agent
    # parses into per-team metrics, and block every tag except team_name.
    multi_team_enabled = os.environ.get("USE_MULTI_TEAM", "").lower() == "true"
    team_tags_config = {
        "AIRFLOW__METRICS__STATSD_INFLUXDB_ENABLED": "True",
        # Regexes matched against each tag key; a match blocks the tag.
        "AIRFLOW__METRICS__STATSD_DISABLED_TAGS": r"^(?!team_name$).*",
    } if multi_team_enabled else {}

    return {
        # We don't allow the user to change the metrics configuration as that can break
        # the integration with CloudWatch Metrics.
        **metrics_defaults,
        **team_tags_config,
        "AIRFLOW__METRICS__STATSD_ON": "True",
        "AIRFLOW__METRICS__STATSD_HOST": "localhost",
        "AIRFLOW__METRICS__STATSD_PORT": "8125",
        "AIRFLOW__METRICS__STATSD_PREFIX": "airflow",
        "AIRFLOW__METRICS__METRICS_BLOCK_LIST": "",
        "AIRFLOW__METRICS__METRICS_ALLOW_LIST": "",
    }


def _get_essential_airflow_scheduler_config() -> Dict[str, str]:
    """
    Retrieve the environment variables for Airflow's "scheduler" configuration section.

    :returns A dictionary containing the environment variables.
    """
    return {
        "AIRFLOW__SCHEDULER__STANDALONE_DAG_PROCESSOR": "True",
    }


def _get_opinionated_airflow_scheduler_config() -> Dict[str, str]:
    """
    Retrieve the environment variables for Airflow's "scheduler" configuration section.

    The difference between this and get_airflow_scheduler_config is that the config set
    here can be overridden by the user.

    :returns A dictionary containing the environment variables.
    """
    return {
        "AIRFLOW__SCHEDULER__SCHEDULE_AFTER_TASK_EXECUTION": "False",
        "AIRFLOW__SCHEDULER__TASK_QUEUED_TIMEOUT": "1800.0",
    }


def _get_opinionated_airflow_triggerer_config() -> Dict[str, str]:
    """
    Retrieve the environment variables for Airflow's "triggerer" configuration section.

    This config can be overridden by the user.

    :returns A dictionary containing the environment variables.
    """
    return {
        # For Airflow 3.5+; 3.4.1 has no such option. The triggerer's stdout already goes to the Scheduler log group.
        "AIRFLOW__TRIGGERER__WATCHER_LOG_TO_STDOUT": "False",
    }


def _get_opinionated_airflow_secrets_config() -> Dict[str, str]:
    """
    Retrieve the environment variables for Airflow's "secrets" configuration section.

    :returns A dictionary containing the environment variables.
    """
    connection_lookup_pattern = {"connections_lookup_pattern": "^(?!aws_default$).*$"}
    return {
        "AIRFLOW__SECRETS__BACKEND_KWARGS": json.dumps(connection_lookup_pattern),
        "AIRFLOW__WORKERS__SECRETS_BACKEND_KWARGS": json.dumps(connection_lookup_pattern),
    }

def _get_opinionated_airflow_usage_data_config() -> Dict[str, str]:
    """
    Retrieve the environment variables for Airflow's usage data configuration section.

    This config can be overridden by the user.

    :returns A dictionary containing the environment variables.
    """

    return {
        "AIRFLOW__USAGE_DATA_COLLECTION__ENABLED": "False",
    }


def _get_essential_airflow_webserver_config() -> Dict[str, str]:
    """
    Retrieve the environment variables for Airflow's "webserver" configuration section.

    :returns A dictionary containing the environment variables.
    """

    flask_secret_key = {}
    flask_secret_secret = os.environ.get("MWAA__WEBSERVER__SECRET")
    if flask_secret_secret:
        try:
            flask_secret_key = {
                "AIRFLOW__API__SECRET_KEY": json.loads(flask_secret_secret)[
                    "secret_key"
                ]
            }
        except:
            logger.warning(
                "Invalid value for the webserver secret key. Value not printed "
                "for security reasons.",
            )

    return {
        "AIRFLOW__FAB__CONFIG_FILE": "/python/mwaa/webserver/webserver_config.py",
        "AIRFLOW__FAB__COOKIE_SECURE": "true",
        "AIRFLOW__FAB__COOKIE_SAMESITE": "Lax",
        **flask_secret_key,
    }

def get_essential_airflow_config(executor_type: str) -> Dict[str, str]:
    """
    Retrieve the environment variables required to set Airflow configurations.

    These environment variables are essential and cannot be overridden by the customer.

    :param executor_type A string indicating the type of executor to use.

    :returns A dictionary containing the environment variables.
    """
    return {
        **_get_essential_airflow_executor_config(executor_type),
        **_get_essential_airflow_core_config(),
        **_get_essential_airflow_db_config(),
        **_get_essential_airflow_logging_config(),
        **_get_mwaa_cloudwatch_integration_config(),
        **_get_essential_airflow_scheduler_config(),
        **_get_essential_airflow_webserver_config(),
        **_get_essential_airflow_auth_config(),
        **_get_essential_airflow_api_auth_config(),
        **_get_essential_aiflow_execution_api_config(),
        **_get_essential_airflow_triggerer_config(),
    }


def get_opinionated_airflow_config() -> Dict[str, str]:
    """
    Retrieve the environment variables required to set Airflow configurations.

    These environment variables can be overridden by the customer.

    :returns A dictionary containing the environment variables.
    """
    return {
        **_get_opinionated_airflow_core_config(),
        **_get_opinionated_airflow_api_config(),
        **_get_opinionated_airflow_scheduler_config(),
        **_get_opinionated_airflow_triggerer_config(),
        **_get_opinionated_airflow_secrets_config(),
        **_get_opinionated_airflow_usage_data_config(),
        **_get_opinionated_airflow_db_config(),
    }
