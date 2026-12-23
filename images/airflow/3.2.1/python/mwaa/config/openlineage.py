"""
Build MWAA's default OpenLineage environment configuration.

The customer-owned Airflow option ``mwaa.enable_glue_lineage_transport`` is the
master switch. Customers set it through an Airflow configuration option or a
startup script variable; it is off by default. A customer-owned transport,
connection, or config path disables the default. Other customer OpenLineage
settings remain and merge with the MWAA transport.
"""

from __future__ import annotations

# Python imports
import json
import logging
from collections.abc import Mapping

# Our imports
from mwaa.lineage import CHECK_PUBLIC_GLUE_LINEAGE_MODEL

logger = logging.getLogger("mwaa.entrypoint")

ENABLE_GLUE_LINEAGE_ENV = "AIRFLOW__MWAA__ENABLE_GLUE_LINEAGE_TRANSPORT"
OPENLINEAGE_TRANSPORT_ENV = "AIRFLOW__OPENLINEAGE__TRANSPORT"

_CUSTOMER_TRANSPORT_KEYS = frozenset(
    {
        "AIRFLOW__OPENLINEAGE__CONFIG_CONN_ID",
        "AIRFLOW__OPENLINEAGE__CONFIG_PATH",
        OPENLINEAGE_TRANSPORT_ENV,
        "OPENLINEAGE_CONFIG",
        "OPENLINEAGE_URL",
    }
)
# ``OPENLINEAGE_ENDPOINT`` and ``OPENLINEAGE_API_KEY`` only tune the legacy
# HTTP transport selected by ``OPENLINEAGE_URL``; they do not select one alone.
_CUSTOMER_TRANSPORT_PREFIX = "OPENLINEAGE__TRANSPORT"
_DEFAULT_TRANSPORT = {
    "type": "mwaa.lineage.run_context_transport.AwsRunContextTransport",
    "transport": {"type": "mwaa.lineage.glue_transport.GlueApiTransport"},
}
_GLUE_LINEAGE_OPERATION = "PostLineageEvent"


def _switch_value(source: Mapping[str, str]) -> str | None:
    """Return the master switch value from one source, ignoring key case."""
    for key, value in source.items():
        if key.upper() == ENABLE_GLUE_LINEAGE_ENV:
            return value
    return None


def _is_enabled(
    startup_script_environ: Mapping[str, str],
    user_airflow_config: Mapping[str, str],
) -> bool:
    """
    Return whether the customer turned the master switch on.

    Airflow configuration options win over startup script variables. Only
    ``true``, in any case, turns it on. Unset or any other value means off.
    """
    for source in (user_airflow_config, startup_script_environ):
        value = _switch_value(source)
        if value is not None:
            return str(value).strip().lower() == "true"
    return False


def _customer_transport_key(environ: Mapping[str, str]) -> str | None:
    """Return one customer setting that selects an OpenLineage transport."""
    for key in environ:
        normalized_key = key.upper()
        if normalized_key in _CUSTOMER_TRANSPORT_KEYS or (
            normalized_key == _CUSTOMER_TRANSPORT_PREFIX
            or normalized_key.startswith(f"{_CUSTOMER_TRANSPORT_PREFIX}__")
        ):
            return key
    return None


def _glue_lineage_api_available() -> bool:
    """Return whether the installed public botocore model supports Glue lineage."""
    # TODO(glue-lineage-ga): Remove this check once PostLineageEvent is in
    # public botocore. See CHECK_PUBLIC_GLUE_LINEAGE_MODEL.
    if not CHECK_PUBLIC_GLUE_LINEAGE_MODEL:
        return True
    try:
        from botocore.session import Session

        operations = Session().get_service_model("glue").operation_names
        return _GLUE_LINEAGE_OPERATION in operations
    except Exception as error:
        logger.warning(
            "Unable to inspect the installed Glue SDK model (%s); "
            "skipping MWAA OpenLineage defaults.",
            type(error).__name__,
        )
        return False


def get_default_openlineage_config(
    *,
    command: str,
    environ: Mapping[str, str],
    startup_script_environ: Mapping[str, str],
    user_airflow_config: Mapping[str, str],
) -> dict[str, str]:
    """
    Return MWAA's OpenLineage default when it is safe to add.

    The database migration command never needs lineage. For every other command,
    the master switch must be on, the public SDK must support the Glue operation,
    and no customer OpenLineage transport, connection, or config path may exist.
    """
    if command == "migrate-db" or not _is_enabled(
        startup_script_environ, user_airflow_config
    ):
        return {}

    sources = (
        ("container environment", environ),
        ("startup script", startup_script_environ),
        ("Airflow configuration", user_airflow_config),
    )
    for source_name, source in sources:
        key = _customer_transport_key(source)
        if key:
            logger.info(
                "OpenLineage transport is configured by the customer through %s (%s); "
                "skipping MWAA defaults.",
                source_name,
                key,
            )
            return {}

    if not _glue_lineage_api_available():
        logger.warning(
            "%s is enabled, but the installed AWS SDK lacks Glue lineage support; "
            "skipping MWAA OpenLineage defaults.",
            ENABLE_GLUE_LINEAGE_ENV,
        )
        return {}

    logger.info("Adding MWAA's default OpenLineage transport.")
    return {
        OPENLINEAGE_TRANSPORT_ENV: json.dumps(
            _DEFAULT_TRANSPORT,
            separators=(",", ":"),
            sort_keys=True,
        )
    }
