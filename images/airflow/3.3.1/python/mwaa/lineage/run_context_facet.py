"""
The ``aws_runContext`` OpenLineage run facet: where and as whom an MWAA run executed.

The facet records the AWS platform, account, region, and identity context for
Airflow events. Environment-wide fields are resolved from the container (STS
caller identity, region, account, and environment name); per-run fields are
passed in by
:class:`mwaa.lineage.run_context_transport.AwsRunContextTransport`.
"""

from __future__ import annotations

# Python imports
import functools
import logging
import os
from typing import Optional

# 3rd-party imports
import attr
from openlineage.client.facet_v2 import RunFacet

logger = logging.getLogger(__name__)

FACET_KEY = "aws_runContext"
_CONNECT_TIMEOUT_SECONDS = 5
_READ_TIMEOUT_SECONDS = 10
PLATFORM = "MWAA"
# The public repository root maps to this package directory. Replace ``main``
# with the merged external commit before release.
SCHEMA_URL = (
    "https://raw.githubusercontent.com/aws/amazon-mwaa-docker-images/"
    "main/"
    "spec/facets/1-0-0/AwsRunContextRunFacet.json"
    "#/$defs/AwsRunContextRunFacet"
)


@attr.define
class AwsIdentity:
    """Identity fields of the ``aws_runContext`` facet."""

    executionRole: Optional[str] = None
    submittedBy: Optional[str] = None


@attr.define
class AwsRunContextRunFacet(RunFacet):
    """The ``aws_runContext`` run facet."""

    accountId: Optional[str] = None
    region: Optional[str] = None
    platform: str = PLATFORM
    resourceId: Optional[str] = None
    platformRunId: Optional[str] = None
    identity: Optional[AwsIdentity] = None

    @staticmethod
    def _get_schema() -> str:
        return SCHEMA_URL


@functools.lru_cache(maxsize=1)
def _caller_identity() -> dict:
    # Cached per process on success only: lru_cache does not cache exceptions, so
    # a transient STS failure is retried on the next event.
    import boto3
    from botocore.config import Config as BotoConfig

    # Short timeouts keep a slow STS endpoint from holding a provider worker.
    config = BotoConfig(
        retries={"mode": "standard", "max_attempts": 3},
        connect_timeout=_CONNECT_TIMEOUT_SECONDS,
        read_timeout=_READ_TIMEOUT_SECONDS,
    )
    return boto3.client(
        "sts", region_name=_region(), config=config
    ).get_caller_identity()


def _safe_caller_identity() -> dict:
    try:
        return _caller_identity()
    except Exception as error:
        logger.warning(
            "aws_runContext: STS caller identity lookup failed (%s)",
            type(error).__name__,
        )
        return {}


def _region() -> Optional[str]:
    return os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")


@functools.lru_cache(maxsize=8)
def _partition(region: str) -> Optional[str]:
    # Never hardcode "aws": MWAA runs in aws-cn, aws-us-gov, and other partitions.
    import boto3

    return boto3.Session().get_partition_for_region(region)


def _resource_id(account_id: Optional[str]) -> Optional[str]:
    """
    Return the MWAA environment ARN, built from the container environment.

    Uses ``CUSTOMER_ACCOUNT_ID`` when set, else the STS account. Returns ``None``
    when any part is missing or the partition cannot be resolved.
    """
    region = _region()
    account = os.environ.get("CUSTOMER_ACCOUNT_ID") or account_id
    name = os.environ.get("AIRFLOW_ENV_NAME")
    if not (region and account and name):
        return None
    try:
        partition = _partition(region)
    except Exception as error:
        logger.warning(
            "aws_runContext: partition lookup failed (%s)", type(error).__name__
        )
        return None
    if not partition:
        return None
    return f"arn:{partition}:airflow:{region}:{account}:environment/{name}"


def build_aws_run_context(
    platform_run_id: Optional[str] = None, submitted_by: Optional[str] = None
) -> AwsRunContextRunFacet:
    """
    Build the facet from the container environment plus the given per-run fields.

    An STS failure leaves the account and execution role fields as ``None``
    instead of raising.
    """
    identity = _safe_caller_identity()
    return AwsRunContextRunFacet(
        accountId=identity.get("Account"),
        region=_region(),
        resourceId=_resource_id(identity.get("Account")),
        platformRunId=platform_run_id,
        identity=AwsIdentity(
            executionRole=identity.get("Arn"),
            submittedBy=submitted_by,
        ),
    )
