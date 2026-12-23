"""
OpenLineage transports that ship with the MWAA image.

The image includes ``apache-airflow-providers-openlineage``. MWAA sets the
transport below when the customer turns on ``mwaa.enable_glue_lineage_transport``
and has no OpenLineage transport, connection, or config path of their own. Customer
configuration always takes priority.

- ``mwaa.lineage.glue_transport.GlueApiTransport`` posts each RunEvent and
  DatasetEvent to the AWS Glue ``PostLineageEvent`` API.
- ``mwaa.lineage.run_context_transport.AwsRunContextTransport`` adds the
  ``aws_runContext`` run facet to every event and hands it to a nested
  transport, e.g. the Glue one above.

Example ``openlineage.transport`` value:

    {
      "type": "mwaa.lineage.run_context_transport.AwsRunContextTransport",
      "transport": {"type": "mwaa.lineage.glue_transport.GlueApiTransport"}
    }

This package does not import ``openlineage`` at package import time.
"""

# TODO(glue-lineage-ga): Set to False, then delete with every check that reads
# it, once Glue ``PostLineageEvent`` is in public botocore. Until then MWAA
# verifies the installed SDK model has the operation before using it.
CHECK_PUBLIC_GLUE_LINEAGE_MODEL = True
