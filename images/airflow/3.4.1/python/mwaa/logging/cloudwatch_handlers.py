"""
This module contain multiple log handlers to support integration with CloudWatch Logs.

It contains the BaseLogHandler class, which has some common functionality needed by
all of the handlers. It also contains a couple other handlers for different log
categories, e.g. SubprocessLogHandler for handling scheduler/worker/etc logs, and so on.

Task, trigger and callback logs are written and read by Airflow's remote logging, with the
Amazon provider's CloudWatch handler (see _get_essential_airflow_logging_config), through
MwaaCloudWatchRemoteLogIO. With non-critical logging, FluentBitRemoteLogIO sends its writes to the
local Fluent Bit instead.
"""

# Python imports
from collections import OrderedDict
import json
import logging
import os
import re
import sys
import threading
import traceback

# 3rd party imports
from airflow.providers.amazon import __version__ as AMAZON_PROVIDER_VERSION
from airflow.providers.amazon.aws.log.cloudwatch_task_handler import CloudWatchRemoteLogIO
from airflow.utils.helpers import parse_template_string
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.state import TaskInstanceState
import attrs
from botocore.exceptions import BotoCoreError, ClientError
from mypy_boto3_logs.client import CloudWatchLogsClient
from packaging.version import Version
from typing import Dict
import boto3
import socket
import time
import watchtower

# Our imports
from mwaa.logging.fork_safe_handler import ForkSafeFluentHandler
from mwaa.logging.utils import parse_arn, throttle
from mwaa.utils.statsd import get_statsd

USE_NON_CRITICAL_LOGGING = os.environ.get('USE_NON_CRITICAL_LOGGING', 'false')

LOG_GROUP_INIT_WAIT_SECONDS = 900
ERROR_REPORTING_WAIT_SECONDS = 60

# Batch size for the emitted counter: we accumulate locally and flush to StatsD
# every N records to avoid doubling the UDP packet rate at high throughput.
_EMITTED_BATCH_SIZE = 100
# Time-based flush interval (seconds) for the emitted counter: ensures low-volume
# sources still report metrics regularly for pattern observation.
_EMITTED_FLUSH_INTERVAL_SECONDS = 60


def _make_overflow_handlers(logs_source: str):
    """
    Create queue_overflow_handler and buffer_overflow_handler callbacks for a
    ForkSafeFluentHandler instance.

    These callbacks emit StatsD metrics when the fluent sender drops log records,
    giving us visibility into log loss from the Python side of the NCL pipeline.

    Args:
        logs_source: Identifies the log source (e.g. "scheduler", "task") for the
            metric name: mwaa.logging.{logs_source}.ncl_queue_evicted_records, etc.

    Returns:
        (queue_overflow_handler, buffer_overflow_handler) tuple of callables.
    """
    stats = get_statsd()

    def queue_overflow_handler(discarded_bytes):
        """Called once per eviction when the circular queue is full."""
        stats.incr(f"mwaa.logging.{logs_source}.ncl_queue_evicted_records", 1)

    def buffer_overflow_handler(pendings):
        """Called when the TCP send buffer exceeds bufmax after a socket failure."""
        stats.incr(f"mwaa.logging.{logs_source}.ncl_buffer_overflow", 1)
        stats.incr(f"mwaa.logging.{logs_source}.ncl_buffer_overflow_bytes", len(pendings))

    return queue_overflow_handler, buffer_overflow_handler



# fmt: off
# IMPORTANT NOTE: The time complexity of log inspection is O(M*N) where M is the number
# of logs and N is the number of log patterns. As such, each new pattern added will
# increase the time complexity by O(M), which could be substantial adition for noisy
# environments. Care should, thus, be taken to only add the really important patterns.
# Additionally, there is no reason why we shouldn't add those
_PATTERNS = [
    # psycopg2.OperationalError
    (re.compile(r"psycopg2\.OperationalError"), "psycopg2"),
    # Timeout errors
    (re.compile( r"airflow\.exceptions\.AirflowTaskTimeout: DagBag import timeout for .+ after"), "DagImportTimeout"),
    (re.compile(r"airflow\.exceptions\.AirflowTaskTimeout"), "TaskTimeout"),
    # base_executor.py
    (re.compile(r"could not queue task"), "TaskQueueingFailure"),
    # celery_executor.py
    (re.compile(r"Adopted tasks were still pending after"), "AdoptedTaskStillPending"),
    (re.compile(r"Celery command failed on host:"), "CeleryCommandFailure"),
    (re.compile(r"Failed to execute task"), "CeleryTaskExecutionFailure"),
    (re.compile(r"execute_command encountered a CalledProcessError"), "ExecuteCommandCalledProcessError"),
    # dag_processing.py
    (re.compile( r"DagFileProcessorManager \(PID=.+\) last sent a heartbeat .+ seconds ago! Restarting it"), "DagFileProcessorManagerNoHeartbeat"),
    # dagrun.py
    (re.compile(r"Marking run .+ failed"), "DagRunFailure"),
    (re.compile(r"Deadlock; marking run .+ failed"), "DagRunDeadlock"),
    # taskinstance.py
    (re.compile(r"Recording the task instance as FAILED"), "TaskInstanceFailure"),
    # taskinstance.py and local_task_job.py
    (re.compile(r"Received SIGTERM\. Terminating subprocesses."), "SIGTERM"),
    # scheduler_job.py
    (re.compile(r"Couldn\'t find dag .+ in DagBag/DB!"), "DagNotFound"),
    (re.compile(r"Execution date is in future:"), "ExecutionDateInFuture"),
    # standard_task_runner.py
    (re.compile( r"Job .+ was killed before it finished (likely due to running out of memory)"), "JobKilled"),
]
# fmt: on


class BaseLogHandler(logging.Handler):
    """Shared functionality across our internal CloudWatch log handlers."""

    def __init__(self, log_group_arn: str, kms_key_arn: str | None, enabled: bool):
        """
        Initialize the instance.

        Arguments:
            log_group_arn - The ARN of the log group where logs will be published.
            kms_key_arn - The ARN of the KMS key to use when creating the log group
              if necessary.
            enabled - Whether this handler is actually enabled, or just does nothing.
              This makes it easier to control enabling and disabling logging without
              much changes to the logging configuration.
        """
        self.log_group_arn = log_group_arn
        self.kms_key_arn = kms_key_arn
        self.enabled = enabled
        if not self.enabled:
            self._print(
                "CloudWatch logging is disabled for %s" % self.__class__.__name__
            )
        self.log_group_name, self.region_name = parse_arn(log_group_arn)
        self.handler = None
        self.logs_source = "Unknown"
        self.NON_CRITICAL_LOGGING_ENABLED = USE_NON_CRITICAL_LOGGING.lower() == 'true'
        self.log_stream = None

        # TODO Find a nice and unambiguous solution to the craziness of super() and MRO.
        logging.Handler.__init__(self)

        self.stats = get_statsd()
        # Batched emitted counter: accumulate locally, flush to StatsD every
        # _EMITTED_BATCH_SIZE records or _EMITTED_FLUSH_INTERVAL_SECONDS,
        # whichever comes first. Avoids excessive UDP packet rate at high
        # throughput while still providing regular data points for low-volume sources.
        self._emitted_count = 0
        self._last_emitted_flush = time.time()

    def create_cloudwatch_handler(
        self,
        stream_name: str,
        logs_source: str,
        send_interval_seconds: int = 10,
        use_queues: bool = True,
    ):
        """
        Create the underlying Watchtower handler that we use to publish logs.

        Arguments:
            stream_name - The name of the log stream to publish logs under.
            logs_source - A string identifying the source the logs are coming from, e.g.
              "scheduler". This is used when publishing metrics about logging.
            send_interval_seconds - The interval at which to send logs to CloudWatch.
            use_queues - Whether to use batching to publish logs or not. This is usually
              desired for efficiency, but can have certain problems when used with
              multiprocessing. Use with extra care.
        """
        logs_client: CloudWatchLogsClient = boto3.client("logs")  # type: ignore

        self.logs_source = logs_source
        self.log_stream = stream_name

        if self.enabled and self.NON_CRITICAL_LOGGING_ENABLED:
            queue_overflow_handler, buffer_overflow_handler = _make_overflow_handlers(logs_source)
            self.handler = ForkSafeFluentHandler(
                'customer.logs',
                host='localhost',
                port=24224,
                queue_maxsize=50000,
                queue_circular=True,
                queue_overflow_handler=queue_overflow_handler,
                buffer_overflow_handler=buffer_overflow_handler,
                # Nanosecond precision to prevent whole-second ties in timestamp, which causes out of order logs in CloudWatch.
                nanosecond_precision=True,
            )
            if self.formatter:
                # Wrap the existing formatter to add routing fields
                original_formatter = self.formatter

                log_group = self.log_group_name
                log_stream = self.log_stream

                class RoutingFormatter(logging.Formatter):
                    def format(self, record) -> Dict[str, str]:  # type: ignore[override]
                        # Get the original formatted message
                        formatted_msg = original_formatter.format(record)
                        # Return dict with both the original format and routing fields
                        return {
                            'log_group': log_group,
                            'log_stream': log_stream,
                            'message': formatted_msg
                        }
                self.handler.setFormatter(RoutingFormatter())
            else:
                log_group = self.log_group_name
                log_stream = self.log_stream
                # If no formatter exists, use a basic one with routing fields
                class DefaultRoutingFormatter(logging.Formatter):
                    def format(self, record) -> Dict[str, str]:  # type: ignore[override]
                        return {
                            'log_group': log_group,
                            'log_stream': log_stream,
                            'message': record.getMessage()
                        }
                self.handler.setFormatter(DefaultRoutingFormatter())

        elif self.enabled:
            self.handler = watchtower.CloudWatchLogHandler(
                log_group_name=self.log_group_name,
                log_stream_name=stream_name,
                boto3_client=logs_client,
                use_queues=use_queues,
                send_interval=send_interval_seconds,
                create_log_group=False,
            )
            if self.formatter:
                self.handler.setFormatter(self.formatter)
        self.logs_source = logs_source

    def close(self):
        """Close the log handler (by closing the underlying log handler)."""
        if self.handler is not None:
            # Flush any remaining emitted count before closing.
            if self._emitted_count > 0:
                self.stats.incr(f"mwaa.logging.{self.logs_source}.ncl_emitted_records", self._emitted_count)
                self._emitted_count = 0
            self.handler.close()
            self.handler = None

    @throttle(ERROR_REPORTING_WAIT_SECONDS)
    def _report_logging_error(self, msg: str):
        """
        Report an error related to logging.

        This method is used to report an error related to logging, along with the
        stack information to aid with debugging. This method is throttled to avoid
        logs pollution.

        Arguments:
            msg - The error message to report.
        """
        self._print(f"MWAA logging error: {msg}")
        exc_type, exc_value, exc_traceback = sys.exc_info()
        traceback.print_exception(exc_type, exc_value, exc_traceback)

    def _print(self, msg: str):
        print(msg)

    def emit(self, record: logging.LogRecord):
        """
        Emit log records.

        Arguments:
            record - The log record to emit.
        """
        if self.handler:
            # This is a potentially noisy warning that we started seeing because we
            # are still not using pattern matching for metrics allow/block-listing.
            # As a temporary work-around, we are dropping these messages at the handler
            # level. We should, however, fix this issue by setting to True the
            # `metrics_use_pattern_match` flag.
            # More context: https://github.com/aws/amazon-mwaa-docker-images/issues/98
            if "The basic metric validator will be deprecated" in record.getMessage():
                return
            if record.levelno >= logging.getLevelName(
                    os.environ.get(f"MWAA__LOGGING__AIRFLOW_{self.logs_source.upper()}_LOG_LEVEL", "INFO")):
                try:
                    self.handler.emit(record)  # type: ignore
                    self.sniff_errors(record)
                    # Batch the emitted metric to avoid flooding StatsD with per-record packets.
                    # Flush on count threshold OR time interval, whichever comes first.
                    self._emitted_count += 1
                    if self._emitted_count >= _EMITTED_BATCH_SIZE or \
                            (time.time() - self._last_emitted_flush) >= _EMITTED_FLUSH_INTERVAL_SECONDS:
                        self.stats.incr(f"mwaa.logging.{self.logs_source}.ncl_emitted_records", self._emitted_count)
                        self._emitted_count = 0
                        self._last_emitted_flush = time.time()
                except Exception:
                    self.stats.incr(f"mwaa.logging.{self.logs_source}.emit_error", 1)
                    self._report_logging_error("Failed to emit log record.")

    def sniff_errors(self, record: logging.LogRecord):
        """
        Check the content of the logs for known errors and report them as metrics.

        Privacy Note: The logs here are customer logs and, thus, we cannot store them,
        so we only check them against a predefined list of Airflow errors and report a
        metric.

        :param record: The log record being sniffed.
        """

        if not hasattr(record, "message"):
            return

        for pattern, metric_dim in _PATTERNS:
            if pattern.search(record.message):
                self.stats.incr(f"mwaa.error_log.{self.logs_source}.{metric_dim}")
                break

    def flush(self):
        """Flush remaining log records."""
        if not self.handler:
            return
        try:
            # Flush any remaining emitted count.
            if self._emitted_count > 0:
                self.stats.incr(f"mwaa.logging.{self.logs_source}.ncl_emitted_records", self._emitted_count)
                self._emitted_count = 0
            self.handler.flush()
        except Exception:
            self.stats.incr(f"mwaa.logging.{self.logs_source}.flush_error", 1)
            self._report_logging_error("Failed to flush log records.")

class DagProcessorManagerLogHandler(BaseLogHandler):
    """
    A log handler for logs generated by Airflow's DAG Processor Manager.

    The DAG Processor Manager is represented by the DagFileProcessorProcess class from
    Airflow ([1]), and shouldn't be confused with the DagFileProcessorProcess class [2]
    which is responsible for processing a single DAG file.

    [1] https://github.com/apache/airflow/blob/2.9.2/airflow/dag_processing/manager.py#L331
    [2] https://github.com/apache/airflow/blob/2.9.2/airflow/dag_processing/processor.py#L69
    """

    def __init__(
        self, log_group_arn: str, kms_key_arn: str, stream_name: str, enabled: bool
    ):
        """
        Initialize the instance.

        Arguments:
            log_group_arn - The ARN of the log group where logs will be published.
            kms_key_arn - The ARN of the KMS key to use when creating the log group
              if necessary.
            stream_name - The name of the stream under which logs will be published.
            enabled - Whether this handler is actually enabled, or just does nothing.
              This makes it easier to control enabling and disabling logging without
              much changes to the logging configuration.

        [1] https://airflow.apache.org/docs/apache-airflow/2.9.2/configurations-ref.html#config-logging-log-processor-filename-template
        """
        super().__init__(log_group_arn, kms_key_arn, enabled)
        self.create_cloudwatch_handler(stream_name, "DAGProcessorManager")

    def _print(self, msg: str):
        # The DAG processing loggers are not started in the same way that the Web
        # Server, Scheduler, Worker are (which are standalone processes we start and
        # control). Instead, the DAG Processor is started from within Airflow code.  All
        # of the output from that process is captured and fed to logging. So if the
        # logger itself emits logs, it creates a cycle.
        pass


class DagProcessingLogHandler(BaseLogHandler):
    """
    A log handler for logs generated during processing of a certain DAG.

    This shouldn't be confused with the DagProcessorManagerLogHandler class. See the
    documentation on the latter class for more information.
    """

    def __init__(
        self,
        log_group_arn: str,
        kms_key_arn: str | None,
        stream_name_template: str,
        enabled: bool,
    ):
        """
        Initialize the instance.

        Arguments:
            log_group_arn - The ARN of the log group where logs will be published.
            kms_key_arn - The ARN of the KMS key to use when creating the log group
              if necessary.
            stream_name_template - The template to use for generating the stream name.
              Currently, in the config.py file, we pass the
              "[logging] LOG_PROCESSOR_FILENAME_TEMPLATE" Airflow configuration [1].
            enabled - Whether this handler is actually enabled, or just does nothing.
              This makes it easier to control enabling and disabling logging without
              much changes to the logging configuration.

        [1] https://airflow.apache.org/docs/apache-airflow/2.9.2/configurations-ref.html#config-logging-log-processor-filename-template
        """
        super().__init__(log_group_arn, kms_key_arn, enabled)

        self.stream_name_template, self.filename_jinja_template = parse_template_string(
            stream_name_template
        )

    def set_context(self, filename: str):
        """
        Provide context to the logger.

        This method is called by Airflow to provide the necessary context to configure
        the handler. In this case, Airflow is passing us the name of the DAG file being
        processed.

        :param filename: The name of the DAG file being processed.
        """
        stream_name = self._render_filename(filename)
        self.create_cloudwatch_handler(
            stream_name,
            logs_source="DAGProcessing",
            # cannot use queues/batching with DAG processing, since the DAG processor
            # process gets terminated without properly calling the flush() method on the
            # handler (most probably due to some multi-threading-related complexity.),
            # resulting in losing logs.
            use_queues=False,
        )

    def _render_filename(self, filename: str) -> str:
        filename = os.path.basename(filename)

        if self.filename_jinja_template:
            formatted_filename = self.filename_jinja_template.render(filename=filename)
        elif self.stream_name_template:
            formatted_filename = self.stream_name_template.format(filename=filename)
        else:
            # Not expected to be run, but covering all bases.
            formatted_filename = filename

        return "scheduler_" + formatted_filename

    def _print(self, msg: str):
        # The DAG processing loggers are not started in the same way that the Web
        # Server, Scheduler, Worker are (which are standalone processes we start and
        # control). Instead, the DAG Processor is started from within Airflow code.  All
        # of the output from that process is captured and fed to logging. So if the
        # logger itself emits logs, it creates a cycle.
        pass


class SubprocessLogHandler(BaseLogHandler):
    """
    A log handler for logs generated by subprocesses we run.

    This handler is used when standard Python logging mechanisms are not directly
    applicable, such as for logs from scheduler, worker, and other similar components.
    In such scenarios, we create a sub-process, capture its stdout and stderr, and push
    them to CloudWatch Logs. In contrast, for logs related to task execution or DAG
    processing, Airflow has a dedicated logger name that we can just define a logger
    for and we are all set.

    Hence, in summary, if we want to capture logs which are known to be generated via
    some Python loggers, then we shouldn't use this class, and instead out for one of
    the other classes in this module, or create a new one. If, however, we want to
    capture logs for a subprocess, e.g. scheduler, then we need to use this handler.
    """

    def __init__(
        self,
        log_group_arn: str,
        kms_key_arn: str,
        stream_name_prefix: str,
        logs_source: str,
        enabled: bool,
        log_formatter: logging.Formatter | None = None,
    ):
        """
        Initialize the instance.

        Arguments:
            log_group_arn - The ARN of the log group where logs will be published.
            kms_key_arn - The ARN of the KMS key to use when creating the log group
              if necessary.
            stream_name_prefix - The template to use for generating the stream name.
              Currently, in the config.py file, we pass the
              "[logging] LOG_PROCESSOR_FILENAME_TEMPLATE" Airflow configuration [1].
            logs_source - A string identifying the source the logs are coming from, e.g.
              "scheduler". This is used when publishing metrics about logging.
            enabled - Whether this handler is actually enabled, or just does nothing.
              This makes it easier to control enabling and disabling logging without
              much changes to the logging configuration.
        """
        super().__init__(log_group_arn, kms_key_arn, enabled)
        self.formatter = log_formatter
        hostname = socket.gethostname()
        epoch = time.time()
        # Use hostname and epoch timestamp as a combined primary key for stream name.
        # The hostname is very helpful for mapping between task logs and the worker that
        # executed the task. But the ECS Fargate hostnames (which are just an IP) are
        # not guaranteed unique and may be reused so include an epoch for uniqueness and
        # easy sorting chronologically.
        _stream_name = "%s_%s_%s.log" % (stream_name_prefix, hostname, epoch)
        self.create_cloudwatch_handler(_stream_name, logs_source)


_PROVIDER_FIELDS = attrs.fields_dict(CloudWatchRemoteLogIO)
# From 9.43.0, the provider reads a task's trigger streams itself.
_PROVIDER_READS_TRIGGER_STREAMS = Version(AMAZON_PROVIDER_VERSION).release >= (9, 43)


_NO_WRITES = logging.NullHandler()

TASK_LOGGING_DISABLED_MESSAGE = (
    "No log was recorded for this task try because task logging is disabled. "
    "Logs from task runs while task logging was enabled are still shown. "
    "Enable task logging to record logs for future task runs."
)


def _log_level(level):
    return logging.getLevelNamesMapping()[level.upper()] if isinstance(level, str) else level


@attrs.define(kw_only=True, slots=False)
class MwaaCloudWatchRemoteLogIO(CloudWatchRemoteLogIO):
    """CloudWatchRemoteLogIO with the options the installed Amazon provider lacks."""

    if "log_level" not in _PROVIDER_FIELDS:
        log_level: int = attrs.field(default=logging.NOTSET, converter=_log_level)
    if "write_to_cloudwatch" not in _PROVIDER_FIELDS:
        write_to_cloudwatch: bool = True

    if "log_level" not in _PROVIDER_FIELDS or "write_to_cloudwatch" not in _PROVIDER_FIELDS:

        @property
        def handler(self):  # type: ignore[override]
            """Drop records below the Task log level; no handler when task logging is disabled."""
            if not self.write_to_cloudwatch:
                return _NO_WRITES
            handler = super().handler
            if "log_level" not in _PROVIDER_FIELDS and self._at_log_level not in handler.filters:
                handler.addFilter(self._at_log_level)
            return handler

        def _at_log_level(self, record):
            return record.levelno >= self.log_level

    _mwaa_stream_names: OrderedDict = attrs.field(init=False, factory=OrderedDict, repr=False)
    _mwaa_stream_names_lock: threading.Lock = attrs.field(init=False, factory=threading.Lock, repr=False, eq=False)

    def stream(self, relative_path, ti, **kwargs):  # type: ignore[override]
        """Read a task's log, including its trigger's streams."""
        if not self.write_to_cloudwatch and not relative_path.endswith("/"):
            try:
                written = self._mwaa_list_stream_names(relative_path, ti, None)
            except (ClientError, BotoCoreError):
                written = True
            if not written:
                return (
                    [f"Reading remote log from Cloudwatch log_group: {self.log_group} log_stream: {relative_path}"],
                    [(line for line in [json.dumps({"event": TASK_LOGGING_DISABLED_MESSAGE})])],
                )
        if _PROVIDER_READS_TRIGGER_STREAMS:
            messages, logs = super().stream(relative_path, ti, **kwargs)
            return self._with_live_trigger_log(relative_path, ti, messages, logs, **kwargs)
        return self._stream_with_trigger_logs(relative_path, ti)

    def _with_live_trigger_log(self, relative_path, ti, messages, logs, **kwargs):
        """Add a deferred task's live trigger stream if the provider left it for the triggerer to serve."""
        job = getattr(ti, "triggerer_job", None) if getattr(ti, "state", None) == TaskInstanceState.DEFERRED else None
        if job is None or relative_path.endswith("/"):
            return messages, logs
        live = FileTaskHandler.add_triggerer_suffix(relative_path, job_id=job.id).replace(":", "_")
        if any(message.endswith(f" log_stream: {live}") for message in messages):
            return messages, logs
        try:
            if live not in self._mwaa_list_stream_names(relative_path, ti, job.id):
                return messages, logs
        except (ClientError, BotoCoreError):
            return messages, logs
        live_messages, live_logs = super().stream(live, None, **kwargs)
        return messages + live_messages, logs + live_logs

    def upload(self, path, ti=None):  # type: ignore[override]
        """
        Delete the local log as when task logging is enabled, and keep the IO open.

        The provider keeps the local log when nothing is written to CloudWatch, for a shipper that reads it, but MWAA
        neither reads nor ships it, so keeping it only fills the disk.

        The provider also marks the IO closed, so that it no longer rebuilds a handler that something shut down. But one
        IO writes the logs of every task and trigger a process runs, so after the first upload, e.g. the first trigger
        to finish in the triggerer, every later line would be dropped.
        """
        write_to_cloudwatch, self.write_to_cloudwatch = self.write_to_cloudwatch, True
        try:
            super().upload(path, ti)
        finally:
            self.write_to_cloudwatch = write_to_cloudwatch
            self._closed = False

    if not _PROVIDER_READS_TRIGGER_STREAMS:
        def _stream_with_trigger_logs(self, relative_path, ti):
            state = getattr(ti, "state", None)
            if ti is None or (state == TaskInstanceState.RUNNING and getattr(ti, "next_method", None) is None):
                return super().stream(relative_path, ti)
            job = getattr(ti, "triggerer_job", None) if state == TaskInstanceState.DEFERRED else None
            job_id = job.id if job else None
            messages, logs = [], []
            try:
                names = self._mwaa_list_stream_names(relative_path, ti, job_id) or [relative_path]
            except (ClientError, BotoCoreError) as e:
                messages.append(f"Could not list Cloudwatch log streams under {relative_path}: {e}")
                names = [relative_path]
            for name in names:
                name_messages, name_logs = super().stream(name, ti)
                messages += name_messages
                logs += name_logs
            return messages, logs

    def _mwaa_list_stream_names(self, relative_path, ti, job_id):
        key = (relative_path, getattr(ti, "try_number", None), getattr(ti, "state", None), job_id)
        with self._mwaa_stream_names_lock:
            cached = self._mwaa_stream_names.get(key)
        # Until the trigger logs its first line, its stream doesn't exist, so list again.
        live = job_id and FileTaskHandler.add_triggerer_suffix(relative_path, job_id=job_id).replace(":", "_")
        if cached and time.monotonic() - cached[0] < 60 and (not live or live in cached[1]):
            return cached[1]
        pages = self.hook.conn.get_paginator("describe_log_streams").paginate(  # type: ignore[union-attr]
            logGroupName=self.log_group, logStreamNamePrefix=relative_path.replace(":", "_")
        )
        names = [log_stream["logStreamName"] for page in pages for log_stream in page["logStreams"]]
        with self._mwaa_stream_names_lock:
            self._mwaa_stream_names[key] = (time.monotonic(), names)
            while len(self._mwaa_stream_names) > 1024:
                self._mwaa_stream_names.popitem(last=False)
        return names


class TaskLogHandler(FileTaskHandler):
    """
    Task handler that doesn't fetch the logs served by the worker or the triggerer.

    For a running or deferred task, Airflow also asks the worker or the triggerer for the log it serves. MWAA's
    webserver can't reach either, so each read would wait out the connect timeout and show the error, while the same
    lines are read from CloudWatch.
    """

    def _read_from_logs_server(self, ti, worker_log_rel_path):  # type: ignore[override]
        return [], []


class FluentBitRemoteLogIO(MwaaCloudWatchRemoteLogIO):
    """Writes task logs through the local Fluent Bit."""

    def _build_handler(self):  # type: ignore[override]
        queue_overflow_handler, buffer_overflow_handler = _make_overflow_handlers("Task")
        _handler = ForkSafeFluentHandler(
            'customer.task.logs',
            host='localhost',
            port=24224,
            queue_maxsize=50000,
            queue_circular=True,
            queue_overflow_handler=queue_overflow_handler,
            buffer_overflow_handler=buffer_overflow_handler,
            # Nanosecond precision to prevent whole-second ties in timestamp, which causes out of order logs in CloudWatch.
            nanosecond_precision=True,
        )
        # Set per record by the provider's processor.
        _handler.log_stream_name = ""
        # A closed Fluent handler reopens by itself, so the provider never needs to rebuild it.
        _handler.shutting_down = False
        log_group = self.log_group

        class _TaskRoutingFormatter(logging.Formatter):
            def format(self, record) -> Dict[str, str]:  # type: ignore[override]
                return {
                    'log_group': log_group,
                    'log_stream': _handler.log_stream_name,
                    'message': json.dumps(record.msg, default=str) if isinstance(record.msg, dict) else record.getMessage(),
                }

        _handler.setFormatter(_TaskRoutingFormatter())

        # Count the records sent to Fluent Bit in batches, and count a failed send instead of raising it.
        stats = get_statsd()
        fluent_emit, fluent_flush = _handler.emit, _handler.flush
        emitted, last_report = 0, time.time()

        def report_emitted():
            nonlocal emitted, last_report
            if emitted:
                stats.incr("mwaa.logging.Task.ncl_emitted_records", emitted)
            emitted, last_report = 0, time.time()

        def emit(record):
            nonlocal emitted
            try:
                fluent_emit(record)
            except Exception:
                stats.incr("mwaa.logging.Task.emit_error", 1)
                return
            emitted += 1
            if emitted >= _EMITTED_BATCH_SIZE or time.time() - last_report >= _EMITTED_FLUSH_INTERVAL_SECONDS:
                report_emitted()

        def flush():
            report_emitted()
            fluent_flush()

        _handler.emit, _handler.flush = emit, flush
        return _handler


def mwaa_remote_task_log(remote_task_log):
    """Replace the provider's CloudWatch log IO with MWAA's."""
    if type(remote_task_log) is not CloudWatchRemoteLogIO:
        return remote_task_log
    cls = FluentBitRemoteLogIO if USE_NON_CRITICAL_LOGGING.lower() == 'true' else MwaaCloudWatchRemoteLogIO
    return cls(**{
        **attrs.asdict(remote_task_log, recurse=False, filter=lambda a, _: a.init),
        'log_level': os.environ.get('MWAA__LOGGING__AIRFLOW_TASK_LOG_LEVEL', 'INFO'),
        'write_to_cloudwatch': os.environ.get('MWAA__LOGGING__AIRFLOW_TASK_LOGS_ENABLED', 'false').lower() == 'true',
    })
