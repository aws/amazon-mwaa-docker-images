import json
import logging
import time
import pytest
import os
import importlib
from pathlib import Path
import types
from datetime import datetime, timezone, timedelta
from unittest.mock import patch, Mock, MagicMock, ANY, call

import attrs

from mwaa.config.setup_environment import (
    setup_environment_variables,
    _execute_startup_script,
    _export_env_variables,
    _is_protected_os_environ,
)
from mwaa.subprocess.subprocess import Subprocess
from mwaa.logging.cloudwatch_handlers import (
    BaseLogHandler,
    SubprocessLogHandler,
    DagProcessorManagerLogHandler,
    DagProcessingLogHandler,
)

print(BaseLogHandler.__init__.__code__.co_varnames)

@pytest.fixture
def mock_handler():
    return Mock()

@pytest.fixture
def mock_boto3_client():
    with patch('boto3.client') as mock:
        yield mock

@pytest.fixture
def mock_watchtower():
    with patch('mwaa.logging.cloudwatch_handlers.watchtower.CloudWatchLogHandler') as mock:
        yield mock

@pytest.fixture
def mock_fluent():
    with patch('mwaa.logging.fork_safe_handler.ForkSafeFluentHandler') as mock:
        yield mock

@pytest.fixture(autouse=True)
def reload_module():
    import importlib
    import mwaa.logging.cloudwatch_handlers
    importlib.reload(mwaa.logging.cloudwatch_handlers)

@pytest.fixture
def base_logger(mock_handler):
    logger = BaseLogHandler(
        log_group_arn="arn:aws:logs:region:account:log-group:test",
        kms_key_arn="arn:aws:kms:region:account:key/test",
        enabled=True
    )
    logger.handler = mock_handler
    logger.stats = Mock()
    return logger


def test_emit_skips_deprecated_metric_message(base_logger):
    record = logging.LogRecord(
        name="test",
        level=logging.INFO,
        pathname="",
        lineno=0,
        msg="The basic metric validator will be deprecated",
        args=(),
        exc_info=None
    )

    base_logger.emit(record)
    base_logger.handler.emit.assert_not_called()


def test_emit_handles_normal_message(base_logger):
    record = logging.LogRecord(
        name="test",
        level=logging.INFO,
        pathname="",
        lineno=0,
        msg="Normal message",
        args=(),
        exc_info=None
    )

    with patch.dict(os.environ, {'MWAA__LOGGING__AIRFLOW_TEST_LOG_LEVEL': 'INFO'}):
        base_logger.emit(record)
        base_logger.handler.emit.assert_called_once_with(record)


def test_emit_respects_log_level(base_logger):
    record = logging.LogRecord(
        name="test",
        level=logging.DEBUG,
        pathname="",
        lineno=0,
        msg="Debug message",
        args=(),
        exc_info=None
    )

    with patch.dict(os.environ, {'MWAA__LOGGING__AIRFLOW_TEST_LOG_LEVEL': 'INFO'}):
        base_logger.emit(record)
        base_logger.handler.emit.assert_not_called()


def test_emit_with_no_handler():
    logger = BaseLogHandler(
        log_group_arn="arn:aws:logs:region:account:log-group:test",
        kms_key_arn="arn:aws:kms:region:account:key/test",
        enabled=True
    )
    record = logging.LogRecord(
        name="test",
        level=logging.INFO,
        pathname="",
        lineno=0,
        msg="Test message",
        args=(),
        exc_info=None
    )

    try:
        logger.emit(record)
        assert True
    except Exception as e:
        assert False, f"emit() raised an exception {e} when handler is not set"

def test_emit_handles_exception(base_logger):
    record = logging.LogRecord(
        name="test",
        level=logging.INFO,
        pathname="",
        lineno=0,
        msg="Test message",
        args=(),
        exc_info=None
    )

    base_logger.handler.emit.side_effect = Exception("Simulated error")

    base_logger.logs_source = "TEST"  # Make sure this is set

    with patch.object(BaseLogHandler, '_report_logging_error') as mock_report_error:
        base_logger.emit(record)

        # Verify that stats.incr was called with the correct error metric
        base_logger.stats.incr.assert_called_once_with("mwaa.logging.TEST.emit_error", 1)

        # Verify that _report_logging_error was called with the correct message
        mock_report_error.assert_called_once_with("Failed to emit log record.")

@pytest.mark.parametrize("use_non_critical_logging, expected_handler, unexpected_handler", [
    ('false', 'watchtower', 'fluent'),
    ('true', 'fluent', 'watchtower')
])
def test_log_handler_creation(mock_boto3_client, mock_watchtower, mock_fluent, use_non_critical_logging, expected_handler, unexpected_handler):
    with patch.dict(os.environ, {'USE_NON_CRITICAL_LOGGING': use_non_critical_logging}, clear=True):
        import importlib
        import mwaa.logging.cloudwatch_handlers
        importlib.reload(mwaa.logging.cloudwatch_handlers)

        handler = BaseLogHandler('arn:aws:logs:us-west-2:123456789012:log-group:test', None, True)
        handler.create_cloudwatch_handler('test_stream', 'test_source')

        assert handler.handler is not None, "No handler was created"

        if expected_handler == 'watchtower':
            assert isinstance(handler.handler, mock_watchtower.return_value.__class__), "Created handler should be a Watchtower handler"
            assert mock_watchtower.called, f"{expected_handler} handler should be created"
            assert not mock_fluent.called, f"{unexpected_handler} handler should not be created"
            mock_watchtower.assert_called_once_with(
                log_group_name=handler.log_group_name,
                log_stream_name='test_stream',
                boto3_client=mock_boto3_client.return_value,
                use_queues=True,
                send_interval=10,
                create_log_group=False
            )
        else:
            assert isinstance(handler.handler, mock_fluent.return_value.__class__), "Created handler should be a Fluent handler"
            assert mock_fluent.called, f"{expected_handler} handler should be created"
            assert not mock_watchtower.called, f"{unexpected_handler} handler should not be created"
            mock_fluent.assert_called_once_with(
                'customer.logs',
                host=ANY,
                port=24224,
                queue_maxsize=50000,
                queue_circular=True,
                queue_overflow_handler=ANY,
                buffer_overflow_handler=ANY,
                nanosecond_precision=True,
            )

def test_subprocess_log_handler_with_fluent(mock_boto3_client, mock_fluent):
    with patch.dict(os.environ, {'USE_NON_CRITICAL_LOGGING': 'true'}, clear=True):
        import importlib
        import mwaa.logging.cloudwatch_handlers
        importlib.reload(mwaa.logging.cloudwatch_handlers)

        handler = SubprocessLogHandler(
            'arn:aws:logs:us-west-2:123456789012:log-group:test',
            None,
            'test_prefix',
            'test_source',
            True,
            log_formatter=logging.Formatter('%(message)s')
        )

        assert mock_fluent.called
        assert mock_fluent.call_args.args[0] == 'customer.logs'
        assert mock_fluent.call_args.kwargs == {
            'host': ANY,
            'port': 24224,
            'queue_maxsize': 50000,
            'queue_circular': True,
            'queue_overflow_handler': ANY,
            'buffer_overflow_handler': ANY,
            'nanosecond_precision': True,
        }

def test_dag_processor_manager_log_handler(mock_boto3_client, mock_fluent, mock_watchtower):
    with patch.dict(os.environ, {'USE_NON_CRITICAL_LOGGING': 'true'}, clear=True):
        import importlib
        import mwaa.logging.cloudwatch_handlers
        importlib.reload(mwaa.logging.cloudwatch_handlers)

        handler = DagProcessorManagerLogHandler(
            'arn:aws:logs:us-west-2:123456789012:log-group:test',
            None,
            'test_stream',
            True
        )

        assert mock_fluent.called
        assert mock_fluent.call_args.args[0] == 'customer.logs'
        assert mock_fluent.call_args.kwargs == {
            'host': ANY,
            'port': 24224,
            'queue_maxsize': 50000,
            'queue_circular': True,
            'queue_overflow_handler': ANY,
            'buffer_overflow_handler': ANY,
            'nanosecond_precision': True,
        }

def test_dag_processing_log_handler(mock_boto3_client, mock_fluent, mock_watchtower):
    with patch.dict(os.environ, {'USE_NON_CRITICAL_LOGGING': 'true'}, clear=True):
        import importlib
        import mwaa.logging.cloudwatch_handlers
        importlib.reload(mwaa.logging.cloudwatch_handlers)

        handler = DagProcessingLogHandler(
            'arn:aws:logs:us-west-2:123456789012:log-group:test',
            None,
            'test_stream_template',
            True
        )

        handler.set_context('test_dag.py')

        assert mock_fluent.called
        assert mock_fluent.call_args.args[0] == 'customer.logs'
        assert mock_fluent.call_args.kwargs == {
            'host': ANY,
            'port': 24224,
            'queue_maxsize': 50000,
            'queue_circular': True,
            'queue_overflow_handler': ANY,
            'buffer_overflow_handler': ANY,
            'nanosecond_precision': True,
        }

def test_queue_overflow_handler_emits_metric(mock_boto3_client):
    """Verify that queue_overflow_handler fires the queue_evicted StatsD metric."""
    with patch.dict(os.environ, {'USE_NON_CRITICAL_LOGGING': 'true'}, clear=True):
        import importlib
        import mwaa.logging.cloudwatch_handlers
        importlib.reload(mwaa.logging.cloudwatch_handlers)
        from mwaa.logging.cloudwatch_handlers import _make_overflow_handlers

        with patch('mwaa.logging.cloudwatch_handlers.get_statsd') as mock_get_statsd:
            mock_stats = MagicMock()
            mock_get_statsd.return_value = mock_stats

            queue_handler, _ = _make_overflow_handlers("scheduler")
            queue_handler(b'\x00' * 128)

            mock_stats.incr.assert_called_once_with("mwaa.logging.scheduler.ncl_queue_evicted_records", 1)


def test_buffer_overflow_handler_emits_metrics(mock_boto3_client):
    """Verify that buffer_overflow_handler fires both buffer_overflow and buffer_overflow_bytes metrics."""
    with patch.dict(os.environ, {'USE_NON_CRITICAL_LOGGING': 'true'}, clear=True):
        import importlib
        import mwaa.logging.cloudwatch_handlers
        importlib.reload(mwaa.logging.cloudwatch_handlers)
        from mwaa.logging.cloudwatch_handlers import _make_overflow_handlers

        with patch('mwaa.logging.cloudwatch_handlers.get_statsd') as mock_get_statsd:
            mock_stats = MagicMock()
            mock_get_statsd.return_value = mock_stats

            _, buffer_handler = _make_overflow_handlers("worker")
            fake_pendings = b'\x00' * 2048
            buffer_handler(fake_pendings)

            mock_stats.incr.assert_any_call("mwaa.logging.worker.ncl_buffer_overflow", 1)
            mock_stats.incr.assert_any_call("mwaa.logging.worker.ncl_buffer_overflow_bytes", 2048)


def test_emitted_counter_batches_at_threshold(mock_boto3_client, mock_fluent):
    """Verify that the emitted metric is batched: fires every _EMITTED_BATCH_SIZE records."""
    with patch.dict(os.environ, {'USE_NON_CRITICAL_LOGGING': 'true'}, clear=True):
        import importlib
        import mwaa.logging.cloudwatch_handlers
        importlib.reload(mwaa.logging.cloudwatch_handlers)
        from mwaa.logging.cloudwatch_handlers import BaseLogHandler, _EMITTED_BATCH_SIZE

        handler = BaseLogHandler('arn:aws:logs:us-west-2:123456789012:log-group:test', None, True)
        handler.create_cloudwatch_handler('test_stream', 'scheduler')

        mock_stats = MagicMock()
        handler.stats = mock_stats

        # Emit _EMITTED_BATCH_SIZE - 1 records: no emitted metric yet
        record = logging.LogRecord('test', logging.INFO, '', 0, 'msg', (), None)
        for _ in range(_EMITTED_BATCH_SIZE - 1):
            handler.emit(record)

        emitted_calls = [c for c in mock_stats.incr.call_args_list if 'emitted' in str(c)]
        assert len(emitted_calls) == 0, "Should not have flushed emitted yet"

        # One more emit crosses the threshold
        handler.emit(record)

        emitted_calls = [c for c in mock_stats.incr.call_args_list if 'emitted' in str(c)]
        assert len(emitted_calls) == 1
        assert emitted_calls[0] == call(f"mwaa.logging.scheduler.ncl_emitted_records", _EMITTED_BATCH_SIZE)


def test_emitted_counter_flushes_remainder_on_close(mock_boto3_client, mock_fluent):
    """Verify that close() flushes any remaining emitted count."""
    with patch.dict(os.environ, {'USE_NON_CRITICAL_LOGGING': 'true'}, clear=True):
        import importlib
        import mwaa.logging.cloudwatch_handlers
        importlib.reload(mwaa.logging.cloudwatch_handlers)
        from mwaa.logging.cloudwatch_handlers import BaseLogHandler

        handler = BaseLogHandler('arn:aws:logs:us-west-2:123456789012:log-group:test', None, True)
        handler.create_cloudwatch_handler('test_stream', 'worker')

        mock_stats = MagicMock()
        handler.stats = mock_stats

        # Emit 5 records (below threshold)
        record = logging.LogRecord('test', logging.INFO, '', 0, 'msg', (), None)
        for _ in range(5):
            handler.emit(record)

        # Close should flush the remainder
        handler.close()

        emitted_calls = [c for c in mock_stats.incr.call_args_list if 'emitted' in str(c)]
        assert len(emitted_calls) == 1
        assert emitted_calls[0] == call("mwaa.logging.worker.ncl_emitted_records", 5)


def test_emitted_counter_flushes_remainder_on_flush(mock_boto3_client, mock_fluent):
    """Verify that flush() flushes any remaining emitted count."""
    with patch.dict(os.environ, {'USE_NON_CRITICAL_LOGGING': 'true'}, clear=True):
        import importlib
        import mwaa.logging.cloudwatch_handlers
        importlib.reload(mwaa.logging.cloudwatch_handlers)
        from mwaa.logging.cloudwatch_handlers import BaseLogHandler

        handler = BaseLogHandler('arn:aws:logs:us-west-2:123456789012:log-group:test', None, True)
        handler.create_cloudwatch_handler('test_stream', 'scheduler')

        mock_stats = MagicMock()
        handler.stats = mock_stats

        # Emit 3 records (below threshold)
        record = logging.LogRecord('test', logging.INFO, '', 0, 'msg', (), None)
        for _ in range(3):
            handler.emit(record)

        handler.flush()

        emitted_calls = [c for c in mock_stats.incr.call_args_list if 'emitted' in str(c)]
        assert len(emitted_calls) == 1
        assert emitted_calls[0] == call("mwaa.logging.scheduler.ncl_emitted_records", 3)


def test_emitted_counter_flushes_on_time_interval(mock_boto3_client, mock_fluent):
    """Verify that the emitted counter flushes after _EMITTED_FLUSH_INTERVAL_SECONDS even below batch threshold."""
    with patch.dict(os.environ, {'USE_NON_CRITICAL_LOGGING': 'true'}, clear=True):
        import importlib
        import mwaa.logging.cloudwatch_handlers
        importlib.reload(mwaa.logging.cloudwatch_handlers)
        from mwaa.logging.cloudwatch_handlers import BaseLogHandler, _EMITTED_FLUSH_INTERVAL_SECONDS

        handler = BaseLogHandler('arn:aws:logs:us-west-2:123456789012:log-group:test', None, True)
        handler.create_cloudwatch_handler('test_stream', 'scheduler')

        mock_stats = MagicMock()
        handler.stats = mock_stats

        # Emit 5 records (well below batch threshold of 100)
        record = logging.LogRecord('test', logging.INFO, '', 0, 'msg', (), None)
        for _ in range(5):
            handler.emit(record)

        # No flush yet — below threshold and within time window
        emitted_calls = [c for c in mock_stats.incr.call_args_list if 'emitted' in str(c)]
        assert len(emitted_calls) == 0

        # Simulate time passing beyond the flush interval
        handler._last_emitted_flush = time.time() - _EMITTED_FLUSH_INTERVAL_SECONDS - 1

        # Next emit should trigger a time-based flush
        handler.emit(record)

        emitted_calls = [c for c in mock_stats.incr.call_args_list if 'emitted' in str(c)]
        assert len(emitted_calls) == 1
        # 5 from before + 1 that triggered the flush = 6
        assert emitted_calls[0] == call("mwaa.logging.scheduler.ncl_emitted_records", 6)


TASK_LOG_GROUP_ARN = 'arn:aws:logs:us-west-2:123456789012:log-group:test-Task'


def test_fluent_bit_remote_log_io_writes_through_fluent_bit(tmp_path, mock_fluent, mock_watchtower):
    import mwaa.logging.cloudwatch_handlers
    importlib.reload(mwaa.logging.cloudwatch_handlers)

    io = mwaa.logging.cloudwatch_handlers.FluentBitRemoteLogIO(base_log_folder=tmp_path, log_group_arn=TASK_LOG_GROUP_ARN)

    assert io.handler is mock_fluent.return_value
    mock_fluent.assert_called_once_with(
        'customer.task.logs',
        host='localhost',
        port=24224,
        queue_maxsize=50000,
        queue_circular=True,
        queue_overflow_handler=ANY,
        buffer_overflow_handler=ANY,
        nanosecond_precision=True,
    )
    assert not mock_watchtower.called


def test_fluent_bit_remote_log_io_routes_each_record_to_its_task_stream(tmp_path):
    from mwaa.logging.cloudwatch_handlers import FluentBitRemoteLogIO

    io = FluentBitRemoteLogIO(base_log_folder=tmp_path, log_group_arn=TASK_LOG_GROUP_ARN)
    stream = "dag_id=d/run_id=manual__2026-01-01T00:00:00/task_id=t/attempt=1.log"
    with patch('airflow.sdk.log.relative_path_from_logger', return_value=Path(stream)), \
            patch.object(io.handler, 'emit') as emit:
        (proc,) = io.processors
        proc(object(), 'info', {'event': 'hello', 'timestamp': '2026-01-01T00:00:01.250000+00:00'})

    record = emit.call_args.args[0]
    assert record.created == datetime(2026, 1, 1, 0, 0, 1, 250000, tzinfo=timezone.utc).timestamp()
    formatted = io.handler.format(record)
    message = json.loads(formatted.pop('message'))
    assert formatted == {'log_group': 'test-Task', 'log_stream': stream.replace(':', '_')}
    # Newer providers keep the timestamp in the record.
    assert message in ({'event': 'hello'}, {'event': 'hello', 'timestamp': '2026-01-01T00:00:01.250000+00:00'})
    assert io.handler.shutting_down is False


def test_fluent_bit_remote_log_io_counts_the_records_it_sends(tmp_path, mock_fluent):
    import mwaa.logging.cloudwatch_handlers as handlers
    importlib.reload(handlers)

    send, flush = mock_fluent.return_value.emit, mock_fluent.return_value.flush
    io = handlers.FluentBitRemoteLogIO(base_log_folder=tmp_path, log_group_arn=TASK_LOG_GROUP_ARN)
    with patch.object(handlers, 'get_statsd') as get_statsd:
        handler = io.handler
    record = logging.LogRecord('test', logging.INFO, '', 0, 'msg', (), None)
    for _ in range(handlers._EMITTED_BATCH_SIZE + 3):
        handler.emit(record)
    assert get_statsd.return_value.incr.call_args_list == [
        call('mwaa.logging.Task.ncl_emitted_records', handlers._EMITTED_BATCH_SIZE)]

    with patch('time.time', return_value=time.time() + handlers._EMITTED_FLUSH_INTERVAL_SECONDS):
        handler.emit(record)
    assert get_statsd.return_value.incr.call_args_list[-1] == call('mwaa.logging.Task.ncl_emitted_records', 4)

    handler.emit(record)
    io.close()
    assert get_statsd.return_value.incr.call_args_list[-1] == call('mwaa.logging.Task.ncl_emitted_records', 1)
    assert send.call_count == handlers._EMITTED_BATCH_SIZE + 5
    flush.assert_called_once_with()


def test_fluent_bit_remote_log_io_counts_a_failed_send_instead_of_raising_it(tmp_path, mock_fluent):
    import mwaa.logging.cloudwatch_handlers as handlers
    importlib.reload(handlers)

    mock_fluent.return_value.emit.side_effect = OSError
    io = handlers.FluentBitRemoteLogIO(base_log_folder=tmp_path, log_group_arn=TASK_LOG_GROUP_ARN)
    with patch.object(handlers, 'get_statsd') as get_statsd:
        handler = io.handler
    handler.emit(logging.LogRecord('test', logging.INFO, '', 0, 'msg', (), None))
    io.close()

    assert get_statsd.return_value.incr.call_args_list == [call('mwaa.logging.Task.emit_error', 1)]


def _provider_io(tmp_path):
    from airflow.providers.amazon.aws.log.cloudwatch_task_handler import CloudWatchRemoteLogIO

    return CloudWatchRemoteLogIO(base_log_folder=tmp_path, remote_base=f'cloudwatch://{TASK_LOG_GROUP_ARN}',
                                 delete_local_copy=True, log_group_arn=TASK_LOG_GROUP_ARN)


@pytest.mark.parametrize('non_critical_logging, expected', [('true', 'FluentBitRemoteLogIO'), ('false', 'MwaaCloudWatchRemoteLogIO')])
@pytest.mark.parametrize('enabled, level, write, levelno', [('true', 'WARNING', True, logging.WARNING), (None, None, False, logging.INFO)])
def test_mwaa_remote_task_log(tmp_path, monkeypatch, non_critical_logging, expected, enabled, level, write, levelno):
    import mwaa.logging.cloudwatch_handlers as handlers

    for k, v in (('MWAA__LOGGING__AIRFLOW_TASK_LOGS_ENABLED', enabled), ('MWAA__LOGGING__AIRFLOW_TASK_LOG_LEVEL', level)):
        monkeypatch.delenv(k, raising=False) if v is None else monkeypatch.setenv(k, v)
    with patch.object(handlers, 'USE_NON_CRITICAL_LOGGING', non_critical_logging):
        result = handlers.mwaa_remote_task_log(_provider_io(tmp_path))

    assert type(result).__name__ == expected
    assert (result.base_log_folder, result.remote_base, result.delete_local_copy, result.log_group) == \
        (tmp_path, f'cloudwatch://{TASK_LOG_GROUP_ARN}', True, 'test-Task')
    assert (result.log_level, result.write_to_cloudwatch) == (levelno, write)


def test_mwaa_remote_task_log_leaves_other_remote_logging_alone():
    import mwaa.logging.cloudwatch_handlers as handlers

    other = object()
    with patch.object(handlers, 'USE_NON_CRITICAL_LOGGING', 'true'):
        assert handlers.mwaa_remote_task_log(other) is other
        assert handlers.mwaa_remote_task_log(None) is None


def test_mwaa_io_only_fills_in_what_the_provider_lacks():
    import mwaa.logging.cloudwatch_handlers as handlers
    from airflow.providers.amazon.aws.log.cloudwatch_task_handler import CloudWatchRemoteLogIO

    provider = attrs.fields_dict(CloudWatchRemoteLogIO)
    own = vars(handlers.MwaaCloudWatchRemoteLogIO)
    assert ('_stream_with_trigger_logs' in own) is not handlers._PROVIDER_READS_TRIGGER_STREAMS
    assert ('handler' in own) is ('log_level' not in provider or 'write_to_cloudwatch' not in provider)


@pytest.fixture
def reloaded_handlers(monkeypatch):
    """The handlers module, reloaded again after the test undoes its patches."""
    import mwaa.logging.cloudwatch_handlers as handlers

    yield handlers
    monkeypatch.undo()
    importlib.reload(handlers)


@pytest.mark.parametrize('version, reads', [('9.42.0', False), ('9.43.0rc1', True), ('9.43.0', True), ('10.0.0', True)])
def test_mwaa_io_reads_trigger_streams_itself_only_with_a_provider_before_9_43(monkeypatch, reloaded_handlers, version, reads):
    import airflow.providers.amazon

    monkeypatch.setattr(airflow.providers.amazon, '__version__', version)
    handlers = importlib.reload(reloaded_handlers)

    assert handlers._PROVIDER_READS_TRIGGER_STREAMS is reads
    assert ('_stream_with_trigger_logs' in vars(handlers.MwaaCloudWatchRemoteLogIO)) is not reads


STREAM = 'dag_id=d/run_id=manual__2026-01-01T00:00:00/task_id=t/attempt=1.log'


def _mwaa_io(tmp_path, **kwargs):
    from mwaa.logging.cloudwatch_handlers import MwaaCloudWatchRemoteLogIO

    return MwaaCloudWatchRemoteLogIO(base_log_folder=tmp_path, log_group_arn=TASK_LOG_GROUP_ARN, **kwargs)


class _Capture(logging.Handler):
    shutting_down = False

    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record.msg['event'])


@pytest.mark.parametrize('level, written', [('WARNING', ['warning', 'error']), ('INFO', ['info', 'warning', 'error'])])
def test_mwaa_io_drops_records_below_the_task_log_level(tmp_path, level, written):
    from airflow.providers.amazon.aws.log.cloudwatch_task_handler import CloudWatchRemoteLogIO

    capture = _Capture()
    io = _mwaa_io(tmp_path, log_level=level)
    with patch.object(CloudWatchRemoteLogIO, '_build_handler', return_value=capture), \
            patch('airflow.sdk.log.relative_path_from_logger', return_value=Path(STREAM)):
        (proc,) = io.processors
        for method in ('debug', 'info', 'warning', 'error'):
            proc(object(), method, {'event': method})

    assert capture.records == written


def test_mwaa_io_writes_nothing_with_task_logging_disabled_and_still_deletes_local_logs(tmp_path, mock_watchtower, mock_fluent):
    io = _mwaa_io(tmp_path, write_to_cloudwatch=False, delete_local_copy=True)
    log = tmp_path / STREAM
    log.parent.mkdir(parents=True)
    log.write_text('x')

    with patch('airflow.sdk.log.relative_path_from_logger', return_value=Path(STREAM)):
        for proc in io.processors:
            proc(object(), 'error', {'event': 'not written'})
    io.upload(STREAM)

    assert not mock_watchtower.called and not mock_fluent.called
    assert not log.parent.exists()


def test_mwaa_io_deletes_local_logs_with_task_logging_disabled_when_the_provider_keeps_them(tmp_path):
    from airflow.providers.amazon.aws.log.cloudwatch_task_handler import CloudWatchRemoteLogIO

    provider_upload = CloudWatchRemoteLogIO.upload

    def keeps_them_unless_writing(self, path, ti=None):
        if self.write_to_cloudwatch:
            provider_upload(self, path, ti)

    io = _mwaa_io(tmp_path, write_to_cloudwatch=False, delete_local_copy=True)
    log = tmp_path / STREAM
    log.parent.mkdir(parents=True)
    log.write_text('x')
    with patch.object(CloudWatchRemoteLogIO, 'upload', keeps_them_unless_writing):
        io.upload(STREAM)

    assert not log.parent.exists()
    assert io.write_to_cloudwatch is False


def _ti(state, job_id=None, next_method=None):
    from airflow.utils.state import TaskInstanceState

    return types.SimpleNamespace(state=TaskInstanceState(state), try_number=1, next_method=next_method, end_date=None,
                                 triggerer_job=types.SimpleNamespace(id=job_id, is_alive=lambda: True) if job_id else None)


def _hook(streams=(), list_error=None):
    hook = MagicMock()
    paginate = hook.conn.get_paginator.return_value.paginate
    paginate.return_value = [{'logStreams': [{'logStreamName': n} for n in streams]}]
    paginate.side_effect = list_error
    hook.get_log_events.side_effect = lambda log_group, log_stream_name, **_: iter(
        [{'timestamp': 1767225600000, 'message': f'line of {log_stream_name}'}])
    return hook


def _read(io, ti, hook):
    with patch('airflow.providers.amazon.aws.log.cloudwatch_task_handler.AwsLogsHook', return_value=hook):
        messages, logs = io.read(STREAM, ti)
    return messages, [json.loads(line)['event'] for line in logs]


OWN = STREAM.replace(':', '_')


@pytest.mark.parametrize('state', ['success', 'failed', 'up_for_retry'])
def test_mwaa_io_reads_a_finished_deferred_tasks_trigger_streams(tmp_path, state):
    trigger = f'{OWN}.trigger.7.log'
    hook = _hook([OWN, trigger])
    messages, events = _read(_mwaa_io(tmp_path), _ti(state), hook)

    hook.conn.get_paginator.assert_called_once_with('describe_log_streams')
    assert events == [f'line of {OWN}', f'line of {trigger}']
    assert any(trigger in m for m in messages)


def test_mwaa_io_reads_the_deferred_tasks_live_trigger_stream(tmp_path):
    old, live = f'{OWN}.trigger.6.log', f'{OWN}.trigger.7.log'
    _, events = _read(_mwaa_io(tmp_path), _ti('deferred', job_id=7), _hook([OWN, old, live]))

    assert events == [f'line of {OWN}', f'line of {old}', f'line of {live}']


def test_mwaa_io_lists_again_until_the_live_trigger_stream_appears(tmp_path):
    io, ti, live = _mwaa_io(tmp_path), _ti('deferred', job_id=7), f'{OWN}.trigger.7.log'
    hook = _hook([OWN])
    _, before = _read(io, ti, hook)
    hook.conn.get_paginator.return_value.paginate.return_value = [{'logStreams': [{'logStreamName': OWN}, {'logStreamName': live}]}]
    _, after = _read(io, ti, hook)
    _, cached = _read(io, ti, hook)

    assert before == [f'line of {OWN}']
    assert after == cached == [f'line of {OWN}', f'line of {live}']
    assert hook.conn.get_paginator.call_count == 2


def _provider_stream_reading_trigger_streams(include_live):
    """A newer provider's stream: reads the trigger streams itself, and leaves out the live one unless include_live."""
    def stream(self, relative_path, ti, **kwargs):
        names = [relative_path]
        if ti is not None:
            job = ti.triggerer_job
            names = self._list_log_stream_names(relative_path) or names
            if job and not include_live:
                names = [name for name in names if name != f'{relative_path}.trigger.{job.id}.log'.replace(':', '_')]
        return ([f'Reading remote log from Cloudwatch log_group: {self.log_group} log_stream: {name}' for name in names],
                [iter([json.dumps({'event': f'line of {name}'})]) for name in names])
    return stream


@pytest.mark.parametrize('include_live', [False, True])
def test_mwaa_io_reads_the_live_trigger_stream_once_with_a_provider_reading_trigger_streams(tmp_path, monkeypatch, include_live):
    import mwaa.logging.cloudwatch_handlers as handlers
    from airflow.providers.amazon.aws.log.cloudwatch_task_handler import CloudWatchRemoteLogIO

    monkeypatch.setattr(handlers, '_PROVIDER_READS_TRIGGER_STREAMS', True)
    monkeypatch.setattr(CloudWatchRemoteLogIO, 'stream', _provider_stream_reading_trigger_streams(include_live))
    old, live = f'{OWN}.trigger.6.log', f'{OWN}.trigger.7.log'
    _, events = _read(_mwaa_io(tmp_path), _ti('deferred', job_id=7), _hook([OWN, old, live]))

    assert events == [f'line of {OWN}', f'line of {old}', f'line of {live}']


def test_mwaa_io_lists_again_until_the_live_trigger_stream_appears_with_a_provider_reading_trigger_streams(tmp_path, monkeypatch):
    import mwaa.logging.cloudwatch_handlers as handlers
    from airflow.providers.amazon.aws.log.cloudwatch_task_handler import CloudWatchRemoteLogIO

    monkeypatch.setattr(handlers, '_PROVIDER_READS_TRIGGER_STREAMS', True)
    monkeypatch.setattr(CloudWatchRemoteLogIO, 'stream', _provider_stream_reading_trigger_streams(False))
    io, ti, live = _mwaa_io(tmp_path), _ti('deferred', job_id=7), f'{OWN}.trigger.7.log'
    hook = _hook([OWN])
    _, before = _read(io, ti, hook)
    hook.conn.get_paginator.return_value.paginate.return_value = [{'logStreams': [{'logStreamName': OWN}, {'logStreamName': live}]}]
    _, after = _read(io, ti, hook)

    assert before == [f'line of {OWN}']
    assert after == [f'line of {OWN}', f'line of {live}']


def test_mwaa_io_never_calls_a_provider_method_named_like_its_own_listing(tmp_path, monkeypatch, reloaded_handlers):
    from airflow.providers.amazon.aws.log.cloudwatch_task_handler import CloudWatchRemoteLogIO

    def other_signature(self, prefix):
        raise AssertionError('called the provider method')

    monkeypatch.setattr(CloudWatchRemoteLogIO, '_list_task_log_stream_names', other_signature, raising=False)
    handlers = importlib.reload(reloaded_handlers)
    live = f'{OWN}.trigger.7.log'

    def io():
        return handlers.MwaaCloudWatchRemoteLogIO(base_log_folder=tmp_path, log_group_arn=TASK_LOG_GROUP_ARN,
                                                  write_to_cloudwatch=False)

    _, disabled = _read(io(), _ti('success'), _hook())
    _, deferred = _read(io(), _ti('deferred', job_id=7), _hook([OWN, live]))

    assert disabled == [handlers.TASK_LOGGING_DISABLED_MESSAGE]
    assert deferred == [f'line of {OWN}', f'line of {live}']


class _ShutDownCapture(_Capture):
    """Drops records once shut down, as watchtower does."""

    def emit(self, record):
        if not self.shutting_down:
            super().emit(record)


def test_mwaa_io_rebuilds_a_shut_down_handler_after_an_upload(tmp_path):
    """One IO writes every trigger's log in the triggerer, so a handler shut down after a trigger's upload is rebuilt."""
    from airflow.providers.amazon.aws.log.cloudwatch_task_handler import CloudWatchRemoteLogIO

    built = []

    def build(self):
        built.append(_ShutDownCapture())
        return built[-1]

    io = _mwaa_io(tmp_path)
    with patch.object(CloudWatchRemoteLogIO, '_build_handler', build), \
            patch('airflow.sdk.log.relative_path_from_logger', side_effect=Path):
        (proc,) = io.processors
        for job_id, trigger in enumerate(['first', 'second', 'third'], 1):
            path = f'{STREAM}.trigger.{job_id}.log'
            proc(path, 'info', {'event': f'{trigger} trigger'})
            io.upload(path)
            # E.g. logging reconfigured with dictConfig, which closes every handler.
            io.handler.shutting_down = True

    assert [record for handler in built for record in handler.records] == ['first trigger', 'second trigger', 'third trigger']


@pytest.mark.parametrize('state', ['running', 'deferred'])
def test_task_log_handler_reads_a_live_task_without_asking_its_log_server(tmp_path, monkeypatch, state):
    import copy
    import mwaa.logging.config as config
    from airflow.utils.state import TaskInstanceState

    monkeypatch.setenv('MWAA__LOGGING__AIRFLOW_TASK_LOG_GROUP_ARN', TASK_LOG_GROUP_ARN)
    monkeypatch.setattr(config, 'LOGGING_CONFIG', copy.deepcopy(config.LOGGING_CONFIG))
    config._configure_task_logging()
    module, _, name = config.LOGGING_CONFIG['handlers']['task']['class'].rpartition('.')
    handler = getattr(importlib.import_module(module), name)(base_log_folder=str(tmp_path))
    ti = types.SimpleNamespace(state=TaskInstanceState(state), try_number=1, hostname='worker',
                               triggerer_job=types.SimpleNamespace(id=7, hostname='triggerer') if state == 'deferred' else None)
    with patch.object(handler, '_render_filename', return_value=STREAM), \
            patch.object(handler, '_read_remote_logs', return_value=([f'Reading {OWN}'], ['line of the task'])), \
            patch.object(handler, '_get_executor') as executor, \
            patch('airflow.utils.log.file_task_handler._fetch_logs_from_service') as fetch:
        executor.return_value.get_streaming_task_log.side_effect = NotImplementedError
        executor.return_value.get_task_log.return_value = ([], [])
        stream, _ = handler._read(ti, 1)
        events = [str(message.event) for message in stream]

    assert not fetch.called
    assert not any('served logs' in event for event in events)
    assert any('line of the task' in event for event in events)


def test_mwaa_io_reads_a_running_task_without_listing(tmp_path):
    hook = _hook()
    _, events = _read(_mwaa_io(tmp_path), _ti('running'), hook)

    assert not hook.conn.get_paginator.called
    assert events == [f'line of {OWN}']


def test_mwaa_io_reads_the_tasks_own_stream_when_listing_fails(tmp_path):
    from botocore.exceptions import ClientError

    error = ClientError({'Error': {'Code': 'AccessDeniedException', 'Message': 'no'}}, 'DescribeLogStreams')
    messages, events = _read(_mwaa_io(tmp_path), _ti('success'), _hook(list_error=error))

    assert events == [f'line of {OWN}']
    assert any('Could not list Cloudwatch log streams' in m for m in messages)


def test_mwaa_io_says_task_logging_is_disabled_for_a_try_that_wrote_nothing(tmp_path):
    from airflow.utils.log.file_task_handler import _is_logs_stream_like
    from mwaa.logging.cloudwatch_handlers import TASK_LOGGING_DISABLED_MESSAGE

    hook = _hook()
    with patch('airflow.providers.amazon.aws.log.cloudwatch_task_handler.AwsLogsHook', return_value=hook):
        _, logs = _mwaa_io(tmp_path, write_to_cloudwatch=False).stream(STREAM, _ti('success'))

    assert all(_is_logs_stream_like(log) for log in logs)
    assert [json.loads(line)['event'] for log in logs for line in log] == [TASK_LOGGING_DISABLED_MESSAGE]
    assert not hook.get_log_events.called


def test_mwaa_io_says_task_logging_is_disabled_for_a_callback_that_wrote_nothing(tmp_path):
    from mwaa.logging.cloudwatch_handlers import TASK_LOGGING_DISABLED_MESSAGE

    hook = _hook()
    with patch('airflow.providers.amazon.aws.log.cloudwatch_task_handler.AwsLogsHook', return_value=hook):
        _, logs = _mwaa_io(tmp_path, write_to_cloudwatch=False).stream(
            'triggerer_callbacks/d/manual__2026-01-01T00:00:00/c/callback.log', None)

    assert [json.loads(line)['event'] for log in logs for line in log] == [TASK_LOGGING_DISABLED_MESSAGE]
    assert not hook.get_log_events.called


def test_mwaa_io_still_reads_a_try_written_before_task_logging_was_disabled(tmp_path):
    _, events = _read(_mwaa_io(tmp_path, write_to_cloudwatch=False), _ti('success'), _hook([OWN]))

    assert events == [f'line of {OWN}']
