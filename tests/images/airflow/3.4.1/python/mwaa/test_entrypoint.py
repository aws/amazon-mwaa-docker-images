# test_entrypoint.py
import pytest
import os
import sys
from unittest.mock import patch, MagicMock, mock_open, AsyncMock
from botocore.exceptions import ClientError

import mwaa.entrypoint as entrypoint
from mwaa.entrypoint import (
    _setup_console_log_level,
    _configure_root_logger,
    airflow_db_migrate,
    create_airflow_user,
    create_queue,
    main
)


# ------------------------
# Fixtures
# ------------------------
@pytest.fixture
def mock_environ(monkeypatch):
    """Basic environment variables fixture"""
    env_vars = {
        "MWAA__LOGGING__AIRFLOW_SCHEDULER_LOG_LEVEL": "INFO",
        "MWAA__LOGGING__AIRFLOW_WORKER_LOG_LEVEL": "INFO",
        "MWAA__LOGGING__AIRFLOW_WEBSERVER_LOG_LEVEL": "INFO",
        "MWAA__CORE__EXECUTOR_TYPE": "CeleryExecutor",
        "MWAA__CORE__AUTH_TYPE": "testing",
        "MWAA__CORE__CREATED_AT": "Mon Sep 11 00:00:00 UTC 2024",
        "MWAA__CORE__TESTING_MODE": "true",
        # Database configuration
        "MWAA__DB__POSTGRES_HOST": "localhost",
        "MWAA__DB__POSTGRES_PORT": "5432",
        "MWAA__DB__POSTGRES_DB": "airflow",
        "MWAA__DB__POSTGRES_USER": "airflow",
        "MWAA__DB__POSTGRES_PASSWORD": "airflow",
        "MWAA__DB__POSTGRES_SSLMODE": "disable",
        "PYTHONPATH": os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    }
    monkeypatch.setattr(os, "environ", env_vars)
    return env_vars


@pytest.fixture
def mock_boto3_client():
    """Mock boto3 client for SQS operations"""
    with patch('boto3.client') as mock_client:
        yield mock_client


@pytest.fixture
def mock_db_utils():
    """Mock database utilities"""
    with patch('mwaa.utils.dblock.create_engine') as mock_engine, \
            patch('mwaa.utils.dblock.get_db_connection_string', return_value='postgresql://localhost/airflow'):
        engine = MagicMock()
        mock_engine.return_value = engine
        yield engine


# ------------------------
# Test Cases
# ------------------------

@pytest.mark.parametrize("command,expected_level", [
    ("scheduler", "INFO"),
    ("worker", "INFO"),
    ("webserver", "INFO"),
    ("unknown", "INFO"),
])
def test_setup_console_log_level(command, expected_level, mock_environ):
    """Test console log level setup"""
    with patch.dict(os.environ, mock_environ, clear=True):
        _setup_console_log_level(command)
        assert os.environ['AIRFLOW_CONSOLE_LOG_LEVEL'] == expected_level


def test_configure_root_logger(mock_environ):
    """Test root logger configuration"""
    with patch('logging.config.dictConfig') as mock_dict_config, \
            patch.dict(os.environ, mock_environ, clear=True):
        _configure_root_logger("scheduler")
        mock_dict_config.assert_called_once()


@pytest.mark.asyncio
async def test_airflow_db_migrate(mock_db_utils):
    """Test Airflow database initialization"""
    environ = {"PYTHONPATH": os.environ.get("PYTHONPATH", "")}

    async def mock_run_command(cmd, env=None):
        return 0

    with patch('mwaa.entrypoint.run_command', side_effect=mock_run_command) as mock_cmd:
        await airflow_db_migrate(environ)
        mock_cmd.assert_called_once_with(
            "python3 -m mwaa.database.migrate_with_downgrade",
            env=environ
        )


@pytest.mark.asyncio
async def test_create_airflow_user(mock_db_utils, mock_environ):
    """Test Airflow user creation"""

    async def mock_run_command(cmd, env=None):
        return 0

    with patch('mwaa.entrypoint.run_command', side_effect=mock_run_command) as mock_cmd:
        await create_airflow_user(mock_environ)
        assert mock_cmd.called
        assert "airflow users create" in mock_cmd.call_args[0][0]


def test_create_queue_when_not_required(mock_environ, mock_db_utils):
    """Test queue creation when not required"""
    with patch('mwaa.entrypoint.should_create_queue', return_value=False):
        create_queue()


def test_create_existing_queue(mock_environ, mock_db_utils, mock_boto3_client):
    """Test handling of existing queue"""
    with patch('mwaa.entrypoint.should_create_queue', return_value=True), \
            patch('mwaa.entrypoint.get_sqs_queue_name', return_value='test-queue'):
        mock_sqs = MagicMock()
        mock_boto3_client.return_value = mock_sqs
        mock_sqs.get_queue_url.return_value = {"QueueUrl": "test-url"}

        create_queue()

        mock_sqs.get_queue_url.assert_called_once_with(QueueName='test-queue')
        mock_sqs.create_queue.assert_not_called()


def test_create_new_queue(mock_environ, mock_db_utils, mock_boto3_client):
    """Test creation of new queue"""
    with patch('mwaa.entrypoint.should_create_queue', return_value=True), \
            patch('mwaa.entrypoint.get_sqs_queue_name', return_value='test-queue'):
        mock_sqs = MagicMock()
        mock_boto3_client.return_value = mock_sqs
        mock_sqs.get_queue_url.side_effect = ClientError(
            {'Error': {'Message': 'The specified queue does not exist.'}},
            'GetQueueUrl'
        )

        create_queue()

        mock_sqs.create_queue.assert_called_once_with(
            QueueName='test-queue',
            Attributes={'VisibilityTimeout': '43200'},
        )



@pytest.mark.asyncio
async def test_main_valid_command(mock_environ, mock_db_utils):
    """Test main function with valid command"""
    test_args = ['script.py', 'scheduler']

    async def mock_run_command(cmd, env=None):
        return 0

    with patch.dict(os.environ, mock_environ), \
            patch.object(sys, 'argv', test_args), \
            patch('mwaa.entrypoint.run_command', side_effect=mock_run_command), \
            patch('mwaa.entrypoint.setup_environment_variables') as mock_setup_env, \
            patch('mwaa.entrypoint.install_user_requirements') as mock_install_req, \
            patch('mwaa.entrypoint.create_queue') as mock_create_queue, \
            patch('mwaa.entrypoint.execute_command') as mock_execute:
        mock_setup_env.return_value = mock_environ
        mock_install_req.return_value = None

        await main()

        mock_setup_env.assert_called_once()
        mock_install_req.assert_called_once()
        mock_create_queue.assert_called_once()
        mock_execute.assert_called_once()


@pytest.mark.asyncio
async def test_main_invalid_command():
    """Test main function with invalid command"""
    test_args = ['script.py', 'invalid']
    with patch.object(sys, 'argv', test_args):
        with pytest.raises(SystemExit):
            await main()


@pytest.mark.asyncio
async def test_main_test_requirements(mock_environ, mock_db_utils):
    """Test main function with test-requirements command"""
    test_args = ['script.py', 'test-requirements']
    with patch.dict(os.environ, mock_environ), \
            patch.object(sys, 'argv', test_args), \
            patch('mwaa.entrypoint.setup_environment_variables') as mock_setup_env, \
            patch('mwaa.entrypoint.install_user_requirements') as mock_install_req:
        mock_setup_env.return_value = mock_environ

        await main()

        mock_setup_env.assert_called_once()
        mock_install_req.assert_called_once()

@pytest.mark.asyncio
async def test_main_migrate_db(mock_environ, mock_db_utils):
    """Test main function with migrate-db command"""
    test_args = ['script.py', 'migrate-db']
    with patch.dict(os.environ, mock_environ), \
            patch.object(sys, 'argv', test_args), \
            patch('mwaa.entrypoint.setup_environment_variables') as mock_setup_env, \
            patch('mwaa.entrypoint.airflow_db_migrate') as mock_db_migrate:
        mock_setup_env.return_value = mock_environ

        await main()

        mock_setup_env.assert_called_once()
        mock_db_migrate.assert_called_once()


@pytest.mark.asyncio
async def test_main_package_requirements(mock_environ, mock_db_utils):
    """Test main function with package-requirements command"""
    test_args = ['script.py', 'package-requirements']
    with patch.dict(os.environ, mock_environ), \
            patch.object(sys, 'argv', test_args), \
            patch('mwaa.entrypoint.setup_environment_variables') as mock_setup_env, \
            patch('mwaa.utils.user_requirements.package_user_requirements') as mock_package_req, \
            patch('mwaa.entrypoint.install_user_requirements') as mock_install_req, \
            patch('mwaa.entrypoint.execute_command') as mock_execute_command:
        mock_setup_env.return_value = mock_environ

        await main()

        mock_package_req.assert_called_once_with(mock_environ)
        mock_install_req.assert_not_called()
        mock_execute_command.assert_not_called()


@pytest.mark.asyncio
async def test_main_missing_arguments():
    """Test main function with missing arguments"""
    test_args = ['script.py']
    with patch.object(sys, 'argv', test_args):
        with pytest.raises(SystemExit):
            await main()


def test_import_guard():
    """Test import guard functionality"""
    with patch.dict(os.environ, {'MWAA__CORE__TESTING_MODE': 'false'}, clear=True), \
            patch('sys.exit') as mock_exit:
        import importlib
        importlib.reload(entrypoint)
        mock_exit.assert_called_once_with(1)


def test_mark_as_unhealthy_new_container(mock_environ):
    """Test _mark_as_unhealthy when container is new (within grace period)"""
    with patch('os.makedirs') as mock_makedirs, \
         patch('builtins.open', mock_open()) as mock_file, \
         patch('time.sleep') as mock_sleep, \
         patch('time.time', return_value=entrypoint.CONTAINER_START_TIME + 10):

        entrypoint._mark_as_unhealthy()

        # Verify directory creation
        mock_makedirs.assert_called_once_with('/tmp/mwaa', exist_ok=True)

        # Verify file creation
        mock_file.assert_called_once_with('/tmp/mwaa/container_unhealthy', 'w')

        # Verify sleep was called (container is within grace period)
        mock_sleep.assert_called_once_with(1100)


def test_mark_as_unhealthy_old_container(mock_environ):
    """Test _mark_as_unhealthy when container has been running past grace period"""
    with patch('os.makedirs') as mock_makedirs, \
         patch('builtins.open', mock_open()) as mock_file, \
         patch('time.sleep') as mock_sleep, \
         patch('time.time', return_value=entrypoint.CONTAINER_START_TIME + 2000):

        entrypoint._mark_as_unhealthy()

        # Verify directory creation
        mock_makedirs.assert_called_once_with('/tmp/mwaa', exist_ok=True)

        # Verify file creation
        mock_file.assert_called_once_with('/tmp/mwaa/container_unhealthy', 'w')

        # Verify sleep was NOT called (container past grace period)
        mock_sleep.assert_not_called()


def test_mark_as_unhealthy_error(mock_environ):
    """Test error handling in _mark_as_unhealthy"""
    with patch('os.makedirs', side_effect=Exception("Directory creation failed")), \
         patch('time.sleep') as mock_sleep, \
         patch('time.time', return_value=entrypoint.CONTAINER_START_TIME + 10):

        entrypoint._mark_as_unhealthy()

        # Verify sleep was still called (container within grace period)
        mock_sleep.assert_called_once_with(1100)

def test_fix_shared_log_volume_permissions_on_mount(mock_environ):
    """Test _fix_shared_log_volume_permissions runs chown when path is a mount point."""
    with patch('os.path.ismount', return_value=True) as mock_ismount, \
         patch('subprocess.run') as mock_run, \
         patch('os.makedirs') as mock_makedirs:
        entrypoint._fix_shared_log_volume_permissions()

        mock_ismount.assert_called_once_with('/usr/local/airflow/logs')
        mock_run.assert_called_once_with(
            ['sudo', 'chown', '-R', 'airflow:', '/usr/local/airflow/logs'],
            check=True,
        )
        mock_makedirs.assert_called_once_with(
            '/usr/local/airflow/logs/dag_processor', exist_ok=True
        )


def test_fix_shared_log_volume_permissions_not_mount(mock_environ):
    """Test _fix_shared_log_volume_permissions skips chown when path is not a mount."""
    with patch('os.path.ismount', return_value=False) as mock_ismount, \
         patch('subprocess.run') as mock_run:
        entrypoint._fix_shared_log_volume_permissions()

        mock_ismount.assert_called_once_with('/usr/local/airflow/logs')
        mock_run.assert_not_called()


def test_fix_shared_log_volume_permissions_chown_failure(mock_environ):
    """Test _fix_shared_log_volume_permissions handles chown failure gracefully."""
    with patch('os.path.ismount', return_value=True), \
         patch('subprocess.run', side_effect=Exception('Permission denied')), \
         patch('os.makedirs') as mock_makedirs:
        # Should not raise — just logs a warning
        entrypoint._fix_shared_log_volume_permissions()
        # dag_processor dir creation should still be attempted after chown failure
        mock_makedirs.assert_called_once_with(
            '/usr/local/airflow/logs/dag_processor', exist_ok=True
        )


def test_fix_shared_log_volume_permissions_dag_processor_dir_failure(mock_environ):
    """Test _fix_shared_log_volume_permissions handles dag_processor mkdir failure gracefully."""
    with patch('os.path.ismount', return_value=True), \
         patch('subprocess.run'), \
         patch('os.makedirs', side_effect=OSError('Read-only file system')):
        # Should not raise — just logs a warning
        entrypoint._fix_shared_log_volume_permissions()


# ------------------------
# migrate-db team wiring
# ------------------------
@pytest.mark.asyncio
async def test_main_migrate_db_reconciles_teams(mock_environ, mock_db_utils):
    """migrate-db command runs team reconciliation after the DB migration."""
    test_args = ['script.py', 'migrate-db']
    with patch.dict(os.environ, mock_environ), \
            patch.object(sys, 'argv', test_args), \
            patch('mwaa.entrypoint.setup_environment_variables') as mock_setup_env, \
            patch('mwaa.entrypoint.airflow_db_migrate') as mock_db_migrate, \
            patch('mwaa.entrypoint.reconcile_teams') as mock_reconcile:
        mock_setup_env.return_value = mock_environ

        await main()

        mock_db_migrate.assert_called_once()
        mock_reconcile.assert_called_once()


# ------------------------
# Test commands
# ------------------------
def test_test_dags_is_an_available_test_command():
    """test-dags is accepted and treated as a test command."""
    assert "test-dags" in entrypoint.AVAILABLE_COMMANDS
    assert set(entrypoint.TEST_COMMANDS) == {"test-requirements", "test-startup-script", "test-dags"}
    assert set(entrypoint.TEST_COMMANDS) <= set(entrypoint.AVAILABLE_COMMANDS)


@pytest.mark.asyncio
async def test_main_test_dags_exits_with_the_validation_code(mock_environ, mock_db_utils):
    """test-dags prepares plugins before the startup script, then runs the validation only."""
    calls = []
    with patch.dict(os.environ, mock_environ), \
            patch.object(sys, 'argv', ['script.py', 'test-dags']), \
            patch('mwaa.validation.run_dag_validation.prepare_plugins',
                  side_effect=lambda: calls.append("plugins")) as prepare, \
            patch('mwaa.entrypoint.setup_environment_variables',
                  side_effect=lambda *args: calls.append("startup") or mock_environ), \
            patch('mwaa.validation.run_dag_validation.run_dag_validation', new=AsyncMock(return_value=1)) as validate, \
            patch('mwaa.entrypoint.install_user_requirements') as mock_install_req, \
            patch('mwaa.entrypoint.create_queue') as mock_create_queue, \
            patch('mwaa.entrypoint.execute_command') as mock_execute:
        with pytest.raises(SystemExit) as exit_info:
            await main()
    assert exit_info.value.code == 1
    assert calls == ["plugins", "startup"]
    prepare.assert_called_once_with()
    validate.assert_awaited_once_with(mock_environ)
    mock_install_req.assert_not_called()
    mock_create_queue.assert_not_called()
    mock_execute.assert_not_called()


@pytest.mark.asyncio
async def test_main_test_dags_bad_plugins_skip_the_startup_script(mock_environ, mock_db_utils):
    """If the plugins can't be prepared, the startup script doesn't run and the report has the error."""
    with patch.dict(os.environ, mock_environ), \
            patch.object(sys, 'argv', ['script.py', 'test-dags']), \
            patch('mwaa.validation.run_dag_validation.prepare_plugins', return_value="bad plugins.zip"), \
            patch('mwaa.entrypoint.setup_environment_variables') as setup_env, \
            patch('mwaa.validation.run_dag_validation.write_error_report', return_value=1) as write_error, \
            patch('mwaa.validation.run_dag_validation.run_dag_validation', new=AsyncMock()) as validate:
        with pytest.raises(SystemExit) as exit_info:
            await main()
    assert exit_info.value.code == 1
    setup_env.assert_not_called()
    validate.assert_not_awaited()
    write_error.assert_called_once()
    assert write_error.call_args.args[1] == "bad plugins.zip"


@pytest.mark.asyncio
async def test_main_test_startup_script_returns_after_the_script(mock_environ, mock_db_utils, capsys):
    """test-startup-script stops once the startup script has run."""
    with patch.dict(os.environ, mock_environ), \
            patch.object(sys, 'argv', ['script.py', 'test-startup-script']), \
            patch('mwaa.entrypoint.setup_environment_variables', return_value=mock_environ) as mock_setup_env, \
            patch('mwaa.entrypoint.install_user_requirements') as mock_install_req, \
            patch('mwaa.entrypoint.create_queue') as mock_create_queue, \
            patch('mwaa.entrypoint.execute_command') as mock_execute:
        await main()
    mock_setup_env.assert_called_once()
    mock_install_req.assert_not_called()
    mock_create_queue.assert_not_called()
    mock_execute.assert_not_called()
    assert "Finished testing startup script" in capsys.readouterr().out


@pytest.mark.asyncio
@pytest.mark.parametrize("installed", [True, False])
async def test_main_test_requirements_exit_code(mock_environ, mock_db_utils, installed, capsys):
    """test-requirements returns normally on success and exits 2 when the install fails."""
    with patch.dict(os.environ, mock_environ), \
            patch.object(sys, 'argv', ['script.py', 'test-requirements']), \
            patch('mwaa.entrypoint.setup_environment_variables', return_value=mock_environ), \
            patch('mwaa.entrypoint.install_user_requirements', new=AsyncMock(return_value=installed)), \
            patch('mwaa.entrypoint.create_queue') as mock_create_queue:
        if installed:
            await main()
        else:
            with pytest.raises(SystemExit) as exit_info:
                await main()
            assert exit_info.value.code == 2
    mock_create_queue.assert_not_called()
    expected = "Finished testing requirements" if installed else "Requirements installation failed"
    assert expected in capsys.readouterr().out


@pytest.mark.parametrize("command", ["test-requirements", "test-startup-script", "test-dags"])
def test_fatal_error_in_a_test_command_exits_without_waiting(command):
    """Test commands exit 1 at once instead of sleeping through the health check grace period."""
    with patch.object(sys, 'argv', ['script.py', command]), \
            patch('mwaa.entrypoint._mark_as_unhealthy') as mock_unhealthy:
        with pytest.raises(SystemExit) as exit_info:
            entrypoint._handle_fatal_error(RuntimeError("boom"))
    assert exit_info.value.code == 1
    mock_unhealthy.assert_not_called()


def test_fatal_error_in_a_production_command_marks_the_container_unhealthy():
    """Production commands keep marking the container unhealthy before exiting."""
    with patch.object(sys, 'argv', ['script.py', 'scheduler']), \
            patch('mwaa.entrypoint._mark_as_unhealthy') as mock_unhealthy:
        with pytest.raises(SystemExit) as exit_info:
            entrypoint._handle_fatal_error(RuntimeError("boom"))
    assert exit_info.value.code == 1
    mock_unhealthy.assert_called_once_with()
