"""Tests for read_airflow_config.py, which checks the file run.sh gets with --airflow-config."""

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import List

import pytest

# Add the directory that contains read_airflow_config.py to the Python path.
AIRFLOW_VERSION = "2.11.2"
SCRIPT_DIR = os.path.abspath(
    os.path.join(
        os.path.dirname(__file__),
        "..",
        "..",
        "..",
        "..",
        "images",
        "airflow",
        AIRFLOW_VERSION,
    )
)
sys.path.insert(0, SCRIPT_DIR)

from read_airflow_config import (  # noqa: E402
    EX_USAGE,
    AirflowConfigError,
    main,
    read_airflow_config,
)

# Put in values that must be rejected, to check that messages never show values.
SECRET = "s3cr3t-value"


def write_config(tmp_path: Path, content: bytes) -> str:
    """Write content to a config file in tmp_path and return its path."""
    path = tmp_path / "airflow-config.json"
    path.write_bytes(content)
    return str(path)


def write_json_text(tmp_path: Path, text: str) -> str:
    """Write JSON text as UTF-8 to a config file in tmp_path and return its path."""
    return write_config(tmp_path, text.encode("utf-8"))


def error_for(tmp_path: Path, text: str) -> str:
    """Return the AirflowConfigError message for a config file with the JSON text."""
    with pytest.raises(AirflowConfigError) as excinfo:
        read_airflow_config(write_json_text(tmp_path, text))
    return str(excinfo.value)


def test_special_characters_round_trip_on_one_line(tmp_path: Path) -> None:
    """Values with shell and JSON special characters come back unchanged on one line."""
    config = {
        "AIRFLOW__CORE__QUOTE": "it's",
        "AIRFLOW__CORE__SHELL": "$HOME ${USER} `id` $(id)",
        "AIRFLOW__CORE__BACKSLASH": "C:\\path\\n",
        "AIRFLOW__CORE__DOUBLE_QUOTE": 'say "hi"',
        "AIRFLOW__OPENLINEAGE__TRANSPORT": '{"type": "console", "nested": [1, 2]}',
        "AIRFLOW__CORE__PRINTABLE": " !#%&()*+,-./:;<=>?@[]^_{|}~",
    }
    line, warnings = read_airflow_config(write_json_text(tmp_path, json.dumps(config)))
    assert warnings == []
    assert "'" not in line
    assert "\n" not in line
    assert json.loads(line) == config


@pytest.mark.parametrize(
    "value",
    ["'", "''", "'start", "end'", "\\'", "\\\\'", "'\\", "\\u0027", "a\\'b'c\\"],
)
def test_single_quotes_become_unicode_escapes(tmp_path: Path, value: str) -> None:
    """Every ' becomes \\u0027, also next to a backslash, and json.loads gives the value back."""
    line, _ = read_airflow_config(write_json_text(tmp_path, json.dumps({"AIRFLOW__CORE__X": value})))
    assert "'" not in line
    assert line.count("\\u0027") == value.count("'") + value.count("\\u0027")
    assert json.loads(line) == {"AIRFLOW__CORE__X": value}


def test_output_is_compact_json(tmp_path: Path) -> None:
    """The line has no spaces outside values."""
    path = write_json_text(tmp_path, '{\n  "AIRFLOW__CORE__A": "1",\n  "AIRFLOW__CORE__B": "x y"\n}\n')
    line, _ = read_airflow_config(path)
    assert line == '{"AIRFLOW__CORE__A":"1","AIRFLOW__CORE__B":"x y"}'


def test_empty_object_means_no_settings(tmp_path: Path) -> None:
    """An empty object is accepted."""
    assert read_airflow_config(write_json_text(tmp_path, "{}")) == ("{}", [])


@pytest.mark.parametrize(
    "key",
    [
        "AIRFLOW__FOO",
        "AIRFLOW__PROBE__",
        "AIRFLOW__PROBE___LEAD",
        "AIRFLOW__PROBE__TRAIL_",
        "AIRFLOW__PROBE__9",
        "AIRFLOW__" + "A" * 86,
    ],
)
def test_keys_mwaa_produces_are_accepted(tmp_path: Path, key: str) -> None:
    """Every name MWAA makes from a key it accepts passes, with no length limit."""
    line, _ = read_airflow_config(write_json_text(tmp_path, json.dumps({key: "v"})))
    assert json.loads(line) == {key: "v"}


@pytest.mark.parametrize("value", [" ", "   ", "~", "a" * 65536])
def test_values_mwaa_accepts_are_accepted(tmp_path: Path, value: str) -> None:
    """Spaces only, single characters and 65536 characters are accepted."""
    line, _ = read_airflow_config(write_json_text(tmp_path, json.dumps({"AIRFLOW__CORE__X": value})))
    assert json.loads(line) == {"AIRFLOW__CORE__X": value}


def test_byte_order_mark_is_accepted(tmp_path: Path) -> None:
    """A UTF-8 byte order mark at the start of the file is ignored."""
    path = write_config(tmp_path, b'\xef\xbb\xbf{"AIRFLOW__CORE__X": "1"}')
    assert read_airflow_config(path) == ('{"AIRFLOW__CORE__X":"1"}', [])


def test_repeated_key_keeps_last_value_and_warns_once(tmp_path: Path) -> None:
    """A repeated key keeps its last value, with one warning that has no value in it."""
    text = (
        '{"AIRFLOW__CORE__X": "first-' + SECRET + '", "AIRFLOW__CORE__Y": "y", '
        '"AIRFLOW__CORE__X": "second-' + SECRET + '", "AIRFLOW__CORE__X": "third"}'
    )
    line, warnings = read_airflow_config(write_json_text(tmp_path, text))
    assert json.loads(line) == {"AIRFLOW__CORE__X": "third", "AIRFLOW__CORE__Y": "y"}
    assert warnings == [
        "AIRFLOW__CORE__X appears more than once in --airflow-config; using the last value."
    ]


@pytest.mark.parametrize(
    "earlier",
    ['""', '"a\\tb"', '"\\u00e9"', "5", "null"],
)
def test_repeated_key_checks_only_the_last_value(tmp_path: Path, earlier: str) -> None:
    """A repeated key is checked and used by its last value only, as MWAA does."""
    text = '{"AIRFLOW__CORE__X": ' + earlier + ', "AIRFLOW__CORE__X": "ok"}'
    line, warnings = read_airflow_config(write_json_text(tmp_path, text))
    assert json.loads(line) == {"AIRFLOW__CORE__X": "ok"}
    assert warnings == [
        "AIRFLOW__CORE__X appears more than once in --airflow-config; using the last value."
    ]


def test_repeated_key_with_invalid_last_value_is_rejected(tmp_path: Path) -> None:
    """When the last value of a repeated key is invalid, the file is rejected."""
    assert error_for(tmp_path, '{"AIRFLOW__CORE__X": "ok", "AIRFLOW__CORE__X": ""}') == (
        "value of AIRFLOW__CORE__X must be 1 to 65536 printable ASCII characters, as MWAA requires"
    )


def test_invalid_key_is_rejected_even_when_repeated(tmp_path: Path) -> None:
    """An invalid key is rejected during the key check, even when repeated."""
    assert error_for(tmp_path, '{"core.x": "1", "core.x": "2"}') == (
        f"key {json.dumps('core.x')} isn't an Airflow environment variable name, for example "
        "AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT. See the README for converting MWAA's format."
    )


def test_repeated_key_takes_the_position_of_its_last_value(tmp_path: Path) -> None:
    """A repeated key appears once in the line, where its last value was in the file."""
    text = '{"AIRFLOW__CORE__A": "1", "AIRFLOW__CORE__B": "2", "AIRFLOW__CORE__A": "3"}'
    line, _ = read_airflow_config(write_json_text(tmp_path, text))
    assert line == '{"AIRFLOW__CORE__B":"2","AIRFLOW__CORE__A":"3"}'


def test_missing_file(tmp_path: Path) -> None:
    """A path that doesn't exist is reported with the path."""
    path = str(tmp_path / "missing.json")
    with pytest.raises(AirflowConfigError) as excinfo:
        read_airflow_config(path)
    assert str(excinfo.value) == f"--airflow-config file not found: {path}"


def test_folder_instead_of_file(tmp_path: Path) -> None:
    """A folder can't be read."""
    with pytest.raises(AirflowConfigError) as excinfo:
        read_airflow_config(str(tmp_path))
    assert str(excinfo.value).startswith(f"--airflow-config file can't be read: {tmp_path} (")


def test_not_utf8(tmp_path: Path) -> None:
    """A file that isn't UTF-8 is rejected."""
    with pytest.raises(AirflowConfigError) as excinfo:
        read_airflow_config(write_config(tmp_path, b'{"AIRFLOW__CORE__X": "\xff"}'))
    assert str(excinfo.value) == "--airflow-config is not valid JSON: it isn't UTF-8 text (byte 22)"


@pytest.mark.parametrize(
    "text, message",
    [
        ("", "--airflow-config is not valid JSON: Expecting value at line 1 column 1"),
        ('{"AIRFLOW__CORE__X": "1",}', "--airflow-config is not valid JSON: Expecting property name enclosed in double quotes at line 1 column 26"),
        ('{"AIRFLOW__CORE__X": "\\q' + SECRET + '"}', "--airflow-config is not valid JSON: Invalid \\escape at line 1 column 23"),
        ('{"AIRFLOW__CORE__X": "a\t' + SECRET + '"}', "--airflow-config is not valid JSON: Invalid control character at line 1 column 24"),
    ],
)
def test_invalid_json(tmp_path: Path, text: str, message: str) -> None:
    """Invalid JSON is reported with its line and column, without text from the file."""
    assert error_for(tmp_path, text) == message


@pytest.mark.parametrize("text", ["[]", '"AIRFLOW__CORE__X"', "1", "null"])
def test_top_level_must_be_an_object(tmp_path: Path, text: str) -> None:
    """Anything other than an object at the top level is rejected."""
    assert error_for(tmp_path, text) == "--airflow-config must be a JSON object"


@pytest.mark.parametrize(
    "key",
    [
        "core.dagbag_import_timeout",
        "AIRFLOW__CORE.DAGBAG_IMPORT_TIMEOUT",
        "airflow__core__dagbag_import_timeout",
        "AIRFLOW__core__X",
        "AIRFLOW__1CORE__X",
        "AIRFLOW__",
        "AIRFLOW__CORE__X-Y",
        "MWAA__CORE__X",
        "",
        "AIRFLOW__CORE__X\n",
    ],
)
def test_invalid_keys(tmp_path: Path, key: str) -> None:
    """Keys that aren't Airflow environment variable names are rejected and quoted."""
    assert error_for(tmp_path, json.dumps({key: "1"})) == (
        f"key {json.dumps(key)} isn't an Airflow environment variable name, for example "
        "AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT. See the README for converting MWAA's format."
    )


@pytest.mark.parametrize("value", ["60", "true", "false", "0", "null", "[]", '["' + SECRET + '"]', '{"k": "' + SECRET + '"}'])
def test_values_must_be_strings(tmp_path: Path, value: str) -> None:
    """Numbers, booleans, null, lists and objects are rejected."""
    assert error_for(tmp_path, '{"AIRFLOW__CORE__X": ' + value + "}") == (
        'value of AIRFLOW__CORE__X must be a string, for example "60". '
        "The image can't use numbers or booleans."
    )


def test_repeated_key_inside_a_value_is_not_a_warning(tmp_path: Path) -> None:
    """Only top-level keys are checked for repeats; an object value is just invalid."""
    assert error_for(tmp_path, '{"AIRFLOW__CORE__X": {"k": "1", "k": "2"}}').startswith(
        "value of AIRFLOW__CORE__X must be a string"
    )


@pytest.mark.parametrize(
    "value",
    ["", "\t" + SECRET, SECRET + "\n", "line1\r\nline2", SECRET + "\u00e9", "\u00e9", "\u0000", "\u007f", "\ud800", "a" * 65537],
)
def test_values_mwaa_rejects(tmp_path: Path, value: str) -> None:
    """Empty, control, non-ASCII and over-long values are rejected, as MWAA does."""
    assert error_for(tmp_path, json.dumps({"AIRFLOW__CORE__X": value})) == (
        "value of AIRFLOW__CORE__X must be 1 to 65536 printable ASCII characters, as MWAA requires"
    )


def test_main_prints_line_and_warnings(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """main prints the line on stdout, warnings on stderr, and returns 0."""
    path = write_json_text(tmp_path, '{"AIRFLOW__CORE__X": "a\'b", "AIRFLOW__CORE__X": "c\'d"}')
    assert main([path]) == 0
    captured = capsys.readouterr()
    assert captured.out == '{"AIRFLOW__CORE__X":"c\\u0027d"}\n'
    assert captured.err == (
        "WARNING: AIRFLOW__CORE__X appears more than once in --airflow-config; using the last value.\n"
    )


@pytest.mark.parametrize(
    "text",
    [
        '{"AIRFLOW__CORE__X": "' + SECRET + '\\t"}',
        '{"AIRFLOW__CORE__X": 1, "' + SECRET + '": "1"}',
        '{"AIRFLOW__CORE__X": ["' + SECRET + '"]}',
        '{"AIRFLOW__CORE__X": "\\q' + SECRET + '"}',
    ],
)
def test_main_reports_errors_without_values(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], text: str
) -> None:
    """main returns EX_USAGE, prints nothing on stdout and never shows a value."""
    assert main([write_json_text(tmp_path, text)]) == EX_USAGE
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.startswith("ERROR: ")
    assert SECRET not in captured.err


@pytest.mark.parametrize("argv", [[], ["a.json", "b.json"]])
def test_main_needs_one_argument(argv: List[str], capsys: pytest.CaptureFixture[str]) -> None:
    """main returns EX_USAGE unless it gets exactly one path."""
    assert main(argv) == EX_USAGE
    assert capsys.readouterr().err == "Usage: read_airflow_config.py <file>\n"


def test_script_exit_codes(tmp_path: Path) -> None:
    """Run as a script, it exits 0 for a valid file and 64 for an invalid one."""
    script = os.path.join(SCRIPT_DIR, "read_airflow_config.py")
    good = subprocess.run(
        [sys.executable, script, write_json_text(tmp_path, '{"AIRFLOW__CORE__X": "1"}')],
        capture_output=True,
        text=True,
        check=False,
    )
    assert (good.returncode, good.stdout) == (0, '{"AIRFLOW__CORE__X":"1"}\n')
    bad = subprocess.run(
        [sys.executable, script, str(tmp_path / "missing.json")],
        capture_output=True,
        text=True,
        check=False,
    )
    assert bad.returncode == 64
