#!/usr/bin/env python3
"""
Check the file given to run.sh with --airflow-config, and print it as one line.

The file is a JSON object that maps Airflow environment variable names, for example
AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT, to string values. This is the format the image reads
from MWAA__CORE__CUSTOM_AIRFLOW_CONFIGS. The rules accept everything Amazon MWAA accepts.

run.sh writes the printed line to .env in single quotes, so the line has no line breaks
and no single quotes. Messages name keys but never values, because values can be secrets.
This script runs with the host's python3 and uses only the standard library.
"""

import json
import re
import sys
from typing import Dict, List, Set, Tuple

# Exit code for invalid command-line usage (EX_USAGE in sysexits.h), as in run.sh.
EX_USAGE = 64

# The environment variable names MWAA makes from the keys it accepts.
KEY_PATTERN = re.compile(r"AIRFLOW__[A-Z][A-Z0-9_]*")

# MWAA's rule for each value: 1 to 65536 printable ASCII characters.
VALUE_PATTERN = re.compile(r"[ -~]+")
MAX_VALUE_LENGTH = 65536


class AirflowConfigError(Exception):
    """The --airflow-config file breaks one of the rules."""


class _JsonObject:
    """The key and value pairs of one JSON object, in file order, repeated keys included."""

    def __init__(self, pairs: List[Tuple[str, object]]) -> None:
        """Keep the pairs that json.loads read."""
        self.pairs = pairs


def _read_text(path: str) -> str:
    """Return the text of the file at path, or raise AirflowConfigError."""
    try:
        with open(path, "rb") as file:
            data = file.read()
    except FileNotFoundError:
        raise AirflowConfigError(f"--airflow-config file not found: {path}") from None
    except OSError as error:
        raise AirflowConfigError(
            f"--airflow-config file can't be read: {path} ({error.strerror})"
        ) from None
    try:
        # utf-8-sig also accepts a file that starts with a byte order mark.
        return data.decode("utf-8-sig")
    except UnicodeDecodeError as error:
        raise AirflowConfigError(
            f"--airflow-config is not valid JSON: it isn't UTF-8 text (byte {error.start})"
        ) from None


def _check_key(key: str) -> None:
    """Raise AirflowConfigError unless key is an Airflow environment variable name."""
    if not KEY_PATTERN.fullmatch(key):
        raise AirflowConfigError(
            f"key {json.dumps(key)} isn't an Airflow environment variable name, for example "
            "AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT. See the README for converting MWAA's format."
        )


def _check_value(key: str, value: object) -> str:
    """Return value if MWAA would accept it, or raise AirflowConfigError naming key."""
    if not isinstance(value, str):
        raise AirflowConfigError(
            f'value of {key} must be a string, for example "60". '
            "The image can't use numbers or booleans."
        )
    if len(value) > MAX_VALUE_LENGTH or not VALUE_PATTERN.fullmatch(value):
        raise AirflowConfigError(
            f"value of {key} must be 1 to {MAX_VALUE_LENGTH} printable ASCII characters, "
            "as MWAA requires"
        )
    return value


def read_airflow_config(path: str) -> Tuple[str, List[str]]:
    """
    Check the --airflow-config file at path.

    :param path: The file to read.
    :returns: The config as one line of compact JSON, and the warnings to print.
    :raises AirflowConfigError: If the file breaks a rule.
    """
    text = _read_text(path)
    try:
        parsed = json.loads(text, object_pairs_hook=_JsonObject)
    except json.JSONDecodeError as error:
        # Python's message can quote a character from the file after ": ", and some
        # messages end in " at". Drop the quoted text so no value leaks, and drop the
        # trailing " at" so the line below does not read "at at".
        reason = error.msg.split(": ", 1)[0]
        if reason.endswith(" at"):
            reason = reason[: -len(" at")]
        raise AirflowConfigError(
            f"--airflow-config is not valid JSON: {reason} at line {error.lineno} "
            f"column {error.colno}"
        ) from None
    if not isinstance(parsed, _JsonObject):
        raise AirflowConfigError("--airflow-config must be a JSON object")

    warned: Set[str] = set()
    warnings: List[str] = []
    # MWAA keeps the last value of a repeated key and validates only that one, so check
    # and use only each key's last value, never an earlier one. The key of every pair is
    # still checked, and the config keeps each key at the position it first appears.
    last_index: Dict[str, int] = {}
    for index, (key, _value) in enumerate(parsed.pairs):
        last_index[key] = index
    order: List[str] = []
    checked: Dict[str, str] = {}
    for index, (key, value) in enumerate(parsed.pairs):
        _check_key(key)
        if key in order:
            if key not in warned:
                warned.add(key)
                warnings.append(
                    f"{key} appears more than once in --airflow-config; using the last value."
                )
        else:
            order.append(key)
        if index == last_index[key]:
            checked[key] = _check_value(key, value)
    config: Dict[str, str] = {key: checked[key] for key in order}

    line = json.dumps(config, separators=(",", ":"), ensure_ascii=True)
    # .env holds the line in single quotes. A ' can only be inside a JSON string, where
    # \u0027 is the same character, so json.loads still returns the same config.
    return line.replace("'", "\\u0027"), warnings


def main(argv: List[str]) -> int:
    """
    Print the config line on stdout and any warnings on stderr.

    :param argv: The arguments after the script name, which must be one file path.
    :returns: 0, or EX_USAGE if the arguments or the file are invalid.
    """
    if len(argv) != 1:
        print("Usage: read_airflow_config.py <file>", file=sys.stderr)
        return EX_USAGE
    try:
        line, warnings = read_airflow_config(argv[0])
    except AirflowConfigError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return EX_USAGE
    for warning in warnings:
        print(f"WARNING: {warning}", file=sys.stderr)
    print(line)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
