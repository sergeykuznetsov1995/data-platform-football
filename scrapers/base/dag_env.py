"""Validated environment variable builders for Airflow BashOperator tasks."""

from __future__ import annotations

import math
import re
from typing import Any, Mapping

_ENV_NAME_RE = re.compile(r"^[A-Z_][A-Z0-9_]*\Z")


def validate_env_name(name: str) -> str:
    """Ensure an environment variable name is uppercase POSIX identifier format."""
    if not isinstance(name, str) or not _ENV_NAME_RE.fullmatch(name):
        raise ValueError(
            f"Invalid environment variable name {name!r}; expected ^[A-Z_][A-Z0-9_]*$"
        )
    return name


def validate_env_value(
    value: Any,
    *,
    name: str = "",
    allow_newlines: bool = False,
) -> str:
    """Validate and stringify a scalar env var value for Airflow BashOperator.

    Booleans serialize as lowercase ``'true'`` / ``'false'``. ``None``, non-finite
    floats, NUL bytes, and (by default) newlines raise ``ValueError``.
    """
    label = f" for {name}" if name else ""
    if value is None:
        raise ValueError(f"Environment value{label} must not be None")
    if isinstance(value, bool):
        text = "true" if value else "false"
    elif isinstance(value, int):
        text = str(value)
    elif isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"Environment float value{label} must be finite, got {value!r}")
        text = str(value)
    elif isinstance(value, str):
        text = value
    else:
        raise ValueError(
            f"Environment value{label} must be a scalar (str/int/float/bool), "
            f"got {type(value).__name__}"
        )

    if "\x00" in text:
        raise ValueError(f"Environment value{label} must not contain NUL bytes")
    if not allow_newlines and ("\n" in text or "\r" in text):
        raise ValueError(f"Environment value{label} must not contain CR/LF newlines")
    return text


def safe_dag_env(
    values: Mapping[str, Any],
    *,
    allow_newlines: bool = False,
) -> dict[str, str]:
    """Return a validated ``dict[str, str]`` suitable for ``BashOperator(env=...)``."""
    return {
        validate_env_name(key): validate_env_value(
            val, name=key, allow_newlines=allow_newlines
        )
        for key, val in values.items()
    }
