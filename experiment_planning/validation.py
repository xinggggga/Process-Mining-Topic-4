"""Small shared validation helpers, independent of algorithm specifications."""

import math
import re


class ConfigurationError(ValueError):
    """A configuration cannot safely be used to plan experiments."""


def require(condition, message):
    if not condition:
        raise ConfigurationError(message)


def fields(value, required, optional=(), where="configuration"):
    require(isinstance(value, dict), f"{where}: expected a mapping")
    require(not (set(required) - value.keys()),
            f"{where}: missing fields {sorted(set(required) - value.keys())}")
    require(not (value.keys() - set(required) - set(optional)),
            f"{where}: unknown fields {sorted(value.keys() - set(required) - set(optional))}")


def identifier(value, where):
    require(isinstance(value, str) and re.fullmatch(r"[a-z][a-z0-9_]*", value) is not None,
            f"{where}: use a lowercase identifier containing letters, digits, underscores")


def number(value, where):
    require(type(value) in (int, float) and math.isfinite(value),
            f"{where}: expected a finite number, not a boolean")


def boolean(value, where):
    require(type(value) is bool, f"{where}: expected true or false")
