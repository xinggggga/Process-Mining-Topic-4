"""Canonical identities and immutable, content-addressed JSON snapshots."""

from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import tempfile

from .validation import require


def normalize(value):
    if isinstance(value, dict):
        return {key: normalize(value[key]) for key in sorted(value)}
    if isinstance(value, list):
        return [normalize(item) for item in value]
    if type(value) in (int, float):
        # Numeric 1 and 1.0 must identify the same concrete setting. Floats
        # retain their full round-trip precision; no tolerance-based merging.
        decimal = Decimal(str(value))
        require(decimal.is_finite(), "Cannot normalize nonfinite numbers")
        if decimal == decimal.to_integral_value():
            return int(decimal)
        return float(decimal)
    return value


def canonical(value):
    return json.dumps(normalize(value), sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False)


def stable_id(prefix, value):
    return prefix + "_" + hashlib.sha256(canonical(value).encode()).hexdigest()


def content_hash(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return "sha256:" + digest.hexdigest()


def persist_snapshot(directory, kind, version, payload):
    """Publish a complete file atomically, without replacing an existing file.

    A hard link publishes the temporary file with exclusive creation semantics.
    Concurrent identical writes are safe; corrupt/conflicting history is an error.
    """
    directory = Path(directory) / kind
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{version}.json"
    encoded = (json.dumps(normalize(payload), sort_keys=True, ensure_ascii=False,
                          indent=2, allow_nan=False) + "\n").encode()
    fd, temporary = tempfile.mkstemp(prefix=".snapshot-", dir=directory)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            require(path.read_bytes() == encoded,
                    f"Historical artifact conflict at {path}; refusing to overwrite")
    finally:
        os.unlink(temporary)
    return path
