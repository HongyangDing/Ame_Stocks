"""Stable internal API for loading the exact S7.5 event-binding snapshot.

The implementation first shipped with S8. This facade keeps later stages from
depending on a private S8 symbol while preserving exact replay of the already
published S8 release.
"""

from __future__ import annotations

from pathlib import Path

from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.s8_ipos import (
    AliasIdentityInterval,
    S8IpoError,
    S75IdentitySnapshot,
    _load_s75_identity_snapshot,
)


class S75IdentitySnapshotError(RuntimeError):
    """Raised when the exact S7.5 marker or alias rowset cannot reproduce."""


def load_s75_identity_snapshot(
    root: Path,
    marker_artifact: ArtifactPin | None = None,
) -> S75IdentitySnapshot:
    try:
        return _load_s75_identity_snapshot(root, marker_artifact=marker_artifact)
    except S8IpoError as exc:
        raise S75IdentitySnapshotError(str(exc)) from exc


__all__ = [
    "AliasIdentityInterval",
    "S75IdentitySnapshot",
    "S75IdentitySnapshotError",
    "load_s75_identity_snapshot",
]
