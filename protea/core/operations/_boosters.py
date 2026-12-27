"""Storing a fitted booster's model text in the calibration store, under its own sha256.

Two operations store their boosters through this helper: the reranker over sources and the
router over the stratum mixture's members. The key is the model text's own digest, so a rebuild
that produces the same model writes the same key and the store keeps one copy; and the entry in
the weights document carries that digest, so an apply can verify what it loaded is what the fit
wrote.

A third copy of the same few lines is still private to ``fit_own_annotation_ranker``, which this
change did not move because nothing in it needed touching. It is the copy that would drift, and
migrating it is a cleanup of its own rather than part of adding the router.
"""

from __future__ import annotations

import hashlib
from typing import Any

__all__ = ["stored_booster"]


def stored_booster(store: Any, kind: str, booster: Any, what: dict[str, Any]) -> dict[str, Any]:
    """Put one booster's model text in the store under its sha256; its entry in the document.

    ``what`` names the booster in the document (which fold it left out, which choice it was) and
    is carried through unchanged beside the key, the digest and the size.
    """
    body = booster.model_to_string().encode()
    sha = hashlib.sha256(body).hexdigest()
    key = f"model-weights/{kind}/booster-{sha}.txt"
    store.put(key, body)
    return {**what, "uri": key, "sha256": sha, "bytes": len(body)}
