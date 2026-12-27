"""Storing a fitted booster's model text in the calibration store, under its own sha256.

Three operations store their boosters through this helper: the reranker over sources, the router
over the stratum mixture's members, and the own-annotation ranker. The key is the model text's
own digest, so a rebuild that produces the same model writes the same key and the store keeps one
copy; and the entry in the weights document carries that digest, so an apply can verify what it
loaded is what the fit wrote.

``kind`` is an argument and not a constant of this module because the key must name the kind of
the fit that is storing the booster, and the three callers register three different kinds.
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
