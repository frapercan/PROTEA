"""GO term codes per cut: one vector per live GO term of an opening cut's ontology snapshot.

Each code comes from one label-free source, a ``term_code_source`` (ADR-D69, decision 3):
``ontology``, the reference, a rewrite of anc2vec over the relations of the snapshot's GO
release; ``typed_relation_profile``, the typed relational profile of the same release; and
``text``, the name and definition of each term through the admitted text encoder. Each
source's codes are reduced to their signal subspace and whitened
(:mod:`protea.core.term_codes.whitening`), one file and one weights row per opening cut and
source (:mod:`protea.core.term_codes.codes`).

The readers a method imports are re-exported here, and need neither the database nor a
deep-learning library. The builders of the three sources run on a cluster.
"""

from protea.core.term_codes.codes import (
    TERM_CODE_SOURCES,
    WEIGHTS_KIND_OF_SOURCE,
    TermCodeMatrix,
    TermCodes,
    TermCodesRefused,
    joined_term_code_matrix,
    raw_term_code_matrix,
    read_term_codes,
    term_code_matrix,
)

__all__ = [
    "TERM_CODE_SOURCES",
    "WEIGHTS_KIND_OF_SOURCE",
    "TermCodeMatrix",
    "TermCodes",
    "TermCodesRefused",
    "joined_term_code_matrix",
    "raw_term_code_matrix",
    "read_term_codes",
    "term_code_matrix",
]
