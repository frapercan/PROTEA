# GO term-code fixtures

`thirty_terms.obo` is a synthetic GO-shaped release (`data-version: releases/2022-07-01`)
of 30 live terms and one obsolete term. Only the three roots carry real GO ids and names; the
other ids are invented. It touches every relation the sources read: `is_a` and `part_of`
inside an aspect, the three `regulates`, `occurs_in` from a process to a component,
`happens_during` and `ends_during`, `has_part`, a `part_of` that crosses aspects, a cycle of
two terms, an edge to the obsolete term, trailing comments and qualifiers, `intersection_of`
lines and a `[Typedef]` stanza.

`laboratory_outputs.npz` holds what the laboratory's code gives on it: the live GO ids, the
`ontology` codes (`terms/anc2vec.py`, `train_anc2vec` with its defaults: 200 values, 100
epochs, seed 0, batches of 64, on the CPU) and the `typed_relation_profile` codes
(`terms/typed.py`, `typed_profile` then `ppmi_svd_rect` with 512 values). The code is a
`git archive` of the laboratory at `9977c45` of six files (`src/sfjepa/__init__.py`,
`obo.py`, `ontology.py`, `terms/__init__.py`, `terms/anc2vec.py`, `terms/typed.py`),
identical at `e2ea695`; no path of the archive matched seal, sello or 230. It ran on one
thread in the laboratory's environment: Python 3.14.4, numpy 2.5.4, scipy 1.18.1, torch
2.11.0+cu130.

## The tolerances

The same code ran again in PROTEA's dev environment (Python 3.12.13, numpy 2.4.6, scipy
1.17.1, torch 2.12.0+cu130, one thread), and the port ran there too:

| Source | Laboratory against dev environment | Port against dev environment | CI tolerance |
|---|---|---|---|
| `ontology`, the codes | 0.0 | 0.0 | 1e-5 on the codes |
| `typed_relation_profile`, the codes | 4.57 | 0.0 | not compared |
| `typed_relation_profile`, the Gram matrix | 5.4e-6 | 0.0 | 1e-5 on the Gram matrix |

The truncated decomposition does not identify its singular vectors' signs: between scipy
1.18.1 and 1.17.1, 13 of the 29 directions come back with the other sign, and directions of
nearly equal singular values turn slightly (1.6e-4 once the signs are aligned). The parity of
that source therefore reads the Gram matrix `X X^T` of its codes, which neither changes, and
its tolerance is the largest difference rounded up to the next power of ten (block design
3.10).

The ontology codes are equal on the dev environment but not across processors: on the
continuous-integration runner (another x86 processor, the same versions, one thread) the
largest difference to the laboratory's codes is 1.1e-6, so by the same rule their tolerance
is 1e-5. Codes built on a graphics card are recorded as equal within tolerance, not bit for
bit.

To regenerate, run the six files' `read_obo`, `build_dag` with `train_anc2vec(dag,
device="cpu")`, and `typed_profile` with `ppmi_svd_rect(profile, d=512)` on
`thirty_terms.obo` with `torch.set_num_threads(1)`, and store the ids and both matrices under
the names above.
