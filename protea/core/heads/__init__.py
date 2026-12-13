"""The supervised heads: rung 10 of the literature ladder (WP-18, route step C6).

A supervised head is fitted on a cut's own state and scores every GO term of its
vocabulary from a protein's embedding vector (the Ankh base vector, raw, in the ladder's
toy). Two heads are fitted per cut, each nested in the shared folds of the instance and
cross-fitted inside the cut: 10a, a logistic regression per term with one shared L2
penalty, and 10b, the laboratory's multilayer perceptron
(:mod:`~protea.core.heads.definitions` states both and every constant).

A training set is written under one of two label rules: the experimental rule, each
member's closed experimental state (:mod:`~protea.core.heads.labels`), on which both heads
are fitted; and the rule by evidence group, every annotation of each member closed once
per evidence group with its own mask (:mod:`~protea.core.heads.evidence_labels`), on which
10b alone is fitted, one block of output columns per group, each block applied as a method
of its own.

The mechanism keeps the fit on a cluster and everything else on the platform:

1. ``export_head_training_set`` (a platform job) writes a cut's training set: the labels
   of the members at the cut, the vocabulary (under the experimental rule every live term
   of the cut's ontology but the roots, fixed without a label, so the nesting is exact;
   under the rule by evidence group one block per group of the terms its members hold)
   and the members' folds of the instance's shared assignment, with a manifest
   (:mod:`~protea.core.heads.files`);
2. ``deploy/cluster/supervised_head.sh`` runs ``python -m protea.core.heads.train``
   (:mod:`~protea.core.heads.train`) on a card: the vectors from the embedding bank
   already on the cluster, the positives held as compressed rows
   (:mod:`~protea.core.heads.head_data`), the nested fit (:mod:`~protea.core.heads.fit`),
   and the five fold models with the full model, a check and ``head.json``;
3. ``load_head_weights`` (a platform job) verifies that record and registers the six
   models as weights of kind ``supervised_head``, after the apply reproduces the
   cluster's own scores of the check's members;
4. ``apply_supervised_head`` (a platform job) scores a window's targets by the
   cross-fitting rule (:mod:`~protea.core.heads.apply`), one evidence group's block at a
   time for a head grouped by evidence; the method runtime image applies the same weights
   of an ungrouped head from a bundle that names its embedding backend
   (:mod:`protea.core.method_runtime.supervised_head`).

The pieces the cluster runs (``definitions``, ``files``, ``head_data``, ``networks``,
``fit``, ``train``) import neither the database nor the store; ``labels`` and
``evidence_labels`` read the database and run on the platform only.
"""
