"""The annotation world model of rung 12c, ported from the laboratory (sf-jepa ``e2ea695``).

A set-attention trunk reads a protein's fronts at a cut (its sequence vector, its visible
experimental leaves and their pooled closure per aspect, its denied terms and its neighbours)
through three aspect queries, and predicts per aspect the slots of the GO term set a mask hid
from its experimental state; codecs of GO terms and of term sets, built on the cut's GO term
codes, decode any live term of the cut's graph against those slots.

- :mod:`~protea.core.world_model.definitions`: the method's identity, its fronts and settings;
- :mod:`~protea.core.world_model.fusion`, :mod:`~protea.core.world_model.sequence_head`: the trunk;
- :mod:`~protea.core.world_model.codecs`: the term frame, the term codec, the set codec;
- :mod:`~protea.core.world_model.network`: the slot head, the read-back probe, the losses;
- :mod:`~protea.core.world_model.losses`: the losses' arithmetic and the information pooling;
- :mod:`~protea.core.world_model.examples`: the cut's graph and states, the masks, their
  calibration, the twins and the token batches;
- :mod:`~protea.core.world_model.train`: the staged fit with exact resume;
- :mod:`~protea.core.world_model.cut_states`: a cut's states and its past rebuilt from dates;
- :mod:`~protea.core.world_model.files`: the training set's files and their readers;
- :mod:`~protea.core.world_model.apply`: the scores of a window's targets from a bundle's files.

Every module imports without the laboratory's package and without a database.
"""
