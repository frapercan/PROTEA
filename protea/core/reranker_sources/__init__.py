"""The trees over the sources (rung 11a): a reranker over what a stack of sources stored.

:mod:`protea.core.reranker_sources.features` computes the contract's source
families (protea-contracts 2.0.0) for the candidates of a window from what each
sub-source of a declared stack stored about them (:mod:`~protea.core.reranker_sources.columns`
names their columns); :mod:`~protea.core.reranker_sources.encoding` codes the categorical
columns as the trees read them; :mod:`~protea.core.reranker_sources.trainer` fits the
trees, nested in the shared folds, streamed from an export's files; and
:mod:`~protea.core.reranker_sources.cells` maps their scores per cell into probabilities.
"""
