"""Explainers: a set's rows explained on request from the inputs its meta names.

One module per method family; each recomputes a row's explanation together with its
score along the writer's own code, so a writer need not store an explanation per row.
"""
