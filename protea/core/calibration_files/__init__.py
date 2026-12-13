"""The calibration fits as a cluster file stage: their inputs exported, fitted, read back.

``fit_regime_calibration`` (rungs 5 and 7), ``fit_calibrated_maximum`` (rungs 8 and 11a)
and ``fit_stratum_mixture`` read their rows from the platform's store and fit them in the
worker's memory, which the full corpus outgrows. Each can instead run as three steps:

1. **Export**, on the platform (the fit's payload with ``export_inputs``): the rows the fit
   would fit on, and nothing else, as parquet files and a manifest in the store
   (:mod:`~protea.core.calibration_files.inputs`). Only fitting windows that end at or
   before cut 211 are exported.
2. **Fit**, on a cluster's CPU node (``deploy/cluster/calibration_fit.sh``,
   :mod:`~protea.core.calibration_files.stage`): the platform's own pure fit on a copy of
   the export, written as a folder with its record last
   (:mod:`~protea.core.calibration_files.fits`).
3. **Read back**, on the platform (the fit's payload with ``fit_dir`` and
   ``record_sha256``): the folder held to the export, to the code of the platform's
   checkout, to the rows the platform reads now, to its own models and to the model it
   serves (:mod:`~protea.core.calibration_files.served`), then everything after the fit
   (the restored pieces, the thresholds, the out-of-fold artifact and the document)
   computed as for a fit made on the platform. With ``reproduces_weights_id`` the read is
   refused, and nothing registered, unless it is that fit made on the platform, to the
   byte.

The modules here are pure (numpy, pyarrow, scipy and the calibration and mixture cores),
so the cluster runs them from the same files the platform does.
"""
