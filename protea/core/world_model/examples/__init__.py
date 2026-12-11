"""The world model's examples: a cut's graph and states, the masks, their calibration, the batches.

- :mod:`~protea.core.world_model.examples.graph`: the cut's graph on a device and its closure
  operators;
- :mod:`~protea.core.world_model.examples.state_tables`: the members' states at the cut;
- :mod:`~protea.core.world_model.examples.masks`: what a training example hides;
- :mod:`~protea.core.world_model.examples.calibration`: the masks' settings from the cut's own
  past rebuilt from annotation dates;
- :mod:`~protea.core.world_model.examples.twins`: the twin rule and the neighbours' tokens;
- :mod:`~protea.core.world_model.examples.batches`: the training, validation and application
  batches, pure functions of the seed and the step.
"""
