"""Where the acceptance package of the published reference window lives on this machine.

``PROTEA_ACCEPTANCE_PACKAGE_DIR`` names it; its earlier name is still read
(:data:`protea.core.earlier_names.SETTINGS`), and without either the default is the
handoff directory the reconstruction was delivered to.
"""

from __future__ import annotations

import os
import warnings
from pathlib import Path

from protea.core.earlier_names import SETTINGS

#: The variable that names the package.
VARIABLE = "PROTEA_ACCEPTANCE_PACKAGE_DIR"


def acceptance_package_dir(default: Path) -> Path:
    """The package directory: the variable, else its earlier name (warned), else ``default``."""
    if VARIABLE in os.environ:
        return Path(os.environ[VARIABLE])
    for earlier, current in SETTINGS.items():
        if current == VARIABLE and earlier in os.environ:
            warnings.warn(
                f"{earlier} is deprecated; set {VARIABLE}", DeprecationWarning, stacklevel=2
            )
            return Path(os.environ[earlier])
    return default
