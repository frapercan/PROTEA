"""The one refusal the router's modules share.

It lives apart so that the columns a row contributes can refuse a member whose label collides
with a shape column without importing the fit, and the fit can raise the same class.
"""

from __future__ import annotations

__all__ = ["RouterUnfittable"]


class RouterUnfittable(ValueError):
    """The rows cannot carry a router: no mass, one class only, or a fold with no rows."""
