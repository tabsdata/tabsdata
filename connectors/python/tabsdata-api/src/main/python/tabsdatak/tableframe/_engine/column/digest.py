#
# Copyright 2026 Tabsdata Inc.
#

"""Digests of column values that stay the same across releases.

A digest that is stored -- a row hash, a surrogate key -- is compared with the
ones computed by later runs, so it must not change with the polars version,
the platform or the release. Polars' own ``hash`` gives no such guarantee.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import polars as pl_


def sha256(expression) -> pl_.Expr:
    """The SHA-256 digest of each string or binary value, as 64 lowercase
    hexadecimal characters; null for a null value."""
    from polars.plugins import register_plugin_function

    from tabsdata.expansions.tableframe.expressions import PLUGIN_PATH

    return register_plugin_function(
        plugin_path=PLUGIN_PATH,
        function_name="_sha256",
        args=expression,
        is_elementwise=True,
    )
