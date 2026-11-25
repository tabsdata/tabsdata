#
# Copyright 2026 Tabsdata Inc.
#

"""What Tabsdata knows about the table version a `TableFrame` was read from.

`TableFrame.context` returns it. The values come with the input, so reading
them reads no data. They are the same for every row of a frame read from one
table version, and are also on each row as the `$td.ver.*` system columns,
which keep each row's own values when frames are combined.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class TableFrameContext:
    """The table version a `TableFrame` was read from.

    :categories: attributes

    Every value is `None` for a frame not read from a table, such as one
    built with `TableFrame.from_dict`. After an operation on several frames,
    such as a `join` or a `concat`, it describes the first one; read the
    `$td.ver.*` columns for the version of each row.

    Each run writes a new version of every table it produces, even when the
    function returns `None` for one. Such a version holds the data of the
    version before it: its `version_created` is that earlier version's
    `version_logical`. A function that reads every new version (`@NEW`) has
    already received that data when `version_created` differs from
    `version_logical`, and may skip it.

    Attributes:
        version_execution: The execution that wrote the version.
        version_transaction: The transaction that wrote the version.
        version_physical: The stored copy of the version that was read.
        version_logical: The version read.
        version_created: The version whose data it holds: `version_logical`
            itself, or an earlier version when the run that made this one
            wrote no data for the table.
        version_timestamp: When the run that wrote the version was triggered.

    Examples:
        .. code-block:: python

            new = [
                tf
                for tf in versions
                if tf.context.version_created == tf.context.version_logical
            ]
    """

    version_execution: str | None = None
    version_transaction: str | None = None
    version_physical: str | None = None
    version_logical: str | None = None
    version_created: str | None = None
    version_timestamp: datetime | None = None
