#
# Copyright 2026 Tabsdata Inc.
#

"""Redshift's half of the shared merge driver.

The ordering and the CDC coalesce live in
``tabsdatak.conn.common.sql._merge``; this module is what Redshift does
differently -- staging through S3 into a temporary table, evolving the
target with ``ALTER`` statements, and a ``MERGE`` grammar with one
``WHEN MATCHED`` clause and no predicate on it.
"""

from __future__ import annotations

import contextlib
import logging
from collections.abc import Iterator
from typing import TYPE_CHECKING

# noinspection PyProtectedMember
from tabsdatak.conn.common.sql._merge import WatermarkCfg

# noinspection PyProtectedMember
from tabsdatak.conn.common.sql._merge.dialect import (
    MergeDialect,
    MergeErrors,
    MergeSyntax,
    Staged,
)

# noinspection PyProtectedMember
from tabsdatak.conn.common.sql._schema.policy import SchemaEvolution

# noinspection PyProtectedMember
from tabsdatak.conn.common.sql._watermark import watermarked_batch

# noinspection PyProtectedMember
from tabsdatak.conn.redshift import _iceberg, _types

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._staging import S3Staging

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._validation import quote_identifier

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._warehouse import RedshiftWarehouse
from tabsdatak.conn.redshift.error import RedshiftErrorCode

if TYPE_CHECKING:
    import polars as pl

logger = logging.getLogger(__name__)

_ERRORS = MergeErrors(
    marker_absent=RedshiftErrorCode.REDSHIFT_26.exception,
    keys_absent=RedshiftErrorCode.REDSHIFT_27.exception,
    no_shared_columns=RedshiftErrorCode.REDSHIFT_25.exception,
    ambiguous_column=RedshiftErrorCode.REDSHIFT_28.exception,
)


def merge_syntax(transactional: bool, mode: str) -> MergeSyntax:
    """Redshift's ``MERGE``: no alias for the target, a bare column name on
    the left of an update item, and one ``WHEN MATCHED`` clause that takes no
    predicate, so the mode ``"sql"`` writes with an ``UPDATE`` and an
    ``INSERT`` instead. It has no clause for the target rows the batch lacks
    and no ``INSERT OVERWRITE``, so a batch that loads or truncates the table
    deletes its rows and inserts the batch's, with a ``TRUNCATE`` only when
    there is no transaction for it to commit."""
    return MergeSyntax(
        target_aliased=False,
        update_qualified=False,
        clause_predicates=False,
        marker_exact=mode == "sql",
        replace="delete" if transactional else "truncate",
    )


class RedshiftMergeDialect(MergeDialect):
    """Drives the merge of one table over a warehouse's session.

    Args:
        warehouse: The warehouse the target is in.
        staging: The subscriber's staging folder.
        name: What the files staged for this table are named after.
        mode: ``RedshiftDest.dest_cfg["redshift.merge_mode"]``.
    """

    def __init__(
        self,
        warehouse: RedshiftWarehouse,
        staging: S3Staging,
        name: str,
        mode: str = "redshift",
    ) -> None:
        self._warehouse = warehouse
        self._staging = staging
        self._name = name
        self._mode = mode
        self._batch = _iceberg.Batch()

    @property
    def syntax(self) -> MergeSyntax:
        return merge_syntax(self._warehouse.session.transactional, self._mode)

    @property
    def errors(self) -> MergeErrors:
        return _ERRORS

    def quote_column(self, name: str) -> str:
        return quote_identifier(name)

    def fold(self, name: str) -> str:
        return self._warehouse.fold(name)

    def target_qualifier(self, target: str) -> str:
        return quote_identifier(self._warehouse.parts(target)[1])

    def adapt_batch(self, frame: pl.LazyFrame) -> pl.LazyFrame:
        return _types.adapted(frame)

    def check_watermark_column(self, target: str, watermark_cfg: WatermarkCfg) -> bool:
        return self._warehouse.is_stamped(
            target, watermark_cfg.column, watermark_cfg.transaction_id
        )

    @contextlib.contextmanager
    def staging(
        self,
        target: str,
        batch: pl.LazyFrame,
        watermark_cfg: WatermarkCfg | None = None,
    ) -> Iterator[Staged]:
        """Stage the batch in S3 and ``COPY`` it into a temporary table of its
        own layout, marker column included: the statements read the marker
        off it.

        The watermark is written into the batch before it is staged, so the
        rows the merge writes carry it. The temporary table is dropped once
        the merge is done; after a failure it goes with the session, where a
        statement would only fail again.
        """
        if watermark_cfg is not None:
            batch = watermarked_batch(
                batch, watermark_cfg.column, watermark_cfg.transaction_id
            )
        staged = self._staging.stage(self._name, target, batch)
        self._batch = staged.batch
        columns = _types.batch_columns(staged.schema, target, self.fold)
        stage = self._warehouse.create_stage(columns)
        if staged.manifest is not None:
            nested = any(_types.is_nested(entry.type) for entry in staged.schema)
            self._warehouse.copy(stage, staged.manifest, nested)
        yield Staged(relation=stage, columns=columns)
        self._warehouse.drop(stage)

    def ensure_target(self, target: str, staged: Staged, marker: str) -> None:
        if self._warehouse.table_exists(target):
            return
        self._warehouse.create_table(
            target,
            [
                (name, type_)
                for name, type_ in staged.columns
                if self.fold(name) != self.fold(marker)
            ],
        )

    def target_columns(self, target: str) -> list[tuple[str, str]]:
        return self._warehouse.target_columns(target)

    def execute(self, statement: str) -> None:
        self._warehouse.execute(statement)

    def evolve(
        self, target: str, staged: Staged, marker: str, evolution: SchemaEvolution
    ) -> list[str]:
        return _iceberg.evolve(
            self, target, staged.columns, self._batch, evolution, marker=marker
        )

    def ensure_watermark_column(
        self, target: str, watermark_cfg: WatermarkCfg | None
    ) -> list[str]:
        if watermark_cfg is None:
            return []
        added = self._warehouse.ensure_watermark_column(target, watermark_cfg.column)
        return [watermark_cfg.column] if added else []
