#
# Copyright 2026 Tabsdata Inc.
#

"""One Redshift session: the connection every statement of a write runs on."""

from __future__ import annotations

import contextlib
import logging
from collections.abc import Iterator, Sequence
from typing import Any

from tabsdatak.conn.redshift.error import RedshiftErrorCode

logger = logging.getLogger(__name__)


class RedshiftSession:
    """A connection that runs a write's statements in one transaction, or
    commits each as it runs.

    Args:
        parameters: The keywords of ``redshift_connector.connect``.
        transactional: Whether the statements run in one transaction, ended
            by :meth:`commit` or :meth:`rollback`.
    """

    def __init__(self, parameters: dict[str, Any], *, transactional: bool) -> None:
        self._transactional = transactional
        try:
            import redshift_connector
        except ImportError as error:
            raise ImportError(
                "redshift-connector is required for the Redshift connector."
                " Install it with: pip install redshift-connector"
            ) from error
        try:
            self._connection = redshift_connector.connect(**parameters)
        except Exception as error:
            raise RedshiftErrorCode.REDSHIFT_5.exception(
                cause=error, host=parameters.get("host")
            )
        # The driver opens a transaction before the first statement unless
        # told to commit each one.
        self._connection.autocommit = not transactional

    @property
    def transactional(self) -> bool:
        return self._transactional

    @contextlib.contextmanager
    def autocommitting(self) -> Iterator[None]:
        """Commit each statement run in the block as it runs, for the ones
        Redshift refuses inside a transaction. Whatever transaction is open
        is rolled back first, so the block goes ahead of a write's own
        statements, never among them."""
        if not self._transactional:
            yield
            return
        self._connection.rollback()
        self._connection.autocommit = True
        try:
            yield
        finally:
            self._connection.autocommit = False

    def keep_case(self, case_sensitive: bool) -> None:
        """Make the session keep the case of a quoted identifier, or lower
        it, whatever the user's or the database's default is."""
        value = "true" if case_sensitive else "false"
        with self.autocommitting():
            self.execute(f"SET enable_case_sensitive_identifier TO {value}")

    def execute(self, statement: str, parameters: Sequence[Any] | None = None) -> None:
        """Run one statement. The driver sends it as it is: it splits
        nothing on ``;``."""
        cursor = self._connection.cursor()
        try:
            _run(cursor, statement, parameters)
        finally:
            cursor.close()

    def query(
        self, statement: str, parameters: Sequence[Any] | None = None
    ) -> list[tuple]:
        cursor = self._connection.cursor()
        try:
            _run(cursor, statement, parameters)
            return [tuple(row) for row in cursor.fetchall()]
        finally:
            cursor.close()

    def commit(self) -> None:
        if self._transactional:
            self._connection.commit()

    def rollback(self) -> None:
        if not self._transactional:
            return
        try:
            self._connection.rollback()
        except Exception:  # noqa: BLE001 -- the failure being handled matters
            logger.warning("Could not roll the transaction back", exc_info=True)

    def close(self) -> None:
        try:
            self._connection.close()
        except Exception:  # noqa: BLE001 -- nothing left to do with it
            logger.debug("Could not close the connection", exc_info=True)


def _run(cursor: Any, statement: str, parameters: Sequence[Any] | None) -> None:
    # Without parameters the driver sends the text untouched; with them it
    # reads every % outside a quoted string as a placeholder.
    if parameters is None:
        cursor.execute(statement)
    else:
        cursor.execute(statement, tuple(parameters))
