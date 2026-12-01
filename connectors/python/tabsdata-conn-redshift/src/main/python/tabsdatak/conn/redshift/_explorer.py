#
#  Copyright 2026 Tabsdata Inc.
#

"""Redshift metadata explorer."""

from tabsdatak.conn.common._explorer import Column
from tabsdatak.conn.common.sql._explorer import SqlAlchemyConnectionExplorer, SQLEntity
from tabsdatak.conn.redshift import RedshiftDestConn

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._validation import quote_identifier

_YES = "YES"


class RedshiftConnectionExplorer(SqlAlchemyConnectionExplorer):
    """Redshift metadata via the redshift_connector driver.

    Reuses the shared :class:`SqlAlchemyConnectionExplorer` entity model
    (``SQLConnMetaModel`` / ``SQLEntity``) but replaces its SQLAlchemy
    introspection with queries against ``information_schema``, on the
    connection a write would make.
    """

    def check_connect(self, conn: RedshiftDestConn) -> None:
        session = _session(conn)
        try:
            session.query("SELECT 1")
        finally:
            session.close()

    def metadata(self, conn: RedshiftDestConn) -> list[SQLEntity]:
        schema = conn._schema()
        session = _session(conn)
        try:
            tables = session.query(
                "SELECT table_name FROM information_schema.tables"
                " WHERE table_schema = %s ORDER BY table_name",
                (schema,),
            )
            rows = session.query(
                "SELECT table_name, column_name, data_type, is_nullable"
                " FROM information_schema.columns WHERE table_schema = %s"
                " ORDER BY table_name, ordinal_position",
                (schema,),
            )
        finally:
            session.close()
        columns: dict[str, list[Column]] = {}
        for table, name, data_type, nullable in rows:
            columns.setdefault(table, []).append(
                Column(
                    name=name,
                    type=data_type,
                    nullable=str(nullable).upper() == _YES,
                )
            )
        return [
            SQLEntity(
                connection_type=self.meta_model,
                database=conn._database(),
                schema=schema,
                table=table,
                columns=columns.get(table, []),
            )
            for (table,) in tables
        ]

    def data(
        self, conn: RedshiftDestConn, entity: SQLEntity, limit: int = 100
    ) -> list[dict]:
        schema = entity.schema or conn._schema()
        table = f"{quote_identifier(schema)}.{quote_identifier(entity.table)}"
        names = [column.name for column in entity.columns]
        selected = ", ".join(quote_identifier(name) for name in names) or "*"
        session = _session(conn)
        try:
            rows = session.query(f"SELECT {selected} FROM {table} LIMIT {int(limit)}")
        finally:
            session.close()
        if not names:
            return [dict(enumerate(row)) for row in rows]
        return [dict(zip(names, row)) for row in rows]

    def make_url(self, conn: RedshiftDestConn) -> str:
        # This explorer bypasses SQLAlchemy entirely, so no engine URL is
        # ever built. Retained only to satisfy the abstract base; a call
        # here is a wiring mistake.
        raise NotImplementedError(
            "RedshiftConnectionExplorer talks to redshift_connector directly;"
            " make_url is not used."
        )


def _session(conn: RedshiftDestConn):
    # The driver is imported lazily, by the session, so merely importing
    # this module (e.g. a registry scan) doesn't pay for it.
    # noinspection PyProtectedMember
    from tabsdatak.conn.redshift._impl import connection_parameters

    # noinspection PyProtectedMember
    from tabsdatak.conn.redshift._session import RedshiftSession

    return RedshiftSession(connection_parameters(conn), transactional=False)
