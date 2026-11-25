#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

from tabsdatak.api import TableFrameSpec, subscriber
from tabsdatak.conn.localfile import LocalFileDest
from tabsdatak.tableframe.functions import col

DESTINATION = LocalFileDest(paths=["sink.parquet"])


@subscriber(destination=DESTINATION, input_tables=["c/orders"])
def deliver_orders(orders: TableFrameSpec) -> TableFrameSpec:
    return orders.filter(col("amount") > 10.0)
