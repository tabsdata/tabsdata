#
# Copyright 2026 Tabsdata Inc.
#

"""
title: Work through a backlog of new versions a few at a time
kind: transformer
connectors: []
tags: [incremental, new, batch, backlog]
summary: >-
  Cleans the batches of an incremental orders table into orders_clean, at
  most ten versions per run. orders@INITIAL~1..NEW:10 leaves out the
  table's first version (an initial bulk load) and reads the oldest ten
  versions this function has not read yet; the rest wait, in order, for
  the next run, which only a trigger starts. Without :10 a run reads every
  unread version, and with <id>..NEW instead the start is a version id of
  tdk table versions. A run that brings none returns an empty frame with
  orders' columns, so an @NEW reader of orders_clean never gets a batch
  twice. Cancelled versions never count, neither in the start nor in a
  batch.
"""

from tabsdatak.api import TableFrameSpec, TableFramesSpec, transformer
from tabsdatak.tableframe.functions import col, concat

SAMPLE = {
    "new_orders": {"order_id": [3, 4], "amount": [12.5, -1.0]},
    "orders": {"order_id": [3, 4], "amount": [12.5, -1.0]},
}


@transformer(
    input_tables=["orders_src/orders@INITIAL~1..NEW:10", "orders_src/orders@HEAD"],
    output_tables=["orders_clean"],
)
def new_backlog(new_orders: TableFramesSpec, orders: TableFrameSpec) -> TableFrameSpec:
    if orders is None:
        return None
    batch = concat(new_orders)
    if batch is None:
        batch = orders.clear()
    return batch.filter(col("amount") > 0)
