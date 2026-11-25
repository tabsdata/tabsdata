#
# Copyright 2026 Tabsdata Inc.
#

"""
title: Window functions with over()
kind: transformer
connectors: []
tags: [tableframe, window, over, running-total, top-n, previous-row]
summary: >-
  over() evaluates an expression within the rows that share a key and keeps
  every row. Each order gets its customer's previous order amount (shift) and
  its customer's running total (cum_sum), both ordered by order_id;
  top_orders keeps the two largest orders of each country (rank), ties
  included.
"""

from tabsdatak.api import TableFrameSpec, transformer
from tabsdatak.tableframe.functions import col

SAMPLE = {
    "orders": {
        "order_id": [1, 2, 3, 4, 5, 6],
        "customer_id": [10, 11, 10, 10, 11, 12],
        "country": ["ES", "US", "ES", "ES", "US", "US"],
        "amount": [20.0, 5.0, 120.0, 30.0, 50.0, 50.0],
    },
}


@transformer(
    input_tables=["orders"],
    output_tables=["orders_with_history", "top_orders"],
)
def window_functions(
    orders: TableFrameSpec,
) -> tuple[TableFrameSpec, TableFrameSpec]:
    if orders is None:
        return None, None
    history = orders.with_columns(
        col("amount")
        .shift(1)
        .over("customer_id", order_by="order_id")
        .alias("previous_amount"),
        col("amount")
        .cum_sum()
        .over("customer_id", order_by="order_id")
        .alias("running_total"),
    ).sort("order_id")
    top = (
        orders
        .with_columns(
            col("amount").rank("min", descending=True).over("country").alias("position")
        )
        .filter(col("position") <= 2)
        .drop("position")
        .sort("country", "order_id")
    )
    return history, top
