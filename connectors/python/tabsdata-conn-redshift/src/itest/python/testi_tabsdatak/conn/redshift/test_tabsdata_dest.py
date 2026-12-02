#
# Copyright 2026 Tabsdata Inc.
#

"""Redshift destination-plugin integration tests using tabsdata, on a
provisioned cluster and on a serverless workgroup."""

from __future__ import annotations

from pathlib import Path

import pytest
from tabsdatax.itest.fixture.backends.redshiftprovisioned import (
    RedshiftProvisionedDomain,
    redshiftprovisioned_domain,
)
from tabsdatax.itest.fixture.backends.redshiftserverless import (
    RedshiftServerlessDomain,
    redshiftserverless_domain,
)
from tabsdatax.itest.fixture.functions.harness import (
    CollectionFactory,
    assert_frames_match,
    run_function,
)
from tabsdatax.itest.fixture.instances.tabsdata import Instance, tabsdata_instance
from testi_tabsdatak.conn.common.function_project import function_module
from testi_tabsdatak.conn.redshift.backend import RedshiftDomain, dest_conn, store

from tabsdatak.conn.dev import DataGenSrcConn

pytestmark = [pytest.mark.redshift, pytest.mark.xdist_group("redshift_seq")]

# The functions these tests register live in `functions/`, checked in as a user
# project would have them; that directory is the project_root they are bundled
# from.
FUNCTIONS = Path(__file__).parent / "functions"
publisher = function_module(FUNCTIONS, "publisher")
subscriber = function_module(FUNCTIONS, "subscriber")


def _subscriber_writes_table(
    domain: RedshiftDomain, collection_factory: CollectionFactory
) -> None:
    # The subscriber reads a tabsdata table, so the input table is filled by the
    # dev data generator -- its rows live in the publisher module, so no other
    # connector and no external system feed this test.
    # OS/kminus does not auto-trigger subscribers, so trigger it directly.
    db = store(domain)
    source = collection_factory(
        "sources", DataGenSrcConn(), publisher.SOURCE_COLLECTION
    )
    run_function(
        source, publisher.pub_subscriber_writes_table_to_redshift_domain, FUNCTIONS
    )

    destination = collection_factory("destinations", dest_conn(domain))
    try:
        run_function(
            destination,
            subscriber.sub_subscriber_writes_table_to_redshift_domain,
            FUNCTIONS,
        )
        assert_frames_match(
            db.read_table(subscriber.SUBSCRIBED_TABLE), publisher.GENERATED_FRAME
        )
    finally:
        db.drop_table(subscriber.SUBSCRIBED_TABLE)


@tabsdata_instance(consumer="tdtest")
@redshiftprovisioned_domain("redshiftprovisioned")
def test_subscriber_writes_table_to_redshift_provisioned_domain(
    instance_tdtest: Instance,
    domain_redshiftprovisioned: RedshiftProvisionedDomain,
    collection_factory: CollectionFactory,
) -> None:
    _subscriber_writes_table(domain_redshiftprovisioned, collection_factory)


@tabsdata_instance(consumer="tdtest")
@redshiftserverless_domain("redshiftserverless")
def test_subscriber_writes_table_to_redshift_serverless_domain(
    instance_tdtest: Instance,
    domain_redshiftserverless: RedshiftServerlessDomain,
    collection_factory: CollectionFactory,
) -> None:
    _subscriber_writes_table(domain_redshiftserverless, collection_factory)
