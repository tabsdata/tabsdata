#
# Copyright 2026 Tabsdata Inc.
#

"""Redshift destination-plugin integration tests on a serverless workgroup,
using a fabricated context. The cases are in ``cases.py``, shared with the
provisioned tests."""

from __future__ import annotations

from pathlib import Path

import pytest
from tabsdatax.itest.fixture.backends.redshiftserverless import (
    RedshiftServerlessDomain,
    redshiftserverless_domain,
)
from testi_tabsdatak.conn.redshift import cases

pytestmark = [pytest.mark.redshift, pytest.mark.xdist_group("redshift_seq")]


@redshiftserverless_domain("redshiftserverless")
def test_append_creates_then_appends(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path
) -> None:
    cases.append_creates_then_appends(domain_redshiftserverless, tmp_path)


@redshiftserverless_domain("redshiftserverless")
def test_the_default_role_loads_the_staged_files(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path
) -> None:
    cases.the_default_role_loads_the_staged_files(domain_redshiftserverless, tmp_path)


@redshiftserverless_domain("redshiftserverless")
def test_replace_keeps_the_table(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path
) -> None:
    cases.replace_keeps_the_table(domain_redshiftserverless, tmp_path)


@redshiftserverless_domain("redshiftserverless")
def test_replace_with_no_rows_empties_the_table(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path
) -> None:
    cases.replace_with_no_rows_empties_the_table(domain_redshiftserverless, tmp_path)


@redshiftserverless_domain("redshiftserverless")
def test_strict_refuses_a_new_column(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path
) -> None:
    cases.strict_refuses_a_new_column(domain_redshiftserverless, tmp_path)


@redshiftserverless_domain("redshiftserverless")
def test_update_adds_a_column_and_lengthens_a_varchar(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path
) -> None:
    cases.update_adds_a_column_and_lengthens_a_varchar(
        domain_redshiftserverless, tmp_path
    )


@redshiftserverless_domain("redshiftserverless")
def test_wider_numbers_that_fit_load_into_the_column(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path
) -> None:
    cases.wider_numbers_that_fit_load_into_the_column(
        domain_redshiftserverless, tmp_path
    )


@redshiftserverless_domain("redshiftserverless")
def test_an_existing_table_of_another_layout_is_loaded_by_name(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path
) -> None:
    cases.an_existing_table_of_another_layout_is_loaded_by_name(
        domain_redshiftserverless, tmp_path
    )


@redshiftserverless_domain("redshiftserverless")
def test_types_land_in_their_redshift_types(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path
) -> None:
    cases.types_land_in_their_redshift_types(domain_redshiftserverless, tmp_path)


@redshiftserverless_domain("redshiftserverless")
def test_many_staged_files_load_as_one(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path
) -> None:
    cases.many_staged_files_load_as_one(domain_redshiftserverless, tmp_path)


@redshiftserverless_domain("redshiftserverless")
def test_merge_applies_inserts_updates_and_deletes(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path
) -> None:
    cases.merge_applies_inserts_updates_and_deletes(domain_redshiftserverless, tmp_path)


@pytest.mark.parametrize("mode", ["redshift", "sql"])
@redshiftserverless_domain("redshiftserverless")
def test_merge_mode_decides_a_marker_the_table_contradicts(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path, mode: str
) -> None:
    cases.merge_mode_decides_a_marker_the_table_contradicts(
        domain_redshiftserverless, tmp_path, mode
    )


@redshiftserverless_domain("redshiftserverless")
def test_merge_with_a_reset_replaces_the_rows(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path
) -> None:
    cases.merge_with_a_reset_replaces_the_rows(domain_redshiftserverless, tmp_path)


@redshiftserverless_domain("redshiftserverless")
def test_a_rerun_with_a_watermark_writes_nothing(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path
) -> None:
    cases.a_rerun_with_a_watermark_writes_nothing(domain_redshiftserverless, tmp_path)


@redshiftserverless_domain("redshiftserverless")
def test_a_failed_table_rolls_back_every_table(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path
) -> None:
    cases.a_failed_table_rolls_back_every_table(domain_redshiftserverless, tmp_path)


@redshiftserverless_domain("redshiftserverless")
def test_a_session_that_keeps_case_keeps_quoted_names(
    domain_redshiftserverless: RedshiftServerlessDomain, tmp_path: Path
) -> None:
    cases.a_session_that_keeps_case_keeps_quoted_names(
        domain_redshiftserverless, tmp_path
    )
