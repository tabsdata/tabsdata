#
# Copyright 2026 Tabsdata Inc.
#

from textwrap import dedent

import yaml

from tabsdatax.cmake.kupgrader.common.actions import Action, Form, Plan
from tabsdatax.cmake.kupgrader.common.changes import (
    Change,
    donors_of,
    settle_forms,
    synthesize_resolved,
    synthesize_yaml,
)
from tabsdatax.cmake.kupgrader.common.emission import resolved_of
from tabsdatax.cmake.kupgrader.common.inventory import Bundle, State, Variant
from tabsdatax.cmake.kupgrader.common.operations import (
    Synthesis,
    synthesize,
    user_owned_mappings,
)
from tabsdatax.cmake.kupgrader.common.renames import read_renames

RENAMES = {"system:old_port": "system:new_port"}


def rendered(synthesis):
    return [operation.rendered() for operation in synthesis.operations]


def test_an_appended_ipv6_twin_is_derived_from_its_ipv4_item():
    synthesis = synthesize(
        {"addresses": ["0.0.0.0:${{system:port}}"]},
        {"addresses": ["0.0.0.0:${{system:port}}", "[::]:${{system:port}}"]},
    )
    assert synthesis.expressible
    assert rendered(synthesis) == [
        {
            "op": "derive-item-if-missing",
            "leaf": "addresses",
            "pattern": r"^0\.0\.0\.0:(?<port>.+)$",
            "item": "[::]:${port}",
        }
    ]


def test_an_appended_item_with_another_port_stays_a_gap():
    synthesis = synthesize(
        {"addresses": ["0.0.0.0:2457"]},
        {"addresses": ["0.0.0.0:2457", "[::]:9999"]},
    )
    assert not synthesis.expressible


ENVS_PREVIOUS = yaml.safe_load(
    dedent("""\
        pods:
          global:
            envs:
              UV_INDEX_STRATEGY: unsafe-best-match
    """)
)
ENVS_CURRENT = yaml.safe_load(
    dedent("""\
        pods:
          global:
            envs:
              UV_INDEX_STRATEGY: unsafe-best-match
              UV_HTTP_RETRIES: 16
    """)
)


def test_a_new_key_of_a_user_owned_mapping_is_inserted_whatever_keys_remain():
    owned = user_owned_mappings("configs", "tabsdata.yaml")
    assert rendered(synthesize(ENVS_PREVIOUS, ENVS_CURRENT, owned)) == [
        {
            "op": "insert-child-if-missing",
            "leaf": "pods.global.envs",
            "child": "UV_HTTP_RETRIES",
            "value": 16,
        }
    ]


def test_a_mapping_not_registered_as_user_owned_keeps_its_order():
    owned = user_owned_mappings("configs", "apiserver.service.yaml")
    assert rendered(synthesize(ENVS_PREVIOUS, ENVS_CURRENT, owned)) == [
        {
            "op": "insert-sibling-if-existing",
            "leaf": "pods.global.envs.UV_INDEX_STRATEGY",
            "sibling": "UV_HTTP_RETRIES",
            "placement": "after",
            "value": 16,
        }
    ]


def test_a_removed_key_is_removed():
    synthesis = synthesize({"port": 1, "keep": True}, {"keep": True})
    assert rendered(synthesis) == [{"op": "remove-leaf-if", "leaf": "port"}]


def test_a_moved_value_is_derived_before_its_key_is_removed():
    synthesis = synthesize(
        {"port": "${{system:port}}", "allow_writes": True},
        {
            "internal_addresses": ["0.0.0.0:${{system:port}}"],
            "allow_writes": True,
        },
    )
    assert rendered(synthesis) == [
        {
            "op": "derive-sibling-if-existing",
            "leaf": "port",
            "pattern": "^(?<value>.+)$",
            "sibling": "internal_addresses",
            "placement": "before",
            "value": ["0.0.0.0:${value}"],
        },
        {"op": "remove-leaf-if", "leaf": "port"},
    ]


def test_a_renamed_placeholder_is_rewritten_before_the_derived_changes():
    synthesis = synthesize_yaml(
        dedent("""\
            agent_addresses:
            - host:${{system:old_port}}
        """),
        dedent("""\
            agent_addresses:
            - host:${{system:new_port}}
        """),
        RENAMES,
    )
    assert rendered(synthesis) == [
        {
            "op": "modify-text-if",
            "pattern": r"\$\{\{system:old_port\}\}",
            "replacement": "${{system:new_port}}",
        }
    ]


def test_renames_are_read_for_their_version(tmp_path):
    renames = tmp_path / "renames.yaml"
    renames.write_text(
        dedent("""\
            2.2.0:
              placeholders:
                system:a: system:b
        """)
    )
    assert read_renames(renames, "2.2.0") == {"system:a": "system:b"}
    assert read_renames(renames, "2.1.0") == {}
    assert read_renames(tmp_path / "missing.yaml", "2.2.0") == {}


def variant(folder, name, state, previous_text=None, current_text=None):
    previous = current = None
    if previous_text is not None:
        previous = folder / "previous" / name
        previous.parent.mkdir(parents=True, exist_ok=True)
        previous.write_text(previous_text)
    if current_text is not None:
        current = folder / "current" / name
        current.parent.mkdir(parents=True, exist_ok=True)
        current.write_text(current_text)
    return Variant(
        family="configs",
        bundle="aiagent.yaml",
        name=name,
        state=state,
        parsable=True,
        previous=previous,
        current=current,
    )


def test_a_bundle_whose_winner_moves_edits_the_held_file(tmp_path):
    bundle = Bundle(
        family="configs",
        name="aiagent.yaml",
        variants=[
            variant(
                tmp_path,
                "aiagent.yaml",
                State.DELETED,
                dedent("""\
                    port: 1
                    keys: mine
                """),
            ),
            variant(
                tmp_path,
                "aiagent_eks.yaml",
                State.NEW,
                current_text="keys: mine\n",
            ),
        ],
    )
    changes = synthesize_resolved([bundle], {})
    assert [(change.family, change.name) for change in changes] == [
        ("resolved/configs", "aiagent_eks.yaml")
    ]
    assert rendered(changes[0].synthesis) == [{"op": "remove-leaf-if", "leaf": "port"}]


def test_a_bundle_whose_winner_stays_needs_no_resolved_change(tmp_path):
    bundle = Bundle(
        family="configs",
        name="aiagent.yaml",
        variants=[
            variant(tmp_path, "aiagent_eks.yaml", State.CHANGED, "a: 1\n", "a: 2\n"),
        ],
    )
    assert synthesize_resolved([bundle], {}) == []


def change(name, operations):
    synthesis = Synthesis(operations=operations)
    return Change(
        family="configs", bundle="apiserver.service.yaml", name=name, synthesis=synthesis
    )


def test_variants_needing_different_changes_are_emitted_one_by_one():
    plan = Plan(bundle=Bundle("configs", "apiserver.service.yaml", []), form=Form.GENERIC, reason="")
    eks = synthesize({"a": ["0.0.0.0:1"]}, {"a": ["0.0.0.0:1", "[::]:1"]})
    kminus = synthesize({"a": ["127.0.0.1:1"]}, {"a": ["127.0.0.1:1", "[::1]:1"]})
    settle_forms(
        [plan],
        [
            change("apiserver.service_eks.yaml", eks.operations),
            change("apiserver.service_kminus.yaml", kminus.operations),
        ],
    )
    assert plan.form is Form.VERBOSE


def test_variants_needing_the_same_changes_stay_generic():
    plan = Plan(bundle=Bundle("configs", "apiserver.service.yaml", []), form=Form.GENERIC, reason="")
    same = synthesize({"a": ["0.0.0.0:1"]}, {"a": ["0.0.0.0:1", "[::]:1"]}).operations
    settle_forms(
        [plan],
        [change("apiserver.service_eks.yaml", same), change("apiserver.service_aks.yaml", same)],
    )
    assert plan.form is Form.GENERIC


def test_resolved_changes_are_emitted_under_their_bundle():
    removal = synthesize({"port": 1}, {}).operations
    section = resolved_of(
        [
            Change("resolved/configs", "aiagent.yaml", "aiagent_eks.yaml", Synthesis(removal)),
            Change("resolved/configs", "aiagent.yaml", "aiagent_aks.yaml", Synthesis()),
        ]
    )
    assert section == {
        "configs": {
            "aiagent.yaml": {
                "aiagent_aks.yaml": {"action": Action.RETAIN.value},
                "aiagent_eks.yaml": {
                    "action": Action.MODIFY.value,
                    "changes": [{"op": "remove-leaf-if", "leaf": "port"}],
                },
            }
        }
    }


def test_a_child_every_item_gained_is_inserted_into_every_item():
    previous = {"mounts": [{"id": "ROOT", "uri": "a"}, {"id": "BUNDLES", "uri": "b"}]}
    current = {
        "mounts": [
            {"id": "ROOT", "uri": "a", "options": {}},
            {"id": "BUNDLES", "uri": "b", "options": {}},
        ]
    }
    synthesis = synthesize(previous, current)
    assert synthesis.expressible
    assert rendered(synthesis) == [
        {
            "op": "insert-child-if-missing",
            "leaf": "mounts[*]",
            "child": "options",
            "value": {},
        }
    ]


def test_a_child_only_some_items_gained_is_still_a_gap():
    previous = {"mounts": [{"id": "ROOT"}, {"id": "BUNDLES"}]}
    current = {"mounts": [{"id": "ROOT", "options": {}}, {"id": "BUNDLES"}]}
    synthesis = synthesize(previous, current)
    assert not synthesis.expressible
    assert synthesis.gaps[0].shape == "Sequence items changed"


def test_items_that_also_changed_a_value_are_still_a_gap():
    previous = {"mounts": [{"id": "ROOT", "uri": "a"}]}
    current = {"mounts": [{"id": "ROOT", "uri": "z", "options": {}}]}
    assert not synthesize(previous, current).expressible


def test_a_schema_whose_winner_moves_needs_no_resolved_change(tmp_path):
    bundle = Bundle(
        family="configs",
        name="apiserver.storage.schema.yaml",
        variants=[
            variant(
                tmp_path,
                "apiserver.storage.schema.yaml",
                State.UNCHANGED,
                "directives: []\n",
                "directives: []\n",
            ),
            variant(
                tmp_path,
                "apiserver.storage.schema_kminus.yaml",
                State.NEW,
                current_text="directives:\n  - at: a\n    treat: open\n",
            ),
        ],
    )
    assert synthesize_resolved([bundle], {}) == []


SERVER = dedent("""\
    database_server:
      postgres:
        host: ${{literal:tdk_database_host}}
        port: ${{system:tdk_database_port}}
        username: ${{secret:postgres_system_user}}
        ssl_mode: prefer
    """)


def donor_bundles(tmp_path, servers):
    variants = []
    for name, content in servers.items():
        file = tmp_path / name
        file.write_text(content, encoding="utf-8")
        variants.append(
            Variant(
                family="configs",
                bundle="dbmanager.database.yaml",
                name=name,
                state=State.UNCHANGED,
                parsable=True,
                previous=file,
                current=file,
            )
        )
    return [Bundle(family="configs", name="dbmanager.database.yaml", variants=variants)]


def test_only_the_values_an_instance_settled_have_a_donor(tmp_path):
    bundles = donor_bundles(tmp_path, {"dbmanager.database_eks.yaml": SERVER})
    donors = donors_of(
        bundles, "configs", "apiserver.database.yaml", "apiserver.database_eks.yaml"
    )
    file = "dbmanager.database.yaml"
    assert donors == {
        "${{literal:tdk_database_host}}": (file, ("database_server", "postgres", "host")),
        "${{system:tdk_database_port}}": (file, ("database_server", "postgres", "port")),
    }


def test_a_donor_is_the_variant_of_the_same_provider(tmp_path):
    bundles = donor_bundles(
        tmp_path,
        {
            "dbmanager.database_eks.yaml": SERVER,
            "dbmanager.database_kminus.yaml": "database_server: {}\n",
        },
    )
    name = "apiserver.database_kminus.yaml"
    assert donors_of(bundles, "configs", "apiserver.database.yaml", name) == {}
    assert donors_of(bundles, "pods", "apiserver.yaml", "apiserver_eks.yaml") == {}
    own = "dbmanager.database_eks.yaml"
    assert donors_of(bundles, "configs", "dbmanager.database.yaml", own) == {}


def test_a_settled_value_a_file_gains_is_copied_from_its_donor():
    donors = {
        "${{literal:tdk_database_host}}": (
            "dbmanager.database.yaml",
            ("database_server", "postgres", "host"),
        )
    }
    previous = {"database": {"apiserver": {"postgres": {"password": "p"}}}}
    current = {
        "database": {
            "apiserver": {
                "postgres": {
                    "host": "${{literal:tdk_database_host}}",
                    "application_name": "${{literal:tdk_application}}",
                    "password": "p",
                }
            }
        }
    }
    synthesis = synthesize(previous, current, donors=donors)
    assert synthesis.expressible
    assert rendered(synthesis) == [
        {
            "op": "copy-child-if-missing",
            "leaf": "database.apiserver.postgres",
            "child": "host",
            "from": {
                "file": "dbmanager.database.yaml",
                "leaf": "database_server.postgres.host",
            },
        },
        {
            "op": "insert-sibling-if-existing",
            "leaf": "database.apiserver.postgres.password",
            "sibling": "application_name",
            "placement": "before",
            "value": "${{literal:tdk_application}}",
        },
    ]
