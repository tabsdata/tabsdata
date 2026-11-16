//
// Copyright 2026 Tabsdata Inc.
//

use std::path::PathBuf;

use indoc::indoc;
use tm_workspace::workspace_root;

use super::*;
use crate::base::constants::{
    KPROFILE_CONFIGS_FAMILY, KPROFILE_PODS_FAMILY, TABSDATA_REQUIREMENTS_LOCK_ASSET,
};
use crate::runtime::instance::upgrade::spec::{
    CopyChildIfMissing, DeriveItemIfMissing, DeriveSiblingIfExisting, InsertChildIfMissing,
    LeafSource, NestChildrenIfFlat, RemoveLeafIf,
};
use crate::runtime::instance::upgrade::store::FolderStore;
use crate::runtime::instance::upgrade::store::family_of;

fn operation(leaf: &str, from: serde_yaml::Value, to: serde_yaml::Value) -> Operation {
    Operation::ModifyLeafValueIf(ModifyLeafValueIf {
        leaf: leaf.to_owned(),
        from,
        to,
    })
}

fn applied(current: &str, changes: &[Operation]) -> (String, bool) {
    modify("2.0.1", "configs/a.yaml", current, changes, &Sources::new()).expect("modifies")
}

#[test]
fn a_matching_leaf_is_replaced() {
    let (rendered, touched) = applied(
        indoc! {"
            pods:
              global:
                envs:
                  UV_INDEX: ''
        "},
        &[operation(
            "pods.global.envs.UV_INDEX",
            serde_yaml::Value::from(""),
            serde_yaml::Value::from("https://pypi.org/simple/"),
        )],
    );
    assert!(touched);
    assert!(rendered.contains("https://pypi.org/simple/"));
}

#[test]
fn a_leaf_holding_another_value_is_left_alone() {
    let (rendered, touched) = applied(
        indoc! {"
            pods:
              global:
                envs:
                  UV_INDEX: mine
        "},
        &[operation(
            "pods.global.envs.UV_INDEX",
            serde_yaml::Value::from(""),
            serde_yaml::Value::from("https://pypi.org/simple/"),
        )],
    );
    assert!(!touched);
    assert!(rendered.contains("mine"));
}

#[test]
fn a_missing_leaf_is_left_alone() {
    let (_, touched) = applied(
        indoc! {"
            pods:
              global:
                envs: {}
        "},
        &[operation(
            "pods.global.envs.UV_INDEX",
            serde_yaml::Value::from(""),
            serde_yaml::Value::from("x"),
        )],
    );
    assert!(!touched);
}

#[test]
fn a_missing_branch_is_left_alone() {
    let (_, touched) = applied(
        "other: 1\n",
        &[operation(
            "pods.global.envs.UV_INDEX",
            serde_yaml::Value::from(""),
            serde_yaml::Value::from("x"),
        )],
    );
    assert!(!touched);
}

#[test]
fn a_null_leaf_is_matched_and_replaced() {
    let (rendered, touched) = applied(
        indoc! {"
            pods:
              global:
                envs:
                  UV_INDEX:
        "},
        &[operation(
            "pods.global.envs.UV_INDEX",
            serde_yaml::Value::Null,
            serde_yaml::Value::from("set"),
        )],
    );
    assert!(touched);
    assert!(rendered.contains("set"));
}

#[test]
fn a_leaf_can_be_set_to_null() {
    let (rendered, touched) = applied(
        indoc! {"
            pods:
              global:
                envs:
                  UV_INDEX: keep
        "},
        &[operation(
            "pods.global.envs.UV_INDEX",
            serde_yaml::Value::from("keep"),
            serde_yaml::Value::Null,
        )],
    );
    assert!(touched);
    assert!(!rendered.contains("keep"));
}

#[test]
fn numbers_and_booleans_are_matched_by_type() {
    let (rendered, touched) = applied(
        indoc! {"
            pool:
              max_connections: 50
              test_before_acquire: true
        "},
        &[
            operation(
                "pool.max_connections",
                serde_yaml::Value::from(50),
                serde_yaml::Value::from(100),
            ),
            operation(
                "pool.test_before_acquire",
                serde_yaml::Value::from(true),
                serde_yaml::Value::from(false),
            ),
        ],
    );
    assert!(touched);
    assert!(rendered.contains("100"));
    assert!(rendered.contains("false"));
}

#[test]
fn every_change_is_attempted_even_when_one_does_not_match() {
    let (rendered, touched) = applied(
        indoc! {"
            a: 1
            b: 2
        "},
        &[
            operation("a", serde_yaml::Value::from(9), serde_yaml::Value::from(8)),
            operation("b", serde_yaml::Value::from(2), serde_yaml::Value::from(3)),
        ],
    );
    assert!(touched);
    assert!(rendered.contains("a: 1"));
    assert!(rendered.contains("b: 3"));
}

#[test]
fn an_unparseable_document_is_an_error() {
    let outcome = modify(
        "2.0.1",
        "configs/a.yaml",
        "a: [unclosed",
        &[Operation::ModifyLeafValueIf(ModifyLeafValueIf {
            leaf: "a".to_owned(),
            from: serde_yaml::Value::from("before"),
            to: serde_yaml::Value::from("after"),
        })],
        &Sources::new(),
    );
    assert!(outcome.is_err());
}

#[test]
fn a_document_with_no_changes_is_left_untouched() {
    let (rendered, touched) = modify(
        "2.0.1",
        "configs/a.yaml",
        "a: [unclosed",
        &[],
        &Sources::new(),
    )
    .expect("noop");
    assert_eq!(rendered, "a: [unclosed");
    assert!(!touched);
}

#[test]
fn every_family_folder_resolves() {
    for family in [
        &KPROFILE_ASSETS_FAMILY,
        &KPROFILE_CONFIGS_FAMILY,
        &KPROFILE_PODS_FAMILY,
    ] {
        assert_eq!(
            family_of(family.folder).expect("known").folder,
            family.folder
        );
    }
}

#[test]
fn an_unknown_family_folder_is_an_error() {
    assert!(family_of("secrets").is_err());
}

#[test]
fn a_quoted_segment_addresses_a_dotted_key() {
    let (rendered, touched) = applied(
        indoc! {r#"
            metadata:
              labels:
                app.kubernetes.io/version: "2.0.0"
        "#},
        &[operation(
            "metadata.labels.\"app.kubernetes.io/version\"",
            serde_yaml::Value::from("2.0.0"),
            serde_yaml::Value::from("2.0.1"),
        )],
    );
    assert!(touched);
    assert!(rendered.contains("2.0.1"));
}

#[test]
fn an_unquoted_dotted_key_is_not_reached() {
    let (_, touched) = applied(
        indoc! {r#"
            metadata:
              labels:
                app.kubernetes.io/version: "2.0.0"
        "#},
        &[operation(
            "metadata.labels.app.kubernetes.io/version",
            serde_yaml::Value::from("2.0.0"),
            serde_yaml::Value::from("x"),
        )],
    );
    assert!(!touched);
}

#[test]
fn quoting_is_optional_for_plain_segments() {
    assert_eq!(split_leaf("a.b.c"), vec!["a", "b", "c"]);
    assert_eq!(split_leaf("a.\"b.c\".d"), vec!["a", "b.c", "d"]);
    assert_eq!(split_leaf("\"only.one\""), vec!["only.one"]);
}

#[test]
fn discarding_absent_editable_folders_is_a_no_op() {
    let discarded = crate::runtime::instance::upgrade::hop::discard_editable_folders(
        "an-instance-that-does-not-exist",
    )
    .expect("no folders to discard");
    assert!(discarded.is_empty());
}

fn text(pattern: &str, replacement: &str, before: Option<&str>, after: Option<&str>) -> Operation {
    Operation::ModifyTextIf(ModifyTextIf {
        pattern: pattern.to_owned(),
        replacement: replacement.to_owned(),
        before: before.map(str::to_owned),
        after: after.map(str::to_owned),
    })
}

#[test]
fn a_text_change_rewrites_a_container_name() {
    let (rendered, touched) = applied(
        indoc! {"
            spec:
              containers:
              - name: 1000-dbcreate
                image: /dev/null
        "},
        &[text(
            "1000-dbcreate",
            "1000-db${{system:tdk_dbmanager_mode}}",
            None,
            None,
        )],
    );
    assert!(touched);
    assert!(rendered.contains("1000-db${{system:tdk_dbmanager_mode}}"));
}

#[test]
fn boundaries_anchor_a_pattern_without_consuming_it() {
    let document = indoc! {"
        args:
            - db
            - create
        other:
            - create
    "};
    let (rendered, touched) = applied(
        document,
        &[text(
            "- create",
            "- ${{system:tdk_dbmanager_mode}}",
            Some("- db\n    "),
            None,
        )],
    );
    assert!(touched);
    assert!(
        rendered.contains("- db"),
        "the boundary must survive the rewrite: {rendered}"
    );
    assert!(
        rendered.contains("${{system:tdk_dbmanager_mode}}"),
        "the anchored occurrence must be rewritten: {rendered}"
    );
    assert!(
        rendered.contains("other:\n    - create"),
        "the unanchored occurrence must survive: {rendered}"
    );
}

#[test]
fn a_pattern_matching_nothing_leaves_the_text_alone() {
    let (rendered, touched) = applied("a: 1\n", &[text("absent", "present", None, None)]);
    assert!(!touched);
    assert_eq!(rendered, "a: 1\n");
}

#[test]
fn text_and_structural_changes_compose() {
    let (rendered, touched) = applied(
        indoc! {r#"
            metadata:
              labels:
                app.kubernetes.io/version: "2.0.0"
            spec:
              containers:
              - name: 1000-dbcreate
        "#},
        &[
            text("1000-dbcreate", "1000-dbupgrade", None, None),
            operation(
                "metadata.labels.\"app.kubernetes.io/version\"",
                serde_yaml::Value::from("2.0.0"),
                serde_yaml::Value::from("2.0.1"),
            ),
        ],
    );
    assert!(touched);
    assert!(rendered.contains("1000-dbupgrade"));
    assert!(rendered.contains("2.0.1"));
}

#[test]
fn an_invalid_pattern_is_an_error() {
    let outcome = modify(
        "2.0.1",
        "pods/a.yaml",
        "a: 1\n",
        &[text("[unclosed", "x", None, None)],
        &Sources::new(),
    );
    assert!(outcome.is_err());
}

#[test]
fn operations_apply_in_the_declared_order_across_types() {
    let document = indoc! {r#"
        metadata:
          labels:
            version: "2.0.0"
    "#};
    let changes = [
        Operation::ModifyLeafValueIf(ModifyLeafValueIf {
            leaf: "metadata.labels.version".to_owned(),
            from: serde_yaml::Value::from("2.0.0"),
            to: serde_yaml::Value::from("staged"),
        }),
        Operation::ModifyTextIf(ModifyTextIf {
            pattern: "staged".to_owned(),
            replacement: "settled".to_owned(),
            before: None,
            after: None,
        }),
    ];
    let (rendered, touched) =
        modify("2.0.1", "pods/a.yaml", document, &changes, &Sources::new()).expect("modified");
    assert!(touched);
    assert!(
        rendered.contains("settled"),
        "the text change must see the leaf change: {rendered}"
    );

    let reversed = [changes[1].clone(), changes[0].clone()];
    let (rendered, _) =
        modify("2.0.1", "pods/a.yaml", document, &reversed, &Sources::new()).expect("modified");
    assert!(
        rendered.contains("staged") && !rendered.contains("settled"),
        "reversing the order must change the outcome: {rendered}"
    );
}

#[test]
fn the_shipped_agent_pin_bump_rewrites_the_previous_requirement() {
    let root = std::path::PathBuf::from(format!(
        "{}/../../../../tabsdata-ee/variant/resources/kupgrade",
        env!("CARGO_MANIFEST_DIR")
    ));
    if !root.is_dir() {
        return;
    }
    let entry = "aiagent.req.txt";
    let spec = crate::runtime::instance::upgrade::catalog::load_spec(&root, "2.0.2")
        .expect("the ee 2.0.2 spec must load");
    let action = spec
        .configs
        .get(entry)
        .and_then(|group| group.get(entry))
        .unwrap_or_else(|| panic!("2.0.2 must carry a '{entry}' entry"));

    let previous = std::fs::read_to_string(
        root.join(crate::runtime::instance::upgrade::inventory::UPGRADES_FOLDER)
            .join("2.0.1")
            .join("configs")
            .join(entry),
    )
    .expect("the 2.0.1 requirement must be readable");

    let (rendered, touched) =
        modify("2.0.2", entry, &previous, action.changes(), &Sources::new()).expect("modifies");
    assert!(touched, "the shipped pattern must match 2.0.1: {previous}");
    assert!(
        rendered.contains("tabsdata-agent==2.0.2"),
        "the pin must be bumped: {rendered}"
    );
    assert!(
        !rendered.contains("tabsdata-agent==2.0.1"),
        "no stale pin may survive: {rendered}"
    );

    let (again, retouched) =
        modify("2.0.2", entry, &rendered, action.changes(), &Sources::new()).expect("modifies");
    assert!(!retouched, "re-running the hop must be a no-op: {again}");

    let (untouched, matched) = modify(
        "2.0.2",
        entry,
        "tabsdata-agent==2X0X1\n",
        action.changes(),
        &Sources::new(),
    )
    .expect("modifies");
    assert!(
        !matched,
        "the dots must be escaped, not wildcards: {untouched}"
    );
}

fn sibling(leaf: &str, sibling: &str, value: serde_yaml::Value, placement: Placement) -> Operation {
    scoped(leaf, sibling, value, placement, Scope::Addressed)
}

fn scoped(
    leaf: &str,
    sibling: &str,
    value: serde_yaml::Value,
    placement: Placement,
    scope: Scope,
) -> Operation {
    Operation::InsertSiblingIfExisting(InsertSiblingIfExisting {
        leaf: leaf.to_owned(),
        sibling: sibling.to_owned(),
        value,
        placement,
        scope,
    })
}

const LABELLED: &str = indoc! {"
    metadata:
      labels:
        tabsdata.com/tier: regular
"};

#[test]
fn a_sibling_lands_after_an_existing_leaf() {
    let (rendered, touched) = applied(
        LABELLED,
        &[sibling(
            "metadata.labels.\"tabsdata.com/tier\"",
            "tabsdata.com/aiagent",
            serde_yaml::Value::Bool(true),
            Placement::After,
        )],
    );
    assert!(touched);
    let tier = rendered.find("tabsdata.com/tier").expect("the anchor");
    let added = rendered.find("tabsdata.com/aiagent").expect("the sibling");
    assert!(
        tier < added,
        "the sibling must follow the anchor: {rendered}"
    );
}

#[test]
fn a_sibling_lands_before_an_existing_leaf() {
    let (rendered, touched) = applied(
        LABELLED,
        &[sibling(
            "metadata.labels.\"tabsdata.com/tier\"",
            "tabsdata.com/aiagent",
            serde_yaml::Value::Bool(true),
            Placement::Before,
        )],
    );
    assert!(touched);
    let tier = rendered.find("tabsdata.com/tier").expect("the anchor");
    let added = rendered.find("tabsdata.com/aiagent").expect("the sibling");
    assert!(
        added < tier,
        "the sibling must precede the anchor: {rendered}"
    );
}

#[test]
fn an_absent_anchor_inserts_nothing() {
    let (rendered, touched) = applied(
        indoc! {"
            metadata:
              labels:
                app: tabsdata
        "},
        &[sibling(
            "metadata.labels.\"tabsdata.com/tier\"",
            "tabsdata.com/aiagent",
            serde_yaml::Value::Bool(true),
            Placement::After,
        )],
    );
    assert!(!touched);
    assert!(!rendered.contains("aiagent"));
}

#[test]
fn an_existing_sibling_is_left_alone() {
    let held = indoc! {"
            metadata:
              labels:
                tabsdata.com/tier: regular
                tabsdata.com/aiagent: false
        "};
    let (rendered, touched) = applied(
        held,
        &[sibling(
            "metadata.labels.\"tabsdata.com/tier\"",
            "tabsdata.com/aiagent",
            serde_yaml::Value::Bool(true),
            Placement::After,
        )],
    );
    assert!(!touched);
    assert_eq!(rendered, held);
}

#[test]
fn inserting_a_sibling_twice_is_a_no_op() {
    let change = [sibling(
        "metadata.labels.\"tabsdata.com/tier\"",
        "tabsdata.com/aiagent",
        serde_yaml::Value::Bool(true),
        Placement::After,
    )];
    let (once, touched) = applied(LABELLED, &change);
    assert!(touched);
    let (twice, retouched) = applied(&once, &change);
    assert!(!retouched, "re-running must not double-insert: {twice}");
}

#[test]
fn a_missing_parent_inserts_nothing() {
    let (_, touched) = applied(
        indoc! {"
            metadata:
              name: srv-aiagent
        "},
        &[sibling(
            "metadata.labels.\"tabsdata.com/tier\"",
            "tabsdata.com/aiagent",
            serde_yaml::Value::Bool(true),
            Placement::After,
        )],
    );
    assert!(!touched);
}

#[test]
fn a_repeated_anchor_elsewhere_is_not_a_second_insertion_point() {
    let held = "\
metadata:
  labels:
    tabsdata.com/tier: regular
spec:
  jobTemplate:
    metadata:
      labels:
        tabsdata.com/tier: ephemeral
    spec:
      template:
        metadata:
          labels:
            tabsdata.com/tier: ephemeral
";
    let (rendered, touched) = applied(
        held,
        &[sibling(
            "metadata.labels.\"tabsdata.com/tier\"",
            "tabsdata.com/aiagent",
            serde_yaml::Value::Bool(true),
            Placement::After,
        )],
    );
    assert!(touched);
    assert_eq!(
        rendered.matches("tabsdata.com/aiagent").count(),
        1,
        "only the addressed mapping may gain the sibling: {rendered}"
    );
    let doc: serde_yaml::Value = serde_yaml::from_str(&rendered).expect("valid yaml");
    assert_eq!(
        doc.get("metadata")
            .and_then(|node| node.get("labels"))
            .and_then(|node| node.get("tabsdata.com/aiagent")),
        Some(&serde_yaml::Value::Bool(true))
    );
}

const NESTED: &str = "\
metadata:
  labels:
    tabsdata.com/tier: regular
spec:
  jobTemplate:
    metadata:
      labels:
        tabsdata.com/tier: ephemeral
    spec:
      template:
        metadata:
          labels:
            tabsdata.com/tier: ephemeral
";

#[test]
fn an_everywhere_scope_reaches_every_repeated_anchor() {
    let (rendered, touched) = applied(
        NESTED,
        &[scoped(
            "\"tabsdata.com/tier\"",
            "tabsdata.com/aiagent",
            serde_yaml::Value::Bool(true),
            Placement::After,
            Scope::Everywhere,
        )],
    );
    assert!(touched);
    assert_eq!(
        rendered.matches("tabsdata.com/aiagent").count(),
        3,
        "every holder of the anchor must gain the sibling: {rendered}"
    );
}

#[test]
fn an_everywhere_scope_is_idempotent() {
    let change = [scoped(
        "\"tabsdata.com/tier\"",
        "tabsdata.com/aiagent",
        serde_yaml::Value::Bool(true),
        Placement::After,
        Scope::Everywhere,
    )];
    let (once, touched) = applied(NESTED, &change);
    assert!(touched);
    let (twice, retouched) = applied(&once, &change);
    assert!(!retouched, "re-running must not double-insert: {twice}");
    assert_eq!(twice.matches("tabsdata.com/aiagent").count(), 3);
}

#[test]
fn an_everywhere_scope_adds_the_sibling_only_where_the_anchor_sits() {
    let (rendered, touched) = applied(
        NESTED,
        &[scoped(
            "tabsdata.com/absent",
            "tabsdata.com/aiagent",
            serde_yaml::Value::Bool(true),
            Placement::After,
            Scope::Everywhere,
        )],
    );
    assert!(!touched);
    assert!(!rendered.contains("aiagent"));
}

#[test]
fn a_partially_labelled_document_gains_only_the_missing_siblings() {
    let held = "\
metadata:
  labels:
    tabsdata.com/tier: regular
    tabsdata.com/aiagent: true
spec:
  jobTemplate:
    metadata:
      labels:
        tabsdata.com/tier: ephemeral
";
    let (rendered, touched) = applied(
        held,
        &[scoped(
            "\"tabsdata.com/tier\"",
            "tabsdata.com/aiagent",
            serde_yaml::Value::Bool(true),
            Placement::After,
            Scope::Everywhere,
        )],
    );
    assert!(touched);
    assert_eq!(rendered.matches("tabsdata.com/aiagent").count(), 2);
}

#[test]
fn an_addressed_scope_can_target_a_nested_anchor_over_the_first_one() {
    let (rendered, touched) = applied(
        NESTED,
        &[sibling(
            "spec.jobTemplate.metadata.labels.\"tabsdata.com/tier\"",
            "tabsdata.com/aiagent",
            serde_yaml::Value::Bool(true),
            Placement::After,
        )],
    );
    assert!(touched);
    assert_eq!(rendered.matches("tabsdata.com/aiagent").count(), 1);
    let doc: serde_yaml::Value = serde_yaml::from_str(&rendered).expect("valid yaml");
    assert!(
        doc.get("metadata")
            .and_then(|node| node.get("labels"))
            .and_then(|node| node.get("tabsdata.com/aiagent"))
            .is_none(),
        "the top-level anchor must be left alone: {rendered}"
    );
    assert_eq!(
        doc.get("spec")
            .and_then(|node| node.get("jobTemplate"))
            .and_then(|node| node.get("metadata"))
            .and_then(|node| node.get("labels"))
            .and_then(|node| node.get("tabsdata.com/aiagent")),
        Some(&serde_yaml::Value::Bool(true)),
        "the addressed nested anchor must gain the sibling: {rendered}"
    );
}

#[test]
fn the_shipped_ttl_bump_rewrites_the_previous_retention() {
    let spec = crate::runtime::instance::upgrade::spec::deserialize_spec(
        "2.0.2",
        include_str!(concat!(
            workspace_root!(),
            "/variant/resources/kupgrade/upgrades/2.0.2.yaml"
        )),
    )
    .expect("the shipped 2.0.2 spec parses");
    let group = spec
        .pods
        .get("pymanager.yaml")
        .expect("pymanager is covered by the ttl bump");
    let action = group
        .get("pymanager_kminus.yaml")
        .expect("its kminus variant is covered");

    let before = indoc! {"
        apiVersion: batch/v1
        kind: Job
        spec:
          backoffLimit: 0
          ttlSecondsAfterFinished: 1800
    "};
    let (after, touched) = modify(
        "2.0.2",
        "pods/pymanager.yaml",
        before,
        action.changes(),
        &Sources::new(),
    )
    .expect("modifies");
    assert!(touched, "a 1800 retention must be rewritten");
    assert!(
        after.contains("ttlSecondsAfterFinished: 3600"),
        "the retention must land on an hour: {after}"
    );

    let (again, retouched) = modify(
        "2.0.2",
        "pods/pymanager.yaml",
        &after,
        action.changes(),
        &Sources::new(),
    )
    .expect("modifies");
    assert!(!retouched, "re-running the hop must be a no-op: {again}");
}

#[test]
fn the_requirements_lock_is_a_foreign_asset_taken_from_the_installed_package() {
    let foreign = FOREIGN_ASSETS
        .iter()
        .find(|foreign| foreign.asset() == TABSDATA_REQUIREMENTS_LOCK_ASSET)
        .expect("the requirements lock travels with the installed package, not the upgrade");
    assert!(matches!(
        foreign.origin(),
        crate::base::constants::ForeignAssetOrigin::TabsdataResource(_)
    ));
}

#[test]
fn a_foreign_asset_targets_the_configmap_the_pods_mount() {
    let family = &KPROFILE_ASSETS_FAMILY;
    let file = TABSDATA_REQUIREMENTS_LOCK_ASSET;
    let name = to_kube_resource_name(family.scope, id_from_file(file), family.kind, file)
        .expect("names the configmap");
    assert_eq!(
        name,
        "td-app-tabsdata-requirements-asset-tabsdata-requirements.txt"
    );
}

#[test]
fn a_foreign_asset_is_stamped_under_the_assets_family() {
    let entry = format!(
        "{}/{}",
        KPROFILE_ASSETS_FAMILY.folder, TABSDATA_REQUIREMENTS_LOCK_ASSET
    );
    let mut manifest = Manifest::initial_install(
        "2.0.0",
        Utc::now(),
        [(entry.clone(), "kprofile".to_owned())],
    );
    manifest.stamp_entry(&entry, "2.0.1", Utc::now(), true);
    assert_eq!(
        manifest
            .entries
            .get(&entry)
            .expect("the asset is tracked")
            .version,
        "2.0.1"
    );
}

fn nest(leaf: &str, under: &str) -> Operation {
    Operation::NestChildrenIfFlat(NestChildrenIfFlat {
        leaf: leaf.to_owned(),
        under: under.to_owned(),
    })
}

const FLAT_POOL: &str = indoc! {"
    database_server:
      pool:
        min_connections: 1
        max_connections: 2
        test_before_acquire: true
"};

#[test]
fn a_flat_block_nests_under_the_new_key() {
    let (rendered, touched) = applied(FLAT_POOL, &[nest("database_server.pool", "admin")]);
    assert!(touched);
    let document: serde_yaml::Value = serde_yaml::from_str(&rendered).expect("parses");
    let admin = document["database_server"]["pool"]["admin"].clone();
    assert_eq!(admin["min_connections"], serde_yaml::Value::from(1));
    assert_eq!(admin["max_connections"], serde_yaml::Value::from(2));
    assert_eq!(admin["test_before_acquire"], serde_yaml::Value::from(true));
    assert_eq!(
        document["database_server"]["pool"]
            .as_mapping()
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn an_already_nested_block_is_left_alone() {
    let nested = indoc! {"
        database_server:
          pool:
            admin:
              min_connections: 1
    "};
    let (rendered, touched) = applied(nested, &[nest("database_server.pool", "admin")]);
    assert!(!touched);
    assert_eq!(rendered, nested);
}

#[test]
fn a_missing_block_nests_nothing() {
    let (_, touched) = applied(FLAT_POOL, &[nest("database_server.absent", "admin")]);
    assert!(!touched);
}

#[test]
fn an_empty_block_nests_nothing() {
    let (_, touched) = applied(
        indoc! {"
            database_server:
              pool: {}
        "},
        &[nest("database_server.pool", "admin")],
    );
    assert!(!touched);
}

fn shipped(relative: &str) -> String {
    let path = PathBuf::from(workspace_root!()).join(relative);
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn shipped_changes(version: &str, group: &str, variant: &str) -> Vec<Operation> {
    let yaml = shipped(&format!(
        "variant/resources/kupgrade/upgrades/{version}.yaml"
    ));
    let spec = crate::runtime::instance::upgrade::spec::deserialize_spec(version, &yaml)
        .expect("the shipped spec parses");
    spec.configs[group][variant].changes().to_vec()
}

const SHIPPED_APISERVER_DATABASE_HOPS: [(&str, &str); 3] = [
    ("2.1.0", "apiserver.database_docker.yaml"),
    ("2.3.0", "apiserver.database.yaml"),
    ("2.5.0", "apiserver.database_docker.yaml"),
];

fn shipped_apiserver_database_hops() -> Vec<Operation> {
    SHIPPED_APISERVER_DATABASE_HOPS
        .iter()
        .flat_map(|(version, variant)| shipped_changes(version, "apiserver.database.yaml", variant))
        .collect()
}

const SHIPPED_DBMANAGER_DATABASE: &str =
    "variant/resources/kprofile/configs/dbmanager.database_docker.yaml";

fn applied_beside_the_server(current: &str, changes: &[Operation]) -> (String, bool) {
    let sources = Sources::from([(
        "dbmanager.database.yaml".to_owned(),
        shipped(SHIPPED_DBMANAGER_DATABASE),
    )]);
    modify("2.3.0", "configs/a.yaml", current, changes, &sources).expect("modifies")
}

fn parsed(yaml: &str) -> serde_yaml::Value {
    serde_yaml::from_str(yaml).expect("parses")
}

#[cfg(not(feature = "enterprise"))]
const APISERVER_DATABASE_2_0_2: &str = indoc! {"
    database:
      apiserver:
        postgres:
          password: ${{secretAuto:postgres_apiserver_password}}
        pool:
          min_connections: 5
          max_connections: 50
          acquire_timeout: 30
          max_lifetime: 3600
          idle_timeout: 60
          test_before_acquire: true
"};

#[cfg(feature = "enterprise")]
const APISERVER_DATABASE_2_0_2: &str = indoc! {"
    database:
      apiserver:
        postgres:
          password: ${{secretAuto:postgres_apiserver_password}}
        pool:
          min_connections: 5
          max_connections: 50
          acquire_timeout: 30
          max_lifetime: 3600
          idle_timeout: 60
          test_before_acquire: true
      aiagent:
        postgres:
          password: ${{secretAuto:postgres_aiagent_password}}
        pool:
          min_connections: 1
          max_connections: 10
          acquire_timeout: 30
          max_lifetime: 3600
          idle_timeout: 60
          test_before_acquire: true
"};

const DBMANAGER_DATABASE_2_0_2: &str = "\
database_server:
  postgres:
    host: 127.0.0.1
    port: 2460
    database: postgres
    username: ${{secretAuto:postgres_system_user}}
    password: ${{secretAuto:postgres_system_password}}
    ssl_mode: prefer
    ssl_root_cert: null
  pool:
    min_connections: 1
    max_connections: 2
    acquire_timeout: 30
    max_lifetime: 1800
    idle_timeout: 30
    test_before_acquire: true
";

#[test]
fn the_shipped_specs_carry_a_2_0_2_apiserver_config_to_the_shipped_shape() {
    let changes = shipped_apiserver_database_hops();
    let (rendered, touched) = applied_beside_the_server(APISERVER_DATABASE_2_0_2, &changes);
    assert!(touched);
    assert_eq!(
        parsed(&rendered),
        parsed(&shipped(
            "variant/resources/kprofile/configs/apiserver.database_docker.yaml"
        ))
    );
}

#[test]
fn the_shipped_spec_carries_a_2_0_2_dbmanager_config_to_the_2_1_0_shape() {
    let changes = shipped_changes(
        "2.1.0",
        "dbmanager.database.yaml",
        "dbmanager.database_docker.yaml",
    );
    let (rendered, touched) = applied(DBMANAGER_DATABASE_2_0_2, &changes);
    assert!(touched);
    let document = parsed(&rendered);
    let admin = document["database_server"]["pool"]["admin"].clone();
    assert_eq!(admin["min_connections"], serde_yaml::Value::from(1));
    assert_eq!(admin["max_connections"], serde_yaml::Value::from(1));
    assert_eq!(admin["max_lifetime"], serde_yaml::Value::from(1800));
    assert_eq!(
        document["database_server"]["postgres"]["host"],
        serde_yaml::Value::from("127.0.0.1"),
        "the staged values must survive the upgrade: {rendered}"
    );
    assert_eq!(
        document["database_server"]["postgres"]["port"],
        serde_yaml::Value::from(2460)
    );
}

#[test]
fn each_shipped_hop_is_idempotent_over_the_config_it_upgraded() {
    let mut config = APISERVER_DATABASE_2_0_2.to_owned();
    for (version, variant) in SHIPPED_APISERVER_DATABASE_HOPS {
        let changes = shipped_changes(version, "apiserver.database.yaml", variant);
        let (once, _) = applied_beside_the_server(&config, &changes);
        let (twice, touched) = applied_beside_the_server(&once, &changes);
        assert!(!touched, "{version} touched an upgraded config");
        assert_eq!(once, twice);
        config = once;
    }
}

fn child(leaf: &str, child: &str, value: serde_yaml::Value) -> Operation {
    Operation::InsertChildIfMissing(InsertChildIfMissing {
        leaf: leaf.to_owned(),
        child: child.to_owned(),
        value,
    })
}

#[test]
fn a_child_is_added_to_an_empty_mapping() {
    let (rendered, touched) = applied(
        indoc! {"
            pods:
              global:
                envs: {}
        "},
        &[child(
            "pods.global.envs",
            "UV_INDEX_STRATEGY",
            serde_yaml::Value::from("unsafe-best-match"),
        )],
    );
    assert!(touched);
    assert!(rendered.contains("UV_INDEX_STRATEGY: unsafe-best-match"));
}

#[test]
fn a_child_that_already_exists_is_left_alone() {
    let (rendered, touched) = applied(
        indoc! {"
            pods:
              global:
                envs:
                  UV_INDEX: http://keep/simple
        "},
        &[child(
            "pods.global.envs",
            "UV_INDEX",
            serde_yaml::Value::from("http://other/simple"),
        )],
    );
    assert!(!touched);
    assert!(rendered.contains("http://keep/simple"));
}

#[test]
fn a_child_joins_the_keys_already_present() {
    let (rendered, touched) = applied(
        indoc! {"
            pods:
              global:
                envs:
                  TD_TRACE: verbose
        "},
        &[child(
            "pods.global.envs",
            "UV_INDEX",
            serde_yaml::Value::from("http://private/simple"),
        )],
    );
    assert!(touched);
    assert!(rendered.contains("TD_TRACE: verbose"));
    assert!(rendered.contains("UV_INDEX: http://private/simple"));
}

#[test]
fn a_null_mapping_is_seeded_before_the_child_is_added() {
    let (rendered, touched) = applied(
        indoc! {"
            pods:
              global:
                envs:
        "},
        &[child(
            "pods.global.envs",
            "UV_INDEX",
            serde_yaml::Value::from("http://private/simple"),
        )],
    );
    assert!(touched);
    assert!(rendered.contains("UV_INDEX: http://private/simple"));
}

#[test]
fn an_absent_parent_block_is_created() {
    let (rendered, touched) = applied(
        indoc! {"
            pods:
              global: {}
        "},
        &[child(
            "pods.global.envs",
            "UV_INDEX",
            serde_yaml::Value::from("http://private/simple"),
        )],
    );
    assert!(touched);
    assert!(rendered.contains("envs:"));
    assert!(rendered.contains("UV_INDEX: http://private/simple"));
}

#[test]
fn a_leaf_holding_a_scalar_is_not_a_mapping_to_add_to() {
    let (rendered, touched) = applied(
        indoc! {"
            pods:
              global:
                envs: plain
        "},
        &[child(
            "pods.global.envs",
            "UV_INDEX",
            serde_yaml::Value::from("http://private/simple"),
        )],
    );
    assert!(!touched);
    assert!(rendered.contains("envs: plain"));
}

#[test]
fn an_unset_value_renders_as_an_empty_key() {
    let (rendered, touched) = applied(
        indoc! {"
            pods:
              global:
                envs: {}
        "},
        &[child(
            "pods.global.envs",
            "UV_INDEX",
            serde_yaml::Value::Null,
        )],
    );
    assert!(touched);
    assert!(rendered.contains("UV_INDEX: null") || rendered.contains("UV_INDEX:"));
}

fn derive_item(leaf: &str, pattern: &str, item: &str) -> Operation {
    Operation::DeriveItemIfMissing(DeriveItemIfMissing {
        leaf: leaf.to_owned(),
        pattern: pattern.to_owned(),
        item: item.to_owned(),
    })
}

fn ipv6_twin(leaf: &str) -> Operation {
    derive_item(leaf, r"^0\.0\.0\.0:(?<port>.+)$", "[::]:${port}")
}

fn document(text: &str) -> serde_yaml::Value {
    serde_yaml::from_str(text).expect("parses")
}

#[test]
fn a_derived_item_follows_the_item_it_comes_from_and_keeps_its_port() {
    let (rendered, touched) = applied(
        indoc! {"
            addresses:
            - 0.0.0.0:${{system:tdk_apiserver_public_port}}
            - 10.0.0.7:2457
        "},
        &[ipv6_twin("addresses")],
    );
    assert!(touched);
    assert_eq!(
        document(&rendered),
        document(indoc! {"
                addresses:
                - 0.0.0.0:${{system:tdk_apiserver_public_port}}
                - '[::]:${{system:tdk_apiserver_public_port}}'
                - 10.0.0.7:2457
            "})
    );
}

#[test]
fn a_customized_port_is_carried_to_the_derived_item() {
    let (rendered, _) = applied(
        indoc! {"
        addresses:
        - 0.0.0.0:3457
    "},
        &[ipv6_twin("addresses")],
    );
    assert_eq!(
        document(&rendered),
        document(indoc! {"
            addresses:
            - 0.0.0.0:3457
            - '[::]:3457'
        "})
    );
}

#[test]
fn an_item_already_derived_is_not_derived_again() {
    let current = indoc! {"
        addresses:
        - 0.0.0.0:2457
        - '[::]:2457'
    "};
    let (rendered, touched) = applied(current, &[ipv6_twin("addresses")]);
    assert!(!touched);
    assert_eq!(rendered, current);
}

#[test]
fn a_customized_bind_that_does_not_match_is_left_alone() {
    let current = indoc! {"
        addresses:
        - 10.0.0.7:2457
    "};
    let (rendered, touched) = applied(current, &[ipv6_twin("addresses")]);
    assert!(!touched);
    assert_eq!(rendered, current);
}

#[test]
fn a_loopback_bind_derives_its_ipv6_loopback() {
    let (rendered, _) = applied(
        indoc! {"
            internal_addresses:
            - 127.0.0.1:2458
        "},
        &[derive_item(
            "internal_addresses",
            r"^127\.0\.0\.1:(?<port>.+)$",
            "[::1]:${port}",
        )],
    );
    assert_eq!(
        document(&rendered),
        document(indoc! {"
            internal_addresses:
            - 127.0.0.1:2458
            - '[::1]:2458'
        "})
    );
}

#[test]
fn a_missing_sequence_is_left_alone() {
    let current = "password: {}\n";
    let (_, touched) = applied(current, &[ipv6_twin("addresses")]);
    assert!(!touched);
}

fn port_to_internal_addresses() -> Vec<Operation> {
    vec![
        Operation::DeriveSiblingIfExisting(DeriveSiblingIfExisting {
            leaf: "port".to_owned(),
            pattern: "^(?<value>.+)$".to_owned(),
            sibling: "internal_addresses".to_owned(),
            value: document("['0.0.0.0:${value}', '[::]:${value}']"),
            placement: Placement::Before,
        }),
        Operation::RemoveLeafIf(RemoveLeafIf {
            leaf: "port".to_owned(),
        }),
    ]
}

#[test]
fn a_scalar_becomes_a_derived_sibling_and_is_removed() {
    let (rendered, touched) = applied(
        indoc! {"
            port: ${{system:tdk_aiagent_private_port}}
            allow_writes: true
        "},
        &port_to_internal_addresses(),
    );
    assert!(touched);
    assert_eq!(
        document(&rendered),
        document(indoc! {"
                internal_addresses:
                - 0.0.0.0:${{system:tdk_aiagent_private_port}}
                - '[::]:${{system:tdk_aiagent_private_port}}'
                allow_writes: true
            "})
    );
    let keys: Vec<String> = document(&rendered)
        .as_mapping()
        .expect("a mapping")
        .keys()
        .filter_map(|key| key.as_str().map(str::to_owned))
        .collect();
    assert_eq!(keys, ["internal_addresses", "allow_writes"]);
}

#[test]
fn a_numeric_scalar_is_derived_as_text() {
    let (rendered, _) = applied("port: 2459\n", &port_to_internal_addresses());
    assert_eq!(
        document(&rendered),
        document(indoc! {"
            internal_addresses:
            - 0.0.0.0:2459
            - '[::]:2459'
        "})
    );
}

#[test]
fn a_converted_scalar_is_left_alone_on_a_second_run() {
    let (once, _) = applied("port: 2459\n", &port_to_internal_addresses());
    let (twice, touched) = applied(&once, &port_to_internal_addresses());
    assert!(!touched);
    assert_eq!(once, twice);
}

#[test]
fn an_existing_sibling_is_never_overwritten() {
    let current = indoc! {"
        port: 2459
        internal_addresses:
        - 10.0.0.7:2459
    "};
    let (rendered, _) = applied(current, &port_to_internal_addresses()[..1]);
    assert_eq!(rendered, current);
}

#[test]
fn an_invalid_derivation_pattern_is_an_error() {
    let outcome = modify(
        "2.2.0",
        "configs/a.yaml",
        "addresses: []\n",
        &[derive_item("addresses", "(", "x")],
        &Sources::new(),
    );
    assert!(outcome.is_err());
}

const USER_OPTIONS: &str = indoc! {"
    storage:
      mounts:
      - id: ROOT
        path: /
        uri: ${{secret}}
        options:
          aws_access_key_id: ${{secret}}
          aws_endpoint_url: ${{secret}}
    limits:
      size: 1
"};

#[test]
fn an_upgrade_keeps_the_options_a_user_added_or_removed() {
    let (rendered, touched) = applied(
        USER_OPTIONS,
        &[operation(
            "limits.size",
            serde_yaml::Value::from(1),
            serde_yaml::Value::from(2),
        )],
    );
    assert!(touched);
    let before: serde_yaml::Value = serde_yaml::from_str(USER_OPTIONS).expect("yaml");
    let after: serde_yaml::Value = serde_yaml::from_str(&rendered).expect("yaml");
    assert_eq!(
        after["storage"]["mounts"][0]["options"],
        before["storage"]["mounts"][0]["options"]
    );
    assert_eq!(after["limits"]["size"], serde_yaml::Value::from(2));
}

const MOUNTS_WITHOUT_OPTIONS: &str = indoc! {"
    storage:
      mounts:
      - id: ROOT
        uri: file:///data/
      - id: BUNDLES
        uri: file:///bundles/
        options:
          aws_region: eu-west-1
"};

fn empty_mapping() -> serde_yaml::Value {
    serde_yaml::Value::Mapping(serde_yaml::Mapping::new())
}

#[test]
fn a_child_is_added_to_every_item_that_lacks_it() {
    let (rendered, touched) = applied(
        MOUNTS_WITHOUT_OPTIONS,
        &[child("storage.mounts[*]", "options", empty_mapping())],
    );
    assert!(touched);
    let document: serde_yaml::Value = serde_yaml::from_str(&rendered).expect("yaml");
    let mounts = &document["storage"]["mounts"];
    assert_eq!(mounts[0]["options"], empty_mapping());
    assert_eq!(mounts[1]["options"]["aws_region"], "eu-west-1");
}

#[test]
fn every_item_already_holding_the_child_is_left_alone() {
    let (once, _) = applied(
        MOUNTS_WITHOUT_OPTIONS,
        &[child("storage.mounts[*]", "options", empty_mapping())],
    );
    let (twice, touched) = applied(
        &once,
        &[child("storage.mounts[*]", "options", empty_mapping())],
    );
    assert!(!touched);
    assert_eq!(once, twice);
}

#[test]
fn every_item_of_a_missing_sequence_is_no_item() {
    let (rendered, touched) = applied(
        "storage: {}\n",
        &[child("storage.mounts[*]", "options", empty_mapping())],
    );
    assert!(!touched);
    assert_eq!(rendered, "storage: {}\n");
}

const SERVER_FILE: &str = "dbmanager.database.yaml";

const COMPONENTS: &str = indoc! {"
    database:
      apiserver:
        postgres:
          password: ${{secretAuto:postgres_apiserver_password}}
"};

fn copy(child: &str) -> Operation {
    Operation::CopyChildIfMissing(CopyChildIfMissing {
        leaf: "database.apiserver.postgres".to_owned(),
        child: child.to_owned(),
        from: LeafSource {
            file: SERVER_FILE.to_owned(),
            leaf: format!("database_server.postgres.{child}"),
        },
    })
}

fn copied(current: &str, server: &str, children: &[&str]) -> (serde_yaml::Value, bool) {
    let changes: Vec<Operation> = children.iter().map(|child| copy(child)).collect();
    let sources = Sources::from([(SERVER_FILE.to_owned(), server.to_owned())]);
    let (rendered, touched) =
        modify("2.3.0", "configs/a.yaml", current, &changes, &sources).expect("modifies");
    let document: serde_yaml::Value = serde_yaml::from_str(&rendered).expect("parses");
    (
        document["database"]["apiserver"]["postgres"].clone(),
        touched,
    )
}

#[test]
fn a_child_is_copied_from_another_file_with_its_type() {
    let server = indoc! {"
        database_server:
          postgres:
            host: db.internal
            port: 5433
            username: admin
    "};
    let (postgres, touched) = copied(COMPONENTS, server, &["host", "port"]);
    assert!(touched);
    assert_eq!(postgres["host"], "db.internal");
    assert_eq!(postgres["port"], 5433);
    assert_eq!(
        postgres["password"],
        "${{secretAuto:postgres_apiserver_password}}"
    );
    assert!(postgres.get("username").is_none());
}

#[test]
fn a_placeholder_is_copied_as_it_stands() {
    let server = indoc! {"
        database_server:
          postgres:
            host: ${{literal:tdk_database_host}}
    "};
    let (postgres, _) = copied(COMPONENTS, server, &["host"]);
    assert_eq!(postgres["host"], "${{literal:tdk_database_host}}");
}

#[test]
fn a_child_already_there_is_left_alone() {
    let current = indoc! {"
        database:
          apiserver:
            postgres:
              host: mine.internal
    "};
    let server = "database_server: {postgres: {host: db.internal}}";
    let (postgres, touched) = copied(current, server, &["host"]);
    assert!(!touched);
    assert_eq!(postgres["host"], "mine.internal");
}

#[test]
fn a_leaf_the_other_file_lacks_is_not_copied() {
    let server = "database_server: {postgres: {host: db.internal}}";
    let (postgres, touched) = copied(COMPONENTS, server, &["ssl_root_cert"]);
    assert!(!touched);
    assert!(postgres.get("ssl_root_cert").is_none());
}

#[test]
fn a_copy_without_its_file_or_its_mapping_is_left_alone() {
    let (rendered, touched) = modify(
        "2.3.0",
        "configs/a.yaml",
        COMPONENTS,
        &[copy("host")],
        &Sources::new(),
    )
    .expect("modifies");
    assert!(!touched);
    assert_eq!(rendered, COMPONENTS);

    let server = "database_server: {postgres: {host: db.internal}}";
    let (_, touched) = copied("database: {}\n", server, &["host"]);
    assert!(!touched);
}

fn step(variant: &str) -> Step {
    Step {
        entry: "configs/apiserver.database.yaml".to_owned(),
        folder: KPROFILE_CONFIGS_FAMILY.folder,
        file: "apiserver.database.yaml".to_owned(),
        variant: variant.to_owned(),
        action: Action::Modify {
            changes: vec![copy("host")],
        },
    }
}

async fn stepped(target: &str, source: &str) -> String {
    let work = tempfile::tempdir().expect("a temporary folder");
    let configs = work.path().join(KPROFILE_CONFIGS_FAMILY.folder);
    std::fs::create_dir_all(&configs).expect("the configs folder");
    std::fs::write(configs.join(target), COMPONENTS).expect("the target");
    std::fs::write(
        configs.join(source),
        "database_server: {postgres: {host: db.internal}}\n",
    )
    .expect("the source");
    let store = FolderStore::new(work.path());
    let applied = apply_step(&store, work.path(), "2.3.0", &step(target))
        .await
        .expect("applies");
    assert_eq!(applied, Applied::Stamped(true));
    std::fs::read_to_string(configs.join(target)).expect("the upgraded target")
}

#[tokio::test]
async fn a_step_copies_from_the_variant_of_its_own_provider() {
    let upgraded = stepped(
        "apiserver.database_kminus.yaml",
        "dbmanager.database_kminus.yaml",
    )
    .await;
    assert!(upgraded.contains("host: db.internal"), "{upgraded}");
}

#[tokio::test]
async fn a_step_copies_from_the_plain_file_when_its_provider_has_no_variant() {
    let upgraded = stepped("apiserver.database_kminus.yaml", "dbmanager.database.yaml").await;
    assert!(upgraded.contains("host: db.internal"), "{upgraded}");
}
