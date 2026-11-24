//
// Copyright 2026 Tabsdata Inc.
//

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{Container, PodSpec, ResourceRequirements};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;

use super::*;
use crate::runtime::instance::tabsdata::{TabsdataConfig, TolerationConfig};

fn container(name: &str, cpu: &str) -> Container {
    Container {
        name: name.to_owned(),
        resources: Some(ResourceRequirements {
            requests: Some(BTreeMap::from([(
                RESOURCE_CPU.to_owned(),
                Quantity(cpu.to_owned()),
            )])),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn spec() -> PodSpec {
    PodSpec {
        containers: vec![container("main", "1")],
        init_containers: Some(vec![container("init", "250m")]),
        ..Default::default()
    }
}

fn limited(container: &Container, name: &str) -> Option<String> {
    container
        .resources
        .as_ref()?
        .limits
        .as_ref()?
        .get(name)
        .map(|quantity| quantity.0.clone())
}

#[test]
fn limits_reach_main_containers_only() {
    let mut pod = spec();
    let component = ComponentConfig {
        resources: ResourcesConfig {
            limits: LimitsConfig {
                memory: Some("5Gi".to_owned()),
                ..Default::default()
            },
            ..Default::default()
        },
        ..Default::default()
    };
    apply_component(&component, &mut pod);

    assert_eq!(
        limited(&pod.containers[0], RESOURCE_MEMORY).as_deref(),
        Some("5Gi")
    );
    assert_eq!(limited(&pod.containers[0], RESOURCE_CPU), None);
    assert_eq!(
        requested(&pod.containers[0], RESOURCE_CPU).as_deref(),
        Some("1")
    );
    let init = &pod.init_containers.as_ref().unwrap()[0];
    assert!(init.resources.as_ref().unwrap().limits.is_none());
}

#[test]
fn no_limits_by_default() {
    let mut pod = spec();
    let component = ComponentConfig {
        resources: ResourcesConfig {
            cpu: Some("2".to_owned()),
            ..Default::default()
        },
        ..Default::default()
    };
    apply_component(&component, &mut pod);

    assert!(
        pod.containers[0]
            .resources
            .as_ref()
            .unwrap()
            .limits
            .is_none()
    );
}

#[test]
fn aitdk_sizing_and_limits_parse() {
    let config = TabsdataConfig::parse(
        "pods:\n  service:\n    aitdk:\n      resources:\n        cpu: \"1\"\n        memory: 2Gi\n        limits:\n          memory: 5Gi\n",
    )
    .unwrap();
    let aitdk = config.component("aitdk", Some("regular"));
    assert_eq!(aitdk.resources.cpu.as_deref(), Some("1"));
    assert_eq!(aitdk.resources.limits.memory.as_deref(), Some("5Gi"));
    assert!(
        config
            .component("aiagent", Some("regular"))
            .resources
            .is_empty()
    );
}

fn requested(container: &Container, name: &str) -> Option<String> {
    container
        .resources
        .as_ref()?
        .requests
        .as_ref()?
        .get(name)
        .map(|quantity| quantity.0.clone())
}

#[test]
fn resources_overwrite_every_container() {
    let mut pod = spec();
    let component = ComponentConfig {
        resources: ResourcesConfig {
            cpu: Some("4".to_owned()),
            memory: Some("16Gi".to_owned()),
            disk: Some("16Gi".to_owned()),
            ..Default::default()
        },
        ..Default::default()
    };
    apply_component(&component, &mut pod);

    assert_eq!(
        requested(&pod.containers[0], RESOURCE_CPU).as_deref(),
        Some("4")
    );
    assert_eq!(
        requested(&pod.containers[0], RESOURCE_MEMORY).as_deref(),
        Some("16Gi")
    );
    let init = &pod.init_containers.as_ref().unwrap()[0];
    assert_eq!(requested(init, RESOURCE_CPU).as_deref(), Some("4"));
    assert_eq!(
        requested(init, RESOURCE_EPHEMERAL_STORAGE).as_deref(),
        Some("16Gi")
    );
}

#[test]
fn partial_resources_leave_the_rest_untouched() {
    let mut pod = spec();
    let component = ComponentConfig {
        resources: ResourcesConfig {
            memory: Some("8Gi".to_owned()),
            ..Default::default()
        },
        ..Default::default()
    };
    apply_component(&component, &mut pod);

    assert_eq!(
        requested(&pod.containers[0], RESOURCE_CPU).as_deref(),
        Some("1")
    );
    assert_eq!(
        requested(&pod.containers[0], RESOURCE_MEMORY).as_deref(),
        Some("8Gi")
    );
}

#[test]
fn empty_component_changes_nothing() {
    let mut pod = spec();
    apply_component(&ComponentConfig::default(), &mut pod);

    assert_eq!(
        requested(&pod.containers[0], RESOURCE_CPU).as_deref(),
        Some("1")
    );
    assert!(pod.node_selector.is_none());
    assert!(pod.tolerations.is_none());
}

#[test]
fn placement_sets_selectors_and_tolerations() {
    let mut pod = spec();
    let component = ComponentConfig {
        placement: PlacementConfig {
            selectors: BTreeMap::from([("tabsdata.com/pool".to_owned(), "functions".to_owned())]),
            tolerations: vec![TolerationConfig {
                key: Some("workload".to_owned()),
                operator: Some("Equal".to_owned()),
                value: Some("batch".to_owned()),
                effect: Some("NoSchedule".to_owned()),
                toleration_seconds: None,
            }],
        },
        ..Default::default()
    };
    apply_component(&component, &mut pod);

    assert_eq!(
        pod.node_selector.as_ref().unwrap().get("tabsdata.com/pool"),
        Some(&"functions".to_owned())
    );
    let tolerations = pod.tolerations.as_ref().unwrap();
    assert_eq!(tolerations.len(), 1);
    assert_eq!(tolerations[0].key.as_deref(), Some("workload"));
    assert_eq!(tolerations[0].effect.as_deref(), Some("NoSchedule"));
}

#[test]
fn named_components_take_their_own_entry() {
    let mut config = TabsdataConfig::default();
    config.pods.service.apiserver.resources.cpu = Some("8".to_owned());
    config.pods.service.defaults.resources.cpu = Some("1".to_owned());
    config.pods.function.component.resources.cpu = Some("4".to_owned());

    assert_eq!(
        config.component("apiserver", Some("regular")).resources.cpu,
        Some("8".to_owned())
    );
}

#[test]
fn the_classifier_takes_its_own_entry_not_the_service_defaults() {
    let mut config = TabsdataConfig::default();
    config.pods.service.catalog_classify.resources.cpu = Some("0.5".to_owned());
    config.pods.service.defaults.resources.cpu = Some("2".to_owned());

    assert_eq!(
        config
            .component("catalog-classify", Some("regular"))
            .resources
            .cpu,
        Some("0.5".to_owned())
    );
}

#[test]
fn the_explorer_takes_its_own_entry_not_the_service_defaults() {
    let mut config = TabsdataConfig::default();
    config.pods.service.connection_explorer.resources.cpu = Some("0.5".to_owned());
    config.pods.service.defaults.resources.cpu = Some("2".to_owned());

    assert_eq!(
        config
            .component("connection-explorer", Some("regular"))
            .resources
            .cpu,
        Some("0.5".to_owned())
    );
}

#[test]
fn ephemeral_tier_falls_back_to_function() {
    let mut config = TabsdataConfig::default();
    config.pods.service.defaults.resources.cpu = Some("1".to_owned());
    config.pods.function.component.resources.cpu = Some("4".to_owned());

    assert_eq!(
        config
            .component("function-publisher", Some("ephemeral"))
            .resources
            .cpu,
        Some("4".to_owned())
    );
    assert_eq!(
        config
            .component("cron-publisher", Some("ephemeral"))
            .resources
            .cpu,
        Some("4".to_owned())
    );
}

#[test]
fn every_other_tier_falls_back_to_service_defaults() {
    let mut config = TabsdataConfig::default();
    config.pods.service.defaults.resources.cpu = Some("1".to_owned());
    config.pods.function.component.resources.cpu = Some("4".to_owned());

    for (component, tier) in [
        ("venvloader", Some("init")),
        ("pymanager", Some("setup")),
        ("", None),
    ] {
        assert_eq!(
            config.component(component, tier).resources.cpu,
            Some("1".to_owned()),
            "{component}"
        );
    }
}

#[test]
fn a_function_pod_gets_its_resources_and_toleration_from_the_config() {
    let config = r#"
pods:
  service:
    resources: { cpu: "1", memory: 2Gi, disk: 8Gi }
  function:
    priority: tabsdata-function
    resources: { cpu: "4", memory: 16Gi, disk: 16Gi }
    placement:
      selectors: {}
      tolerations:
        - key: workload
          value: batch
          effect: NoSchedule
"#;
    let mut pod = spec();
    let placement = PodPlacement {
        component: Some("function-publisher".to_owned()),
        tier: Some("ephemeral".to_owned()),
    };
    apply_sizing(config, &placement, &mut pod).expect("apply");

    assert_eq!(
        requested(&pod.containers[0], RESOURCE_CPU).as_deref(),
        Some("4")
    );
    let tolerations = pod.tolerations.as_ref().expect("tolerations");
    assert_eq!(tolerations[0].key.as_deref(), Some("workload"));
    assert_eq!(tolerations[0].value.as_deref(), Some("batch"));
    assert_eq!(
        pod.priority_class_name.as_deref(),
        Some("tabsdata-function")
    );
}
