//! The update_status step in the HiveCluster controller.

use std::hash::Hasher;

use fnv::FnvHasher;
use snafu::{ResultExt, Snafu};
use stackable_operator::{
    client::Client,
    k8s_openapi::api::{apps::v1::StatefulSet, core::v1::ConfigMap},
    kube::{core::DeserializeGuard, runtime::reflector::Lookup},
    status::condition::{
        ClusterConditionStatus, compute_conditions, operations::ClusterOperationsConditionBuilder,
        statefulset::StatefulSetConditionBuilder,
    },
    v2::{
        cluster_resources::list_deployed_cluster_resources, cluster_status,
        controller_utils::get_cluster_name, types::operator::ClusterName,
    },
};
use strum::{EnumDiscriminants, IntoStaticStr};

use crate::{
    HIVE_OPERATOR_NAME, built_info,
    controller::{Applied, CONTROLLER_NAME, KubernetesResources, OPERATOR_NAME, PRODUCT_NAME},
    crd::{HiveClusterStatus, v1alpha1},
};

#[derive(Snafu, Debug, EnumDiscriminants)]
#[strum_discriminants(derive(IntoStaticStr))]
pub enum Error {
    #[snafu(display("failed to update status"))]
    ApplyStatus {
        source: stackable_operator::client::Error,
    },

    #[snafu(display("failed to determine the cluster's name"))]
    ResolveClusterName {
        source: stackable_operator::v2::controller_utils::Error,
    },
}

type Result<T, E = Error> = std::result::Result<T, E>;

/// Patches the conditions in the status of the [`v1alpha1::HiveCluster`] after a reconciliation
/// failed.
///
/// All other status fields are not part of the patch and keep their values. There are no applied
/// resources, so the deployed StatefulSets are listed instead.
///
/// `observedGeneration` is not changed, so that a value lower than `metadata.generation` shows
/// that the current spec is not applied.
///
/// The error is not part of the status. The controller publishes it as a Kubernetes Event.
///
/// `hive` may be invalid, i.e. it could not be deserialized. The status is updated in this case as
/// well.
pub async fn update_status_after_error(
    client: &Client,
    hive: &DeserializeGuard<v1alpha1::HiveCluster>,
) {
    let stateful_sets = list_deployed_stateful_sets(client, hive).await;
    let ss_cond_builder = build_stateful_set_condition_builder(stateful_sets);

    cluster_status::update_status_after_error(
        client,
        &hive.0,
        |hive| &hive.spec.cluster_operation,
        &[&ss_cond_builder],
    )
    .await;
}

/// Computes the cluster status from the applied resources and patches it onto the
/// [`v1alpha1::HiveCluster`]. Takes [`KubernetesResources<Applied>`] so the type system proves
/// the status derives from applied resources, not merely built ones.
///
/// The status is only patched if it changed, so that the operator does not trigger its own watch.
pub async fn update_status(
    client: &Client,
    hive: &v1alpha1::HiveCluster,
    applied: &KubernetesResources<Applied>,
) -> Result<()> {
    let cluster_name = get_cluster_name(hive).context(ResolveClusterNameSnafu)?;

    let status = build_status(
        hive,
        applied.stateful_sets.clone(),
        discovery_hash(&applied.config_maps, &cluster_name),
    );

    if hive.status.as_ref() != Some(&status) {
        client
            .apply_patch_status(HIVE_OPERATOR_NAME, hive, &status)
            .await
            .context(ApplyStatusSnafu)?;
    }

    Ok(())
}

/// Lists the deployed StatefulSets of the cluster, or returns `None` if they could not be listed.
async fn list_deployed_stateful_sets(
    client: &Client,
    hive: &impl Lookup,
) -> Option<Vec<StatefulSet>> {
    let deployed = list_deployed_cluster_resources::<StatefulSet>(
        client,
        &PRODUCT_NAME,
        &OPERATOR_NAME,
        &CONTROLLER_NAME,
        hive,
    )
    .await;

    match deployed {
        Ok(stateful_sets) => Some(stateful_sets),
        // The status should still be updated, so the error is only logged.
        Err(error) => {
            tracing::warn!(
                error = &error as &dyn std::error::Error,
                "Failed to list the deployed StatefulSets"
            );
            None
        }
    }
}

fn build_status(
    hive: &v1alpha1::HiveCluster,
    stateful_sets: Vec<StatefulSet>,
    discovery_hash: u64,
) -> HiveClusterStatus {
    let ss_cond_builder = build_stateful_set_condition_builder(Some(stateful_sets));

    let cluster_operation_cond_builder =
        ClusterOperationsConditionBuilder::new(&hive.spec.cluster_operation);

    // A paused reconciliation succeeds without applying the spec, so the operator version which
    // applied it keeps its value.
    let reconciled_by_operator_version = if hive.spec.cluster_operation.reconciliation_paused {
        hive.status
            .as_ref()
            .and_then(|status| status.reconciled_by_operator_version.clone())
    } else {
        Some(built_info::PKG_VERSION.to_owned())
    };

    HiveClusterStatus {
        // Serialize as a string to discourage users from trying to parse the value,
        // and to keep things flexible if we end up changing the hasher at some point.
        discovery_hash: Some(discovery_hash.to_string()),
        conditions: compute_conditions(hive, &[&ss_cond_builder, &cluster_operation_cond_builder]),
        observed_generation: hive.metadata.generation,
        reconciled_by_operator_version,
    }
}

/// `stateful_sets` is `None` if they could not be listed.
fn build_stateful_set_condition_builder(
    stateful_sets: Option<Vec<StatefulSet>>,
) -> StatefulSetConditionBuilder {
    let mut ss_cond_builder = StatefulSetConditionBuilder::default();
    match stateful_sets {
        Some(stateful_sets) => {
            // Hive consists only of StatefulSets, so it is not available without them.
            ss_cond_builder.set_availability_if_empty(ClusterConditionStatus::False);
            for stateful_set in stateful_sets {
                ss_cond_builder.add(stateful_set);
            }
        }
        None => ss_cond_builder.set_availability_if_empty(ClusterConditionStatus::Unknown),
    }

    ss_cond_builder
}

/// The hash of the applied discovery `ConfigMap`'s (named after the cluster) resource version,
/// exposed in the status so that dependent clusters can restart on discovery changes. While no
/// discovery ConfigMap has been applied (the role Listener has no ingress address yet), nothing
/// is hashed and the hasher's initial state is returned.
fn discovery_hash(config_maps: &[ConfigMap], cluster_name: &ClusterName) -> u64 {
    // std's SipHasher is deprecated, and DefaultHasher is unstable across Rust releases.
    // We don't /need/ stability, but it's still nice to avoid spurious changes where possible.
    let mut hasher = FnvHasher::with_key(0);
    if let Some(resource_version) = config_maps
        .iter()
        .find(|config_map| config_map.metadata.name.as_deref() == Some(cluster_name.as_ref()))
        .and_then(|config_map| config_map.metadata.resource_version.as_ref())
    {
        hasher.write(resource_version.as_bytes());
    }
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use stackable_operator::{
        k8s_openapi::api::apps::v1::{StatefulSetSpec, StatefulSetStatus},
        kube::api::ObjectMeta,
        status::condition::{ClusterCondition, ClusterConditionType},
    };

    use super::*;
    use crate::controller::test_support::{DERBY_YAML, minimal_hive};

    /// A cluster at the given generation, as it is before its first reconciliation.
    fn hive(generation: i64) -> v1alpha1::HiveCluster {
        let mut hive = minimal_hive(DERBY_YAML);
        hive.metadata.generation = Some(generation);
        hive
    }

    fn stateful_set(replicas: i32, available_replicas: i32) -> StatefulSet {
        StatefulSet {
            spec: Some(StatefulSetSpec {
                replicas: Some(replicas),
                ..StatefulSetSpec::default()
            }),
            status: Some(StatefulSetStatus {
                available_replicas: Some(available_replicas),
                ..StatefulSetStatus::default()
            }),
            ..StatefulSet::default()
        }
    }

    fn condition(
        conditions: &[ClusterCondition],
        type_: ClusterConditionType,
    ) -> &ClusterCondition {
        conditions
            .iter()
            .find(|condition| condition.type_ == type_)
            .expect("the condition should be set")
    }

    #[test]
    fn successful_reconciliation_sets_the_observed_generation_and_the_operator_version() {
        let status = build_status(&hive(2), vec![stateful_set(1, 1)], 0);

        assert_eq!(Some(2), status.observed_generation);
        assert_eq!(
            Some(built_info::PKG_VERSION),
            status.reconciled_by_operator_version.as_deref()
        );
        assert_eq!(
            ClusterConditionStatus::True,
            condition(&status.conditions, ClusterConditionType::Available).status
        );
    }

    #[test]
    fn paused_reconciliation_keeps_the_operator_version() {
        let mut hive = hive(1);
        hive.status = Some(HiveClusterStatus {
            reconciled_by_operator_version: Some("previous-version".to_owned()),
            ..HiveClusterStatus::default()
        });
        hive.metadata.generation = Some(2);
        hive.spec.cluster_operation.reconciliation_paused = true;

        let status = build_status(&hive, vec![stateful_set(1, 1)], 0);

        assert_eq!(Some(2), status.observed_generation);
        assert_eq!(
            Some("previous-version"),
            status.reconciled_by_operator_version.as_deref()
        );
    }

    #[test]
    fn status_is_unchanged_if_nothing_changed() {
        let mut hive = hive(1);
        hive.status = Some(build_status(&hive, vec![stateful_set(1, 1)], 0));

        let status = build_status(&hive, vec![stateful_set(1, 1)], 0);

        assert_eq!(hive.status, Some(status));
    }

    #[test]
    fn cluster_without_stateful_sets_is_not_available() {
        let status = build_status(&hive(1), vec![], 0);

        assert_eq!(
            ClusterConditionStatus::False,
            condition(&status.conditions, ClusterConditionType::Available).status
        );
    }

    fn config_map(name: &str, resource_version: &str) -> ConfigMap {
        ConfigMap {
            metadata: ObjectMeta {
                name: Some(name.to_string()),
                resource_version: Some(resource_version.to_string()),
                ..ObjectMeta::default()
            },
            ..ConfigMap::default()
        }
    }

    /// The hash must react to the discovery ConfigMap (named after the cluster) and ignore the
    /// role-group ConfigMaps.
    #[test]
    fn discovery_hash_tracks_only_the_discovery_config_map() {
        let cluster_name = ClusterName::from_str("simple-hive").expect("valid cluster name");
        let role_group_cm = config_map("simple-hive-metastore-default", "1");

        let without_discovery_cm =
            discovery_hash(std::slice::from_ref(&role_group_cm), &cluster_name);
        let with_discovery_cm = discovery_hash(
            &[role_group_cm, config_map("simple-hive", "42")],
            &cluster_name,
        );
        assert_ne!(without_discovery_cm, with_discovery_cm);

        // A changed resource version changes the hash.
        let with_changed_discovery_cm =
            discovery_hash(&[config_map("simple-hive", "43")], &cluster_name);
        assert_ne!(with_discovery_cm, with_changed_discovery_cm);

        // An absent discovery ConfigMap hashes to the hasher's initial state, matching the
        // behaviour before it was skipped (no bytes were written either).
        assert_eq!(without_discovery_cm, discovery_hash(&[], &cluster_name));
    }
}
