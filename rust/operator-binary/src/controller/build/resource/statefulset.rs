//! Builds the rolegroup [`StatefulSet`] that runs the Hive metastore.

use std::str::FromStr;

use const_format::concatcp;
use indoc::formatdoc;
use snafu::{ResultExt, Snafu};
use stackable_operator::{
    builder::{
        meta::ObjectMetaBuilder,
        pod::{
            PodBuilder,
            security::PodSecurityContextBuilder,
            volume::{SecretOperatorVolumeSourceBuilder, VolumeBuilder},
        },
    },
    commons::secret_class::SecretClassVolumeProvisionParts,
    constant,
    constants::RESTART_CONTROLLER_ENABLED_LABEL,
    k8s_openapi::{
        DeepMerge,
        api::{
            apps::v1::{StatefulSet, StatefulSetSpec},
            core::v1::{
                ConfigMapVolumeSource, EmptyDirVolumeSource, Probe, TCPSocketAction, Volume,
            },
        },
        apimachinery::pkg::{
            api::resource::Quantity, apis::meta::v1::LabelSelector, util::intstr::IntOrString,
        },
    },
    product_logging::{self, framework::manage_vector_shutdown_file_command},
    utils::COMMON_BASH_TRAP_FUNCTIONS,
    v2::{
        builder::pod::{
            container::{EnvVarName, EnvVarSet, new_container_builder},
            volume::{ListenerReference, listener_operator_volume_source_builder_build_pvc},
        },
        product_logging::framework::{
            STACKABLE_LOG_DIR, ValidatedContainerLogConfigChoice, vector_container,
        },
        rbac::RbacResourceNames,
        types::kubernetes::{PersistentVolumeClaimName, VolumeName},
    },
};

use crate::{
    controller::{
        HiveRoleGroupConfig, RoleGroupName, ValidatedCluster,
        build::{
            command::build_container_command_args,
            graceful_shutdown::add_graceful_shutdown_config,
            jvm::{construct_hadoop_heapsize_env, construct_non_heap_jvm_args},
            kerberos::{
                add_kerberos_pod_config, kerberos_container_start_commands, kerberos_env_vars,
            },
            object_meta,
            opa::{OPA_TLS_VOLUME_NAME, build_opa_tls_ca_cert_mount_path},
            properties::product_logging::MAX_HIVE_LOG_FILES_SIZE,
            recommended_labels_for_role_group_resources,
            recommended_labels_for_unversioned_role_group_resources,
            resource::listener::role_listener_name,
            role_group_selector,
        },
    },
    crd::{
        Container, HIVE_PORT_NAME, HiveRole, ICEBERG_REST_CATALOG_PORT_NAME, METRICS_PORT,
        METRICS_PORT_NAME, STACKABLE_CONFIG_DIR, STACKABLE_CONFIG_DIR_NAME,
        STACKABLE_CONFIG_MOUNT_DIR, STACKABLE_CONFIG_MOUNT_DIR_NAME,
        STACKABLE_LOG_CONFIG_MOUNT_DIR, STACKABLE_LOG_CONFIG_MOUNT_DIR_NAME,
        STACKABLE_LOG_DIR_NAME,
    },
};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("failed to configure S3 connection"))]
    ConfigureS3Connection {
        source: stackable_operator::crd::s3::v1alpha1::ConnectionError,
    },

    #[snafu(display(
        "Hive does not support skipping the verification of the tls enabled S3 server"
    ))]
    S3TlsNoVerificationNotSupported,

    #[snafu(display("failed to configure graceful shutdown"))]
    GracefulShutdown {
        source: crate::controller::build::graceful_shutdown::Error,
    },

    #[snafu(display("failed to add kerberos config"))]
    AddKerberosConfig {
        source: crate::controller::build::kerberos::Error,
    },

    #[snafu(display("failed to add the database credential environment variables"))]
    AddDatabaseCredentialEnvVar {
        source: stackable_operator::v2::builder::pod::container::Error,
    },

    #[snafu(display("failed to add needed volume"))]
    AddVolume {
        source: stackable_operator::builder::pod::Error,
    },

    #[snafu(display("failed to add needed volumeMount"))]
    AddVolumeMount {
        source: stackable_operator::builder::pod::container::Error,
    },

    #[snafu(display("failed to construct JVM arguments"))]
    ConstructJvmArguments {
        source: crate::controller::build::jvm::Error,
    },

    #[snafu(display("failed to build TLS certificate SecretClass Volume"))]
    TlsCertSecretClassVolumeBuild {
        source: stackable_operator::builder::pod::volume::SecretOperatorVolumeSourceBuilderError,
    },
}

type Result<T, E = Error> = std::result::Result<T, E>;

// Typed name for the listener-operator PersistentVolumeClaim. The volume mount that exposes the
// PVC reuses this same name, since a volume mount references its claim by name.
constant!(LISTENER_PVC_NAME: PersistentVolumeClaimName = "listener");

// Typed `VolumeName`s for the Vector container's log-config and log volumes. These reuse the
// existing volume-name string values (`config-mount`/`log`) so the produced volume mounts are
// unchanged.
constant!(VECTOR_LOG_CONFIG_VOLUME_NAME: VolumeName = "config-mount");
constant!(VECTOR_LOG_VOLUME_NAME: VolumeName = "log");

// Mount path of the listener volume (consumed by the listener-operator PVC's volume mount below).
pub const LISTENER_VOLUME_DIR: &str = "/stackable/listener";

// Typed name for the HDFS discovery ConfigMap volume, reusing the existing `"hdfs-discovery"`
// string value so the produced volume/mount name is unchanged.
constant!(HDFS_DISCOVERY_VOLUME_NAME: VolumeName = "hdfs-discovery");

// Env vars the operator sets on the Hive container.
constant!(HADOOP_HEAPSIZE: EnvVarName = "HADOOP_HEAPSIZE");
constant!(HADOOP_OPTS: EnvVarName = "HADOOP_OPTS");
// Let the `containerdebug` process write its tracing information to a file. These are the generic
// `stackable-telemetry` variables and apply to the whole Hive container, so any other
// telemetry-based process in it would log into the same directory and the Vector agent would label
// its events with `container: containerdebug`.
constant!(FILE_LOG_DIRECTORY: EnvVarName = "FILE_LOG_DIRECTORY");
constant!(FILE_LOG_MAX_FILES: EnvVarName = "FILE_LOG_MAX_FILES");
constant!(FILE_LOG_ROTATION_PERIOD: EnvVarName = "FILE_LOG_ROTATION_PERIOD");

/// The directory the HDFS discovery ConfigMap volume is mounted at. Also consumed by
/// [`build_container_command_args`] when copying the
/// mounted HDFS config into the writable config directory.
pub(crate) const HDFS_CONFIG_MOUNT_DIR: &str = "/stackable/mount/hdfs-config";

/// The rolegroup [`StatefulSet`] runs the rolegroup, as configured by the administrator.
///
/// The [`Pod`](`stackable_operator::k8s_openapi::api::core::v1::Pod`)s are accessible through the
/// corresponding [`Service`](`stackable_operator::k8s_openapi::api::core::v1::Service`) (via [`build_rolegroup_headless_service`](super::service::build_rolegroup_headless_service) and metrics from [`build_rolegroup_metrics_service`](super::service::build_rolegroup_metrics_service)).
pub(crate) fn build_metastore_rolegroup_statefulset(
    hive_role: &HiveRole,
    cluster: &ValidatedCluster,
    role_group_name: &RoleGroupName,
    rg: &HiveRoleGroupConfig,
) -> Result<StatefulSet, Error> {
    let resource_names = cluster.role_group_resource_names(role_group_name);
    let resolved_product_image = &cluster.image;
    let database_connection_details = &cluster.cluster_config.metadata_database_connection_details;
    let s3_connection = cluster.cluster_config.s3_connection_spec.as_ref();
    let merged_config = &rg.config;
    let hive_opa_config = cluster.cluster_config.hive_opa_config.as_ref();

    let mut container_builder = new_container_builder(Container::Hive.name());

    // Operator-set env vars first; the user's `envOverrides` are merged on top last and win.
    let mut env = EnvVarSet::new()
        .with_value(
            &HADOOP_HEAPSIZE,
            construct_hadoop_heapsize_env(merged_config).context(ConstructJvmArgumentsSnafu)?,
        )
        .with_value(&HADOOP_OPTS, construct_non_heap_jvm_args(cluster, rg))
        // The directory must be exactly one level below the log directory, because the Vector
        // agent derives the container name from that path segment.
        .with_value(
            &FILE_LOG_DIRECTORY,
            concatcp!(STACKABLE_LOG_DIR, "/containerdebug"),
        )
        // Rotation is opt-in, so without these the file would grow unbounded.
        .with_value(&FILE_LOG_ROTATION_PERIOD, "hourly")
        .with_value(&FILE_LOG_MAX_FILES, "2");
    // The env vars mounting the database credentials Secret (absent e.g. for Derby).
    for env_var in database_connection_details
        .username_env
        .iter()
        .chain(database_connection_details.password_env.iter())
    {
        env = env
            .with_env_var(env_var.clone())
            .context(AddDatabaseCredentialEnvVarSnafu)?;
    }
    container_builder.add_env_vars(
        env.merge(kerberos_env_vars(cluster))
            .merge(rg.env_overrides.clone()),
    );

    let mut pod_builder = PodBuilder::new();

    // Operator-managed volume mounts use constant mount paths, so they cannot collide with each
    // other and those adds are infallible. Volume adds stay fallible. The S3 volumes and mounts
    // (named after the user's SecretClasses) are added last, after every operator-managed one.
    if let Some(hdfs) = &cluster.cluster_config.hdfs {
        pod_builder
            .add_volume(
                VolumeBuilder::new(&*HDFS_DISCOVERY_VOLUME_NAME)
                    .with_config_map(&hdfs.config_map)
                    .build(),
            )
            .context(AddVolumeSnafu)?;
        container_builder
            .add_volume_mount(&*HDFS_DISCOVERY_VOLUME_NAME, HDFS_CONFIG_MOUNT_DIR)
            .expect("The mount paths are statically defined and there should be no duplicates.");
    }

    // Add OPA TLS certs if configured
    if let Some((tls_secret_class, tls_mount_path)) =
        hive_opa_config.as_ref().and_then(|opa_config| {
            opa_config
                .tls_secret_class
                .as_ref()
                .zip(build_opa_tls_ca_cert_mount_path(opa_config))
        })
    {
        container_builder
            .add_volume_mount(&*OPA_TLS_VOLUME_NAME, &tls_mount_path)
            .context(AddVolumeMountSnafu)?;

        let opa_tls_volume = VolumeBuilder::new(&*OPA_TLS_VOLUME_NAME)
            .ephemeral(
                SecretOperatorVolumeSourceBuilder::new(
                    tls_secret_class.clone(),
                    // We only need the public CA certificate to verify the OPA server.
                    SecretClassVolumeProvisionParts::Public,
                )
                .build()
                .context(TlsCertSecretClassVolumeBuildSnafu)?,
            )
            .build();

        pod_builder
            .add_volume(opa_tls_volume)
            .context(AddVolumeSnafu)?;
    }

    let db_type = &cluster.cluster_config.db_type;
    let start_command = if resolved_product_image.product_version.starts_with("3.") {
        // The schematool version in 3.1.x does *not* support the `-initOrUpgradeSchema` flag yet, so we can not use that.
        // As we *only* support HMS 3.1.x (or newer) since SDP release 23.11, we can safely assume we are always coming
        // from an existing 3.1.x installation. There is no need to upgrade the schema, we can just check if the schema
        // is already there and create it if it isn't.
        // The script `bin/start-metastore` is buggy (e.g. around version upgrades), but it's sufficient for that job :)
        //
        // TODO: Once we drop support for HMS 3.1.x we can remove this condition and very likely get rid of the
        // "bin/start-metastore" script.
        format!(
            "bin/start-metastore --config {STACKABLE_CONFIG_DIR} --db-type {db_type} --hive-bin-dir bin &"
        )
    } else {
        // schematool versions 4.0.x (and above) support the `-initOrUpgradeSchema`, which is exactly what we need :)
        // Some docs for the schemaTool can be found here: https://cwiki.apache.org/confluence/pages/viewpage.action?pageId=34835119
        formatdoc! {"
            bin/base --config \"{STACKABLE_CONFIG_DIR}\" --service schemaTool -dbType \"{db_type}\" -initOrUpgradeSchema
            bin/base --config \"{STACKABLE_CONFIG_DIR}\" --service metastore &
        "}
    };

    // If the Iceberg REST catalog is enabled, we probe it rather than Thrift:
    // - HMS binds the Thrift socket before it starts the REST catalog, so an open REST port also
    //   means that Thrift is listening (or bound to the loopback interface if disabled, see
    //   `hive_site.rs`, where the kubelet can not reach it anyway).
    // - If the REST catalog fails to initialize (e.g. its authentication), HMS logs an error and
    //   keeps running with Thrift only (see `HiveMetaStore.createCatalogServlet`). Probing Thrift
    //   would report such a Pod as ready.
    // - HMS only tries to start the REST catalog once on startup, so it can only recover by a
    //   restart. Hence the liveness probe checks the REST port as well. Restarting also takes Thrift
    //   down, but it is unavailable anyway, as the Pod is not ready.
    //
    // The REST catalog embedded in HMS has no health endpoint (only the standalone REST catalog
    // server has Spring Boot actuator endpoints). Every request to `/iceberg/*` without a bearer
    // token is rejected with a 401 when authentication is enabled, which an HTTP probe treats as a
    // failure, so we use a TCP probe. The port is only opened if the catalog is served.
    let probe_port_name = if cluster.cluster_config.iceberg_rest_catalog_enabled {
        ICEBERG_REST_CATALOG_PORT_NAME
    } else {
        HIVE_PORT_NAME
    };
    for (port_name, port) in cluster.cluster_config.api_ports() {
        container_builder.add_container_port(port_name, port.into());
    }

    let container_builder = container_builder
        .image_from_product_image(resolved_product_image)
        .command(vec![
            "/bin/bash".to_string(),
            "-x".to_string(),
            "-euo".to_string(),
            "pipefail".to_string(),
            "-c".to_string(),
        ])
        .args(build_container_command_args(
            cluster,
            formatdoc! {"
            {kerberos_container_start_commands}

            {COMMON_BASH_TRAP_FUNCTIONS}
            {manage_vector_shutdown_file_command}
            prepare_signal_handlers
            mkdir --parents \"${file_log_directory}\" || true
            {containerdebug_command}
            {start_command}
            wait_for_termination $!
            ",
                kerberos_container_start_commands = kerberos_container_start_commands(cluster),
                manage_vector_shutdown_file_command =
                    manage_vector_shutdown_file_command(STACKABLE_LOG_DIR),
                file_log_directory = FILE_LOG_DIRECTORY.as_ref(),
                containerdebug_command = merged_config
                    .containerdebug
                    .background_command(STACKABLE_LOG_DIR)
                    .unwrap_or_default(),
            },
            s3_connection,
            hive_opa_config,
        ))
        .add_volume_mount(&*STACKABLE_CONFIG_DIR_NAME, STACKABLE_CONFIG_DIR)
        .expect("The mount paths are statically defined and there should be no duplicates.")
        .add_volume_mount(
            &*STACKABLE_CONFIG_MOUNT_DIR_NAME,
            STACKABLE_CONFIG_MOUNT_DIR,
        )
        .expect("The mount paths are statically defined and there should be no duplicates.")
        .add_volume_mount(&*STACKABLE_LOG_DIR_NAME, STACKABLE_LOG_DIR)
        .expect("The mount paths are statically defined and there should be no duplicates.")
        .add_volume_mount(
            &*STACKABLE_LOG_CONFIG_MOUNT_DIR_NAME,
            STACKABLE_LOG_CONFIG_MOUNT_DIR,
        )
        .expect("The mount paths are statically defined and there should be no duplicates.")
        .add_container_port(METRICS_PORT_NAME, METRICS_PORT.into())
        .resources(merged_config.resources.clone().into())
        .readiness_probe(Probe {
            initial_delay_seconds: Some(10),
            period_seconds: Some(10),
            failure_threshold: Some(5),
            tcp_socket: Some(TCPSocketAction {
                port: IntOrString::String(probe_port_name.to_string()),
                ..TCPSocketAction::default()
            }),
            ..Probe::default()
        })
        .liveness_probe(Probe {
            initial_delay_seconds: Some(30),
            period_seconds: Some(10),
            tcp_socket: Some(TCPSocketAction {
                port: IntOrString::String(probe_port_name.to_string()),
                ..TCPSocketAction::default()
            }),
            ..Probe::default()
        });

    // TODO: refactor this when CRD versioning is in place
    // Warn if the capacity field has been set to anything other than 0Mi
    if let Some(Quantity(capacity)) = merged_config.resources.storage.data.capacity.as_ref()
        && capacity != &"0Mi".to_string()
    {
        tracing::warn!(
            "The 'storage' CRD property is set to [{capacity}]. This field is not used and will be removed in a future release."
        );
    }

    let recommended_object_labels =
        recommended_labels_for_role_group_resources(cluster, hive_role, role_group_name);
    // The PVC template is immutable once deployed, so its labels must stay stable.
    let unversioned_recommended_labels = recommended_labels_for_unversioned_role_group_resources(
        cluster,
        hive_role,
        role_group_name,
    );

    let metadata = ObjectMetaBuilder::new()
        .with_labels(recommended_object_labels.clone())
        .build();

    let listener_name = role_listener_name(&cluster.name, hive_role);
    let pvc = listener_operator_volume_source_builder_build_pvc(
        &ListenerReference::Listener(listener_name),
        &unversioned_recommended_labels,
        &LISTENER_PVC_NAME,
    );

    container_builder
        .add_volume_mount(&*LISTENER_PVC_NAME, LISTENER_VOLUME_DIR)
        .expect("The mount paths are statically defined and there should be no duplicates.");

    pod_builder
        .metadata(metadata)
        .image_pull_secrets_from_product_image(resolved_product_image)
        .add_volume(Volume {
            name: STACKABLE_CONFIG_DIR_NAME.to_string(),
            empty_dir: Some(EmptyDirVolumeSource {
                medium: None,
                size_limit: Some(Quantity("10Mi".to_string())),
            }),
            ..Volume::default()
        })
        .context(AddVolumeSnafu)?
        .add_volume(stackable_operator::k8s_openapi::api::core::v1::Volume {
            name: STACKABLE_CONFIG_MOUNT_DIR_NAME.to_string(),
            config_map: Some(ConfigMapVolumeSource {
                name: resource_names.role_group_config_map().to_string(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .context(AddVolumeSnafu)?
        .add_empty_dir_volume(
            &*STACKABLE_LOG_DIR_NAME,
            // Only the Hive log files are budgeted. The `containerdebug` files in this
            // volume are rotated by time, not by size, so they have no budget; raising
            // `FILE_LOG_LEVEL` via `envOverrides` can therefore evict the Pod.
            Some(product_logging::framework::calculate_log_volume_size_limit(
                &[MAX_HIVE_LOG_FILES_SIZE],
            )),
        )
        .context(AddVolumeSnafu)?
        .affinity(&merged_config.affinity)
        .service_account_name(
            cluster
                .cluster_resource_names()
                .service_account_name()
                .to_string(),
        )
        .security_context(
            PodSecurityContextBuilder::with_stackable_defaults()
                .fs_group(1000)
                .build(),
        );

    // The Hive container's log config ConfigMap: either the operator-generated one (the rolegroup
    // ConfigMap, which carries the automatic `log4j2.properties`) or a user-provided custom
    // ConfigMap. This branches on the *validated* logging choice (see `ValidatedLogging`).
    let log_config_volume_config_map = match &rg.config.logging.hive_container {
        ValidatedContainerLogConfigChoice::Custom(config_map_name) => config_map_name.to_string(),
        ValidatedContainerLogConfigChoice::Automatic(_) => {
            resource_names.role_group_config_map().to_string()
        }
    };
    pod_builder
        .add_volume(Volume {
            name: STACKABLE_LOG_CONFIG_MOUNT_DIR_NAME.to_string(),
            config_map: Some(ConfigMapVolumeSource {
                name: log_config_volume_config_map,
                ..ConfigMapVolumeSource::default()
            }),
            ..Volume::default()
        })
        .context(AddVolumeSnafu)?;

    add_graceful_shutdown_config(merged_config, &mut pod_builder).context(GracefulShutdownSnafu)?;

    if cluster.has_thrift_kerberos_enabled() {
        add_kerberos_pod_config(cluster, hive_role, container_builder, &mut pod_builder)
            .context(AddKerberosConfigSnafu)?;
    }

    // S3 volumes and mounts last: their names and mount paths come from the user's SecretClasses,
    // so they can collide with the operator-managed ones above. Adding them after every
    // operator-managed mount keeps the mount expects above safe from user-derived duplicates.
    if let Some(s3) = s3_connection {
        s3.add_volumes_and_mounts(&mut pod_builder, vec![&mut *container_builder])
            .context(ConfigureS3ConnectionSnafu)?;

        if s3.tls.uses_tls() && !s3.tls.uses_tls_verification() {
            S3TlsNoVerificationNotSupportedSnafu.fail()?;
        }
    }

    // this is the main container
    pod_builder.add_container(container_builder.build());

    // N.B. the vector container should *follow* the hive container so that the hive one is the
    // default, is started first and can provide any dependencies that vector expects
    if let Some(vector_log_config) = &rg.config.logging.vector_container {
        pod_builder.add_container(vector_container(
            Container::Vector.name(),
            resolved_product_image,
            vector_log_config,
            &resource_names,
            &VECTOR_LOG_CONFIG_VOLUME_NAME,
            &VECTOR_LOG_VOLUME_NAME,
            EnvVarSet::new(),
        ));
    }

    let mut pod_template = pod_builder.build_template();
    // Pod overrides were already merged (role <- role group) during validation.
    pod_template.merge_from(rg.pod_overrides.clone());

    Ok(StatefulSet {
        metadata: object_meta(
            cluster,
            resource_names.stateful_set_name().to_string(),
            recommended_object_labels,
        )
        .with_label(RESTART_CONTROLLER_ENABLED_LABEL.to_owned())
        .build(),
        spec: Some(StatefulSetSpec {
            pod_management_policy: Some("Parallel".to_string()),
            // `None` (no replica count specified) leaves `.spec.replicas` unset so a
            // HorizontalPodAutoscaler can manage it.
            replicas: rg.replicas.map(i32::from),
            selector: LabelSelector {
                match_labels: Some(role_group_selector(cluster, hive_role, role_group_name).into()),
                ..LabelSelector::default()
            },
            service_name: Some(resource_names.headless_service_name().to_string()),
            template: pod_template,
            volume_claim_templates: Some(vec![pvc]),
            ..StatefulSetSpec::default()
        }),
        status: None,
    })
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use rstest::rstest;
    use stackable_operator::{
        crd::containerdebug::ValidatedContainerdebugConfig, shared::time::Duration,
    };

    use super::*;
    use crate::{
        controller::test_support::{DERBY_YAML, minimal_hive, validated_cluster},
        crd::HiveRole,
    };

    #[test]
    fn test_constants() {
        // Test that dereferencing the constants does not panic.
        let _ = *LISTENER_PVC_NAME;
        let _ = *VECTOR_LOG_CONFIG_VOLUME_NAME;
        let _ = *VECTOR_LOG_VOLUME_NAME;
        let _ = *HDFS_DISCOVERY_VOLUME_NAME;
        let _ = *HADOOP_HEAPSIZE;
        let _ = *HADOOP_OPTS;
        let _ = *FILE_LOG_DIRECTORY;
        let _ = *FILE_LOG_MAX_FILES;
        let _ = *FILE_LOG_ROTATION_PERIOD;
    }

    /// [`DERBY_YAML`] with the operator-set `FILE_LOG_DIRECTORY` overridden on the
    /// metastore.
    const OVERRIDE_DERBY_YAML: &str = r#"
        apiVersion: hive.stackable.tech/v1alpha2
        kind: HiveCluster
        metadata:
          name: simple-hive
          namespace: default
          uid: 12345678-1234-1234-1234-123456789012
        spec:
          image:
            productVersion: "4.0.0"
          clusterConfig:
            metadataDatabase:
              derby: {}
            warehouseDir: s3a://my-bucket/warehouse/
          metastore:
            envOverrides:
              FILE_LOG_DIRECTORY: /debug-override
            roleGroups:
              default:
                replicas: 1
        "#;

    /// [`DERBY_YAML`] with Kerberos enabled.
    const KERBEROS_DERBY_YAML: &str = r#"
        apiVersion: hive.stackable.tech/v1alpha2
        kind: HiveCluster
        metadata:
          name: simple-hive
          namespace: default
          uid: 12345678-1234-1234-1234-123456789012
        spec:
          image:
            productVersion: "4.0.0"
          clusterConfig:
            thriftApi:
              authentication:
                kerberos:
                  secretClass: kerberos
            metadataDatabase:
              derby: {}
            warehouseDir: s3a://my-bucket/warehouse/
          metastore:
            roleGroups:
              default:
                replicas: 1
        "#;

    /// [`KERBEROS_DERBY_YAML`] with the operator-set `KRB5_CONFIG` overridden on the metastore.
    const KERBEROS_OVERRIDE_DERBY_YAML: &str = r#"
        apiVersion: hive.stackable.tech/v1alpha2
        kind: HiveCluster
        metadata:
          name: simple-hive
          namespace: default
          uid: 12345678-1234-1234-1234-123456789012
        spec:
          image:
            productVersion: "4.0.0"
          clusterConfig:
            thriftApi:
              authentication:
                kerberos:
                  secretClass: kerberos
            metadataDatabase:
              derby: {}
            warehouseDir: s3a://my-bucket/warehouse/
          metastore:
            envOverrides:
              KRB5_CONFIG: /custom/krb5.conf
            roleGroups:
              default:
                replicas: 1
        "#;

    /// The name/value pairs of the given env var in the hive container of the metastore `default`
    /// role group built from `yaml`.
    fn env_var_values(yaml: &str, env_var_name: &str) -> Vec<(String, String)> {
        let hive = minimal_hive(yaml);
        let cluster = validated_cluster(&hive);
        let role_group_name = RoleGroupName::from_str("default").expect("valid role group name");
        let rg = &cluster.role_group_configs[&HiveRole::MetaStore][&role_group_name];

        let stateful_set = build_metastore_rolegroup_statefulset(
            &HiveRole::MetaStore,
            &cluster,
            &role_group_name,
            rg,
        )
        .expect("the StatefulSet builds");

        stateful_set
            .spec
            .expect("the StatefulSet has a spec")
            .template
            .spec
            .expect("the pod template has a spec")
            .containers
            .into_iter()
            .find(|container| container.name == Container::Hive.name().to_string())
            .expect("the hive container exists")
            .env
            .expect("the hive container has env vars")
            .into_iter()
            .filter(|env_var| env_var.name == env_var_name)
            .map(|env_var| (env_var.name, env_var.value.unwrap_or_default()))
            .collect()
    }

    /// The user-supplied `envOverrides` must be merged in after all operator-set environment
    /// variables, so that an override replaces the operator's value instead of producing a
    /// duplicated entry whose precedence depended on Kubernetes' duplicate-name handling.
    /// `FILE_LOG_DIRECTORY` is used as the example here because it is set
    /// unconditionally by the operator.
    #[test]
    fn env_overrides_override_operator_set_env_vars() {
        // Without an override, the operator's value is set (exactly once).
        assert_eq!(
            env_var_values(DERBY_YAML, "FILE_LOG_DIRECTORY"),
            [(
                "FILE_LOG_DIRECTORY".to_string(),
                format!("{STACKABLE_LOG_DIR}/containerdebug")
            )]
        );

        // An override replaces it; exact comparison so a duplicate entry (operator value
        // alongside the override) fails too.
        assert_eq!(
            env_var_values(OVERRIDE_DERBY_YAML, "FILE_LOG_DIRECTORY"),
            [(
                "FILE_LOG_DIRECTORY".to_string(),
                "/debug-override".to_string()
            )]
        );
    }

    /// With Kerberos enabled, the operator sets `KRB5_CONFIG` — as part of the merged env set, so
    /// an `envOverrides` entry replaces it (previously it was appended to the container after the
    /// overrides and could not be overridden).
    #[test]
    fn env_overrides_override_kerberos_env_vars() {
        // Without an override, the operator's value is set (exactly once).
        assert_eq!(
            env_var_values(KERBEROS_DERBY_YAML, "KRB5_CONFIG"),
            [(
                "KRB5_CONFIG".to_string(),
                "/stackable/kerberos/krb5.conf".to_string()
            )]
        );

        // An override replaces it; exact comparison so a duplicate entry fails too.
        assert_eq!(
            env_var_values(KERBEROS_OVERRIDE_DERBY_YAML, "KRB5_CONFIG"),
            [("KRB5_CONFIG".to_string(), "/custom/krb5.conf".to_string())]
        );
    }

    /// The hive container starts `containerdebug` from the role group's validated config. The
    /// command itself is owned (and tested) by operator-rs, so only the wiring is checked here.
    #[rstest]
    #[case::enabled(ValidatedContainerdebugConfig::Enabled {
        interval: Duration::from_minutes_unchecked(10)
    })]
    #[case::disabled(ValidatedContainerdebugConfig::Disabled)]
    fn hive_container_starts_containerdebug_from_config(
        #[case] containerdebug: ValidatedContainerdebugConfig,
    ) {
        let expected = containerdebug.background_command(STACKABLE_LOG_DIR);
        let hive = minimal_hive(DERBY_YAML);
        let cluster = validated_cluster(&hive);
        let role_group_name = RoleGroupName::from_str("default").expect("valid role group name");
        let mut rg = cluster.role_group_configs[&HiveRole::MetaStore][&role_group_name].clone();
        rg.config.containerdebug = containerdebug;

        let stateful_set = build_metastore_rolegroup_statefulset(
            &HiveRole::MetaStore,
            &cluster,
            &role_group_name,
            &rg,
        )
        .expect("the StatefulSet builds");

        let args = stateful_set
            .spec
            .expect("the StatefulSet has a spec")
            .template
            .spec
            .expect("the pod template has a spec")
            .containers
            .into_iter()
            .find(|container| container.name == Container::Hive.name().to_string())
            .expect("the hive container exists")
            .args
            .expect("the hive container has args")
            .join("\n");
        assert_eq!(
            args.lines()
                .map(str::trim)
                .find(|line| line.starts_with("containerdebug ")),
            expected.as_deref(),
            "args: {args}"
        );
    }
}
