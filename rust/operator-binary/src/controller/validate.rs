use std::{collections::BTreeMap, str::FromStr};

use snafu::{OptionExt, ResultExt, Snafu, ensure};
use stackable_operator::{
    commons::product_image_selection,
    config::fragment,
    crd::containerdebug,
    product_logging::spec::Logging,
    role_utils::GenericRoleConfig,
    v2::{
        controller_utils::{get_cluster_name, get_namespace, get_uid},
        product_logging::framework::{
            ValidatedContainerLogConfigChoice, VectorContainerLogConfig,
            validate_logging_configuration_for_container,
        },
        role_utils::{JavaCommonConfig, with_validated_config},
        types::kubernetes::ConfigMapName,
    },
};
use url::Url;

use crate::{
    controller::{
        HiveRoleGroupConfig, RoleGroupName, ValidatedCluster, ValidatedClusterConfig,
        ValidatedMetaStoreConfig, ValidatedRoleConfig, dereference::DereferencedObjects,
    },
    crd::{
        HiveRole,
        databases::{MetadataDatabaseConnection, derby_driver_class},
        security::IcebergRestCatalogAuthenticationConfig,
        v1alpha2::{self, HiveMetastoreRoleConfig, MetaStoreConfig},
    },
};

pub const CONTAINER_IMAGE_BASE_NAME: &str = "hive";

#[derive(Snafu, Debug)]
pub enum Error {
    #[snafu(display("failed to resolve product image"))]
    ResolveProductImage {
        source: product_image_selection::Error,
    },

    #[snafu(display("failed to resolve cluster name"))]
    ResolveClusterName {
        source: stackable_operator::v2::controller_utils::Error,
    },

    #[snafu(display("failed to resolve namespace"))]
    ResolveNamespace {
        source: stackable_operator::v2::controller_utils::Error,
    },

    #[snafu(display("failed to resolve uid"))]
    ResolveUid {
        source: stackable_operator::v2::controller_utils::Error,
    },

    #[snafu(display("invalid role group name {role_group}"))]
    ParseRoleGroupName {
        source: stackable_operator::v2::macros::attributed_string_type::Error,
        role_group: String,
    },

    #[snafu(display("failed to validate the config for role group {role_group}"))]
    ValidateConfig {
        source: fragment::ValidationError,
        role_group: RoleGroupName,
    },

    #[snafu(display("invalid containerdebug configuration for role group {role_group}"))]
    InvalidContainerdebugConfig {
        source: containerdebug::Error,
        role_group: RoleGroupName,
    },

    #[snafu(display("invalid metadata database connection"))]
    InvalidMetadataDatabaseConnection {
        source: stackable_operator::database_connections::Error,
    },

    #[snafu(display("failed to validate logging configuration"))]
    ValidateLoggingConfig {
        source: stackable_operator::v2::product_logging::framework::Error,
    },

    #[snafu(display(
        "the Vector aggregator discovery ConfigMap name is required when the Vector agent is enabled"
    ))]
    MissingVectorAggregatorConfigMapName,

    #[snafu(display(
        "the Thrift API and Iceberg REST catalog are both disabled, please enable {}",
        if *iceberg_rest_catalog_supported {
            "at least one"
        } else {
            "the Thrift API (the Iceberg REST catalog requires Hive 4.2.0 or newer)"
        }
    ))]
    ThriftAndRestDisabled {
        iceberg_rest_catalog_supported: bool,
    },

    #[snafu(display(
        "the Iceberg REST catalog requires Hive 4.2.0 or newer, but {product_version:?} is used"
    ))]
    IcebergRestCatalogUnsupportedProductVersion { product_version: String },

    #[snafu(display(
        "the JWKS URL {jwks_url} must not contain commas, as Hive splits the setting on commas"
    ))]
    JwksUrlContainsComma { jwks_url: Url },

    #[snafu(display(
        "the Iceberg REST catalog requires authentication when OPA authorization is configured, \
        as Hive otherwise runs every REST request as the metastore's own user, which OPA then \
        authorizes instead of the client"
    ))]
    IcebergRestCatalogWithoutAuthenticationWithOpa,
}

/// Validated logging configuration for the Hive metastore and (optional) Vector container.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidatedLogging {
    pub hive_container: ValidatedContainerLogConfigChoice,
    pub vector_container: Option<VectorContainerLogConfig>,
    pub enable_vector_agent: bool,
}

/// Validates the logging configuration for the Hive (and optional Vector) container.
///
/// `vector_aggregator_config_map_name` is the discovery ConfigMap name of the Vector aggregator;
/// it is required (and validated) only when the Vector agent is enabled.
fn validate_logging(
    logging: &Logging<crate::crd::Container>,
    vector_aggregator_config_map_name: &Option<ConfigMapName>,
) -> Result<ValidatedLogging, Error> {
    use crate::crd::Container;

    let hive_container = validate_logging_configuration_for_container(logging, &Container::Hive)
        .context(ValidateLoggingConfigSnafu)?;

    let vector_container = if logging.enable_vector_agent {
        let vector_aggregator_config_map_name = vector_aggregator_config_map_name
            .clone()
            .context(MissingVectorAggregatorConfigMapNameSnafu)?;
        Some(VectorContainerLogConfig {
            log_config: validate_logging_configuration_for_container(logging, &Container::Vector)
                .context(ValidateLoggingConfigSnafu)?,
            vector_aggregator_config_map_name,
        })
    } else {
        None
    };

    Ok(ValidatedLogging {
        hive_container,
        vector_container,
        enable_vector_agent: logging.enable_vector_agent,
    })
}

pub fn validate_cluster(
    hive: &v1alpha2::HiveCluster,
    image_repository: &str,
    dereferenced_objects: DereferencedObjects,
) -> Result<ValidatedCluster, Error> {
    let name = get_cluster_name(hive).context(ResolveClusterNameSnafu)?;
    let namespace = get_namespace(hive).context(ResolveNamespaceSnafu)?;
    let uid = get_uid(hive).context(ResolveUidSnafu)?;

    let image = hive
        .spec
        .image
        .resolve(
            CONTAINER_IMAGE_BASE_NAME,
            image_repository,
            &crate::built_info::PKG_VERSION_SEMVER,
        )
        .context(ResolveProductImageSnafu)?;

    let hive_role = HiveRole::MetaStore;
    let role = &hive.spec.metastore;

    let HiveMetastoreRoleConfig {
        common: GenericRoleConfig {
            pod_disruption_budget: pdb,
        },
        listener_class,
    } = hive.role_config(&hive_role);
    let role_config = ValidatedRoleConfig {
        pdb: pdb.clone(),
        listener_class: listener_class.clone(),
    };

    let default_config =
        MetaStoreConfig::default_config(name.as_ref(), &hive_role, hive.get_opa_config());

    // The Vector aggregator discovery ConfigMap name. It is only required when the Vector agent is
    // enabled for a role group; validity is already enforced by the `ConfigMapName` type on the CRD.
    let vector_aggregator_config_map_name = hive
        .spec
        .cluster_config
        .vector_aggregator_config_map_name
        .clone();

    let mut groups: BTreeMap<RoleGroupName, HiveRoleGroupConfig> = BTreeMap::new();
    for (rg_name, rg) in &role.role_groups {
        let role_group_name =
            RoleGroupName::from_str(rg_name).with_context(|_| ParseRoleGroupNameSnafu {
                role_group: rg_name.clone(),
            })?;
        let validated_rg = validate_role_group_config(
            &role_group_name,
            rg,
            role,
            &default_config,
            &vector_aggregator_config_map_name,
        )?;
        groups.insert(role_group_name, validated_rg);
    }

    let role_group_configs = BTreeMap::from([(hive_role, groups)]);

    let metadata_database_connection_details = hive
        .spec
        .cluster_config
        .metadata_database
        .jdbc_connection_details("METADATA")
        .context(InvalidMetadataDatabaseConnectionSnafu)?;

    // The Derby driver class needs special handling per product version.
    let connection_driver = match &hive.spec.cluster_config.metadata_database {
        MetadataDatabaseConnection::Derby(_) => {
            derby_driver_class(&image.product_version).to_owned()
        }
        _ => metadata_database_connection_details.driver.clone(),
    };

    // The database type passed to Hive via the `--db-type` CLI argument.
    let db_type = hive
        .spec
        .cluster_config
        .metadata_database
        .as_hive_db_type()
        .to_owned();

    let hdfs = hive.spec.cluster_config.hdfs.clone();
    let thrift_api_enabled = hive.spec.cluster_config.thrift_api.enabled;
    let iceberg_rest_catalog_enabled = hive.spec.cluster_config.iceberg_rest_catalog.enabled;
    let thrift_kerberos_secret_class = hive.thrift_kerberos_secret_class();
    let iceberg_rest_catalog_authentication = hive
        .spec
        .cluster_config
        .iceberg_rest_catalog
        .authentication
        .clone();

    // The Iceberg REST catalog is available since Hive 4.1.0, but only works since 4.2.0.
    let product_version = &image.product_version;
    // To be future-proof, this checks that it's neither 3.x, 4.0.x nor 4.1.x.
    // 4.2.x and higher (including e.g. 5.x) work fine.
    let iceberg_rest_catalog_supported = !(product_version.starts_with("3.")
        || product_version.starts_with("4.0.")
        || product_version.starts_with("4.1."));

    ensure!(
        thrift_api_enabled || iceberg_rest_catalog_enabled,
        ThriftAndRestDisabledSnafu {
            iceberg_rest_catalog_supported
        }
    );
    ensure!(
        !iceberg_rest_catalog_enabled || iceberg_rest_catalog_supported,
        IcebergRestCatalogUnsupportedProductVersionSnafu { product_version }
    );
    if let Some(IcebergRestCatalogAuthenticationConfig::Jwt(jwt)) =
        &iceberg_rest_catalog_authentication
    {
        for jwks_url in &jwt.jwks_urls {
            ensure!(
                !jwks_url.as_str().contains(','),
                JwksUrlContainsCommaSnafu {
                    jwks_url: jwks_url.clone()
                }
            );
        }
    }
    ensure!(
        !(iceberg_rest_catalog_enabled
            && iceberg_rest_catalog_authentication.is_none()
            && hive.get_opa_config().is_some()),
        IcebergRestCatalogWithoutAuthenticationWithOpaSnafu
    );

    if iceberg_rest_catalog_enabled && hive.spec.cluster_config.warehouse_external_dir.is_none() {
        tracing::warn!(
            "The Iceberg REST catalog is enabled, but clusterConfig.warehouseExternalDir is not set. \
            Without it, the REST catalog may fail to create namespaces. \
            Read on our REST catalog usage guide for details."
        );
    }

    if iceberg_rest_catalog_enabled && iceberg_rest_catalog_authentication.is_none() {
        tracing::warn!(
            "The Iceberg REST catalog is enabled without authentication, so every client that can \
            reach it can read and modify the catalog, regardless of clusterConfig.thriftApi.authentication. \
            Set clusterConfig.icebergRestCatalog.authentication to restrict access."
        );
    }

    // Warn if a warehouse directory is on the local filesystem of the Pod.
    let warehouse_dirs = [
        (
            "warehouseDir",
            Some(&hive.spec.cluster_config.warehouse_dir),
        ),
        (
            "warehouseExternalDir",
            hive.spec.cluster_config.warehouse_external_dir.as_ref(),
        ),
    ];
    let suggested_warehouse_dir = if hdfs.is_some() {
        "hdfs://my-hdfs-cluster/warehouse/"
    } else {
        "s3a://my-bucket/warehouse/"
    };
    for (field, dir) in warehouse_dirs {
        if let Some(dir) = dir
            && is_on_local_filesystem(dir, hdfs.is_some())
        {
            tracing::warn!(
                "clusterConfig.{field} [{dir}] is on the local filesystem of the Hive metastore pod, \
                which is ephemeral: data written there is lost when the pod restarts. \
                Use a full URI such as {suggested_warehouse_dir} instead."
            );
        }
    }

    Ok(ValidatedCluster::new(
        name,
        namespace,
        uid,
        image,
        role_config,
        ValidatedClusterConfig {
            metadata_database_connection_details,
            connection_driver,
            db_type,
            hdfs,
            s3_connection_spec: dereferenced_objects.s3_connection_spec,
            hive_opa_config: dereferenced_objects.hive_opa_config,
            warehouse_dir: hive.spec.cluster_config.warehouse_dir.clone(),
            warehouse_external_dir: hive.spec.cluster_config.warehouse_external_dir.clone(),
            thrift_api_enabled,
            iceberg_rest_catalog_enabled,
            thrift_kerberos_secret_class,
            iceberg_rest_catalog_authentication,
        },
        role_group_configs,
        dereferenced_objects.role_listener,
        dereferenced_objects.existing_discovery_config_map,
    ))
}

/// Whether the given warehouse directory ends up on the (ephemeral) local filesystem of the Pod.
fn is_on_local_filesystem(dir: &str, hdfs_configured: bool) -> bool {
    match Url::parse(dir) {
        Ok(url) => url.scheme() == "file",
        // Without a scheme, Hive resolves the path against the default filesystem, which is only
        // HDFS if an HDFS connection (and thus its `core-site.xml`) is configured.
        Err(url::ParseError::RelativeUrlWithoutBase) => !hdfs_configured,
        Err(_) => false,
    }
}

/// Merges and validates one role group into a [`HiveRoleGroupConfig`].
fn validate_role_group_config(
    role_group_name: &RoleGroupName,
    role_group: &crate::crd::HiveRoleGroupType,
    role: &crate::crd::HiveRoleType,
    default_config: &crate::crd::v1alpha2::MetaStoreConfigFragment,
    vector_aggregator_config_map_name: &Option<ConfigMapName>,
) -> Result<HiveRoleGroupConfig, Error> {
    let merged = with_validated_config::<
        MetaStoreConfig,
        JavaCommonConfig,
        crate::crd::v1alpha2::MetaStoreConfigFragment,
        HiveMetastoreRoleConfig,
        v1alpha2::HiveConfigOverrides,
    >(role_group, role, default_config)
    .with_context(|_| ValidateConfigSnafu {
        role_group: role_group_name.clone(),
    })?;

    let containerdebug = merged
        .config
        .config
        .containerdebug
        .validate()
        .with_context(|_| InvalidContainerdebugConfigSnafu {
            role_group: role_group_name.clone(),
        })?;

    let logging = validate_logging(
        &merged.config.config.logging,
        vector_aggregator_config_map_name,
    )?;

    Ok(HiveRoleGroupConfig {
        replicas: merged.replicas,
        config: ValidatedMetaStoreConfig::from_merged(
            merged.config.config,
            containerdebug,
            logging,
        ),
        config_overrides: merged.config.config_overrides,
        env_overrides: merged.config.env_overrides.into(),
        // Hive does not use CLI overrides; the field is carried through the merge but unused.
        cli_overrides: merged.config.cli_overrides,
        pod_overrides: merged.config.pod_overrides,
        product_specific_common_config: merged.config.product_specific_common_config,
    })
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use stackable_operator::v2::builder::pod::container::EnvVarSet;

    use super::*;
    use crate::controller::test_support::{DERBY_YAML, app_version_label, minimal_hive};

    /// Runs the real validate step over the given fixture YAML, without unwrapping, so error
    /// cases can assert the specific [`Error`] variant.
    fn validate_yaml(yaml: &str) -> Result<ValidatedCluster, Error> {
        validate_cluster(
            &minimal_hive(yaml),
            "oci.example.org",
            DereferencedObjects {
                s3_connection_spec: None,
                hive_opa_config: None,
                role_listener: None,
                existing_discovery_config_map: None,
            },
        )
    }

    /// Unwraps the error of a failed validation ([`ValidatedCluster`] has no `Debug` impl, so
    /// `expect_err` is unavailable).
    fn expect_validate_err(yaml: &str) -> Error {
        match validate_yaml(yaml) {
            Ok(_) => panic!("expected validation to fail"),
            Err(error) => error,
        }
    }

    /// Locks every value the validate step itself derives from the minimal fixture — so a
    /// validation regression fails here, with a validate-shaped message, instead of surfacing as
    /// a confusing build-test failure downstream.
    ///
    /// The merged per-role-group config (resources, affinity, logging defaults, …) is produced by
    /// `with_validated_config` and the config defaults, whose contracts are tested in operator-rs
    /// and the properties tests; only the values this module derives on top are re-asserted here.
    #[test]
    fn validate_ok_derives_expected_values() {
        let cluster = validate_yaml(DERBY_YAML).expect("the minimal fixture validates");

        assert_eq!(cluster.name.to_string(), "simple-hive");
        assert_eq!(cluster.namespace.to_string(), "default");
        assert_eq!(
            cluster.uid.to_string(),
            "12345678-1234-1234-1234-123456789012"
        );
        assert_eq!(
            cluster.image.image,
            format!("oci.example.org/hive:{}", app_version_label("4.0.0"))
        );
        assert_eq!(cluster.image.product_version, "4.0.0");
        assert_eq!(
            cluster.product_version.to_string(),
            app_version_label("4.0.0")
        );

        // The role config falls back to its defaults: PDBs enabled, cluster-internal listener.
        assert!(cluster.role_config.pdb.enabled);
        assert_eq!(cluster.role_config.pdb.max_unavailable, None);
        assert_eq!(
            cluster.role_config.listener_class.to_string(),
            "cluster-internal"
        );

        // The Derby metadata database: embedded driver (per product version), default on-disk
        // location, no credentials.
        let cluster_config = &cluster.cluster_config;
        assert_eq!(
            cluster_config.connection_driver,
            "org.apache.derby.jdbc.EmbeddedDriver"
        );
        assert_eq!(cluster_config.db_type, "derby");
        let details = &cluster_config.metadata_database_connection_details;
        assert_eq!(
            details.connection_url.to_string(),
            "jdbc:derby:/tmp/derby/METADATA/derby.db;create=true"
        );
        assert_eq!(details.username_env, None);
        assert_eq!(details.password_env, None);

        // The minimal fixture configures no HDFS, S3, OPA or Kerberos.
        assert_eq!(cluster_config.hdfs, None);
        assert_eq!(cluster_config.s3_connection_spec, None);
        assert!(cluster_config.hive_opa_config.is_none());
        assert_eq!(cluster_config.thrift_kerberos_secret_class, None);

        // A single metastore role with the single `default` role group.
        assert_eq!(cluster.role_group_configs.len(), 1);
        let role_groups = &cluster.role_group_configs[&HiveRole::MetaStore];
        let role_group_names: Vec<String> = role_groups.keys().map(ToString::to_string).collect();
        assert_eq!(role_group_names, ["default"]);
        let role_group = &role_groups[&RoleGroupName::from_str("default").expect("valid name")];
        assert_eq!(role_group.replicas, Some(1));
        assert_eq!(role_group.env_overrides, EnvVarSet::new());
        assert!(!role_group.config.logging.enable_vector_agent);
        assert_eq!(role_group.config.logging.vector_container, None);
    }

    #[test]
    fn validate_rejects_invalid_role_group_name() {
        // A copy of `DERBY_YAML` whose role-group name violates the RFC 1123 label rules
        // (uppercase and underscore).
        let yaml = r#"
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
            roleGroups:
              Invalid_RG:
                replicas: 1
        "#;

        let error = expect_validate_err(yaml);
        assert!(
            matches!(&error, Error::ParseRoleGroupName { role_group, .. } if role_group == "Invalid_RG"),
            "unexpected error: {error:?}"
        );
    }

    /// Without authentication, Hive runs REST requests as the metastore itself, so OPA would
    /// authorize the metastore instead of the client.
    #[test]
    fn validate_rejects_iceberg_rest_catalog_without_authentication_with_opa() {
        let yaml = r#"
        apiVersion: hive.stackable.tech/v1alpha2
        kind: HiveCluster
        metadata:
          name: simple-hive
          namespace: default
          uid: 12345678-1234-1234-1234-123456789012
        spec:
          image:
            productVersion: "4.2.1"
          clusterConfig:
            metadataDatabase:
              derby: {}
            warehouseDir: s3a://my-bucket/warehouse/
            warehouseExternalDir: s3a://my-bucket/warehouse/external/
            icebergRestCatalog:
              enabled: true
            authorization:
              opa:
                configMapName: opa
          metastore:
            roleGroups:
              default:
                replicas: 1
        "#;

        let error = expect_validate_err(yaml);
        assert!(
            matches!(error, Error::IcebergRestCatalogWithoutAuthenticationWithOpa),
            "unexpected error: {error:?}"
        );
    }

    /// A role `config` that does not mention `containerdebug` still gets the default, so the
    /// `containerdebug` field of the CRD must be optional.
    #[test]
    fn containerdebug_defaults_when_not_configured() {
        use stackable_operator::crd::containerdebug::{
            DEFAULT_INTERVAL, ValidatedContainerdebugConfig,
        };

        let yaml = r#"
        apiVersion: hive.stackable.tech/v1alpha1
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
            config:
              gracefulShutdownTimeout: 1h
            roleGroups:
              default:
                replicas: 1
        "#;

        let cluster = match validate_yaml(yaml) {
            Ok(cluster) => cluster,
            Err(error) => panic!("the cluster is valid, but: {error:?}"),
        };
        let role_group_name = RoleGroupName::from_str("default").expect("valid role group name");

        assert_eq!(
            cluster.role_group_configs[&HiveRole::MetaStore][&role_group_name]
                .config
                .containerdebug,
            ValidatedContainerdebugConfig::Enabled {
                interval: DEFAULT_INTERVAL
            }
        );
    }

    /// An invalid `containerdebug` config fails the validation, naming the role group.
    #[test]
    fn zero_containerdebug_interval_fails_validation() {
        let yaml = r#"
        apiVersion: hive.stackable.tech/v1alpha1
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
            config:
              containerdebug:
                interval: 0s
            roleGroups:
              default:
                replicas: 1
        "#;

        let error = expect_validate_err(yaml);
        let chain: Vec<String> =
            std::iter::successors(Some(&error as &dyn std::error::Error), |error| {
                error.source()
            })
            .map(ToString::to_string)
            .collect();

        assert_eq!(
            chain,
            [
                "invalid containerdebug configuration for role group default",
                "the containerdebug interval must not be zero",
            ]
        );
    }

    #[test]
    fn validate_logging_rejects_invalid_custom_config_map_name() {
        use crate::crd::{
            ConfigMapLogConfig, Container, ContainerLogConfig, ContainerLogConfigChoice,
            CustomContainerLogConfig,
        };

        let logging = Logging {
            enable_vector_agent: false,
            containers: [(
                Container::Hive,
                ContainerLogConfig {
                    choice: Some(ContainerLogConfigChoice::Custom(CustomContainerLogConfig {
                        custom: ConfigMapLogConfig {
                            config_map: "invalid ConfigMap name".to_owned(),
                        },
                    })),
                },
            )]
            .into(),
        };

        assert!(validate_logging(&logging, &None).is_err());
    }

    #[rstest]
    #[case("/stackable/warehouse", false, true)]
    // With HDFS, a path without a scheme is resolved against HDFS (`fs.defaultFS`)
    #[case("/stackable/warehouse", true, false)]
    #[case("file:///stackable/warehouse", false, true)]
    #[case("file:///stackable/warehouse", true, true)]
    #[case("s3a://my-bucket/warehouse/", false, false)]
    #[case("hdfs://my-hdfs/warehouse/", true, false)]
    #[case(
        "abfs://container@account.dfs.core.windows.net/warehouse/",
        false,
        false
    )]
    fn local_warehouse_dirs(
        #[case] dir: &str,
        #[case] hdfs_configured: bool,
        #[case] expected: bool,
    ) {
        assert_eq!(is_on_local_filesystem(dir, hdfs_configured), expected);
    }
}
