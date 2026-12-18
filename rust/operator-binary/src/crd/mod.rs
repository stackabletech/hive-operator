use std::{ops::Deref, str::FromStr};

use databases::MetadataDatabaseConnection;
/// Re-export of the shared product-logging spec data types (test-only).
#[cfg(test)]
pub use product_logging::spec::{
    ConfigMapLogConfig, ContainerLogConfig, ContainerLogConfigChoice, CustomContainerLogConfig,
};
use security::ThriftAuthenticationConfig;
use serde::{Deserialize, Serialize};
use stackable_operator::{
    commons::{
        affinity::StackableAffinity,
        cluster_operation::ClusterOperation,
        opa::OpaConfig,
        product_image_selection::ProductImage,
        resources::{
            CpuLimitsFragment, MemoryLimitsFragment, NoRuntimeLimits, NoRuntimeLimitsFragment,
            PvcConfig, PvcConfigFragment, Resources, ResourcesFragment,
        },
    },
    config::{fragment::Fragment, merge::Merge},
    constant,
    crd::{
        containerdebug::{default_containerdebug_config, v1alpha1::ContainerdebugConfig},
        s3,
    },
    deep_merger::ObjectOverrides,
    k8s_openapi::apimachinery::pkg::api::resource::Quantity,
    kube::CustomResource,
    product_logging::{self, spec::Logging},
    role_utils::GenericRoleConfig,
    schemars::{self, JsonSchema},
    shared::time::Duration,
    status::condition::{ClusterCondition, HasStatusCondition},
    v2::{
        config_overrides::KeyValueConfigOverrides,
        role_utils::{JavaCommonConfig, Role, RoleGroup},
        types::{
            common::Port,
            kubernetes::{
                ConfigMapName, ContainerName, ListenerClassName, SecretClassName, VolumeName,
            },
            operator::RoleName,
        },
    },
    versioned::versioned,
};
use strum::{Display, EnumIter};

use crate::crd::{affinity::get_affinity, security::IcebergRestCatalogAuthenticationConfig};

pub mod affinity;
mod conversions;
pub mod databases;
pub mod security;

pub const FIELD_MANAGER: &str = "hive-operator";
pub const APP_NAME: &str = "hive";

// Directory mount paths
pub const STACKABLE_CONFIG_DIR: &str = "/stackable/config";
pub const STACKABLE_CONFIG_MOUNT_DIR: &str = "/stackable/mount/config";
pub const STACKABLE_LOG_CONFIG_MOUNT_DIR: &str = "/stackable/mount/log-config";

// Volume names for the directories above
constant!(pub STACKABLE_CONFIG_DIR_NAME: VolumeName = "config");
constant!(pub STACKABLE_CONFIG_MOUNT_DIR_NAME: VolumeName = "config-mount");
constant!(pub STACKABLE_LOG_DIR_NAME: VolumeName = "log");
constant!(pub STACKABLE_LOG_CONFIG_MOUNT_DIR_NAME: VolumeName = "log-config-mount");

// Default ports
pub const HIVE_PORT_NAME: &str = "hive";
pub const HIVE_PORT: Port = Port(9083);
pub const ICEBERG_REST_CATALOG_PORT_NAME: &str = "iceberg-rest";
pub const ICEBERG_REST_CATALOG_PORT: Port = Port(9001);
pub const METRICS_PORT_NAME: &str = "metrics";
pub const METRICS_PORT: Port = Port(9084);

// Certificates and trust stores
pub const STACKABLE_TRUST_STORE: &str = "/stackable/truststore.p12";
pub const STACKABLE_TRUST_STORE_PASSWORD: &str = "changeit";

// Listener defaults
constant!(pub DEFAULT_LISTENER_CLASS: ListenerClassName = "cluster-internal");

/// Serde default for `listenerClass`. Kept as a function because `#[serde(default = "...")]`
/// requires a function path.
pub fn metastore_default_listener_class() -> ListenerClassName {
    DEFAULT_LISTENER_CLASS.clone()
}

const DEFAULT_METASTORE_GRACEFUL_SHUTDOWN_TIMEOUT: Duration = Duration::from_minutes_unchecked(5);

constant!(METASTORE_ROLE_NAME: RoleName = "metastore");

pub type HiveRoleType = Role<
    v1alpha2::MetaStoreConfigFragment,
    v1alpha2::HiveConfigOverrides,
    v1alpha2::HiveMetastoreRoleConfig,
    JavaCommonConfig,
>;

pub type HiveRoleGroupType =
    RoleGroup<v1alpha2::MetaStoreConfigFragment, JavaCommonConfig, v1alpha2::HiveConfigOverrides>;

#[versioned(
    // The From impls between v1alpha1 and v1alpha2 are hand-written in `conversions.rs`
    version(name = "v1alpha1", skip(from)),
    version(name = "v1alpha2"),
    options(k8s(experimental_conversion_tracking)),
    crates(
        kube_core = "stackable_operator::kube::core",
        kube_client = "stackable_operator::kube::client",
        k8s_openapi = "stackable_operator::k8s_openapi",
        schemars = "stackable_operator::schemars",
        versioned = "stackable_operator::versioned"
    )
)]
pub mod versioned {
    /// A Hive cluster stacklet. This resource is managed by the Stackable operator for Apache Hive.
    /// Find more information on how to use it and the resources that the operator generates in the
    /// [operator documentation](DOCS_BASE_URL_PLACEHOLDER/hive/).
    #[versioned(crd(
        doc = "A Hive cluster stacklet. This resource is managed by the Stackable operator for Apache Hive.",
        group = "hive.stackable.tech",
        plural = "hiveclusters",
        shortname = "hive",
        status = "HiveClusterStatus",
        namespaced
    ))]
    #[derive(Clone, CustomResource, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct HiveClusterSpec {
        /// Hive metastore settings that affect all roles and role groups.
        /// The settings in the `clusterConfig` are cluster wide settings that do not need to be configurable at role or role group level.
        #[versioned(nested)]
        pub cluster_config: HiveClusterConfig,

        // no doc - docs in ClusterOperation struct.
        #[serde(default)]
        pub cluster_operation: ClusterOperation,

        // no doc - docs in ObjectOverrides struct.
        #[serde(default)]
        pub object_overrides: ObjectOverrides,

        // no doc - docs in ProductImage struct.
        pub image: ProductImage,

        // no doc - docs in Role struct.
        pub metastore: Role<
            MetaStoreConfigFragment,
            HiveConfigOverrides,
            HiveMetastoreRoleConfig,
            JavaCommonConfig,
        >,
    }

    // TODO: move generic version to op-rs?
    #[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct HiveMetastoreRoleConfig {
        #[serde(flatten)]
        pub common: GenericRoleConfig,

        /// This field controls which [ListenerClass](DOCS_BASE_URL_PLACEHOLDER/listener-operator/listenerclass.html) is used to expose the metastore.
        #[serde(default = "metastore_default_listener_class")]
        pub listener_class: ListenerClassName,
    }

    #[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct HiveClusterConfig {
        /// Settings related to user [authentication](DOCS_BASE_URL_PLACEHOLDER/hive/usage-guide/security).
        ///
        /// Moved to `.spec.clusterConfig.thriftApi.authentication` in v1alpha2.
        #[versioned(removed(in = "v1alpha2"))]
        pub authentication: Option<ThriftAuthenticationConfig>,

        /// Authorization options for Hive.
        /// Learn more in the [Hive authorization usage guide](DOCS_BASE_URL_PLACEHOLDER/hive/usage-guide/security#authorization).
        pub authorization: Option<security::AuthorizationConfig>,

        /// Configure the database where the Hive metastore stores all it's internal metadata, such
        /// as schema and tables.
        pub metadata_database: MetadataDatabaseConnection,

        /// Expose the Hive metastore Thrift API (enabled by default).
        #[versioned(added(in = "v1alpha2"))]
        #[serde(default)]
        pub thrift_api: ThriftApiConfig,

        /// Experimental support for starting an Iceberg REST catalog server (disabled by default).
        #[versioned(added(in = "v1alpha2"))]
        #[serde(default)]
        pub iceberg_rest_catalog: IcebergRestCatalogConfig,

        /// HDFS connection specification.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub hdfs: Option<HdfsConnection>,

        /// S3 connection specification. This can be either `inline` or a `reference` to an
        /// S3Connection object. Read the [S3 concept documentation](DOCS_BASE_URL_PLACEHOLDER/concepts/s3) to learn more.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub s3: Option<s3::v1alpha1::InlineConnectionOrReference>,

        /// The location of default database for the Hive warehouse (e.g. `s3a://my-bucket/my-warehouse`).
        ///
        /// Maps to the `hive.metastore.warehouse.dir` setting.
        #[versioned(added(in = "v1alpha2"))]
        #[schemars(length(min = 1))]
        pub warehouse_dir: String,

        /// Optional external location of Hive warehouse (e.g. `s3a://my-bucket/my-warehouse/external`).
        ///
        /// Maps to the `hive.metastore.warehouse.external.dir` setting. If not specified the operator
        /// will *not* pass the setting to the Hive metastore and will let it default internally.
        #[versioned(added(in = "v1alpha2"))]
        #[schemars(length(min = 1))]
        pub warehouse_external_dir: Option<String>,

        /// Name of the Vector aggregator [discovery ConfigMap](DOCS_BASE_URL_PLACEHOLDER/concepts/service_discovery).
        /// It must contain the key `ADDRESS` with the address of the Vector aggregator.
        /// Follow the [logging tutorial](DOCS_BASE_URL_PLACEHOLDER/tutorials/logging-vector-aggregator)
        /// to learn how to configure log aggregation with Vector.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub vector_aggregator_config_map_name: Option<ConfigMapName>,
    }

    #[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct ThriftApiConfig {
        /// Whether the Thrift API is exposed (defaults to `true`).
        ///
        /// Hive can not switch the Thrift server off, so if disabled it is bound to the loopback
        /// interface and not exposed via the Service and Listener.
        #[serde(default = "default_thrift_api_enabled")]
        pub enabled: bool,

        /// Settings related to user [authentication](DOCS_BASE_URL_PLACEHOLDER/hive/usage-guide/security).
        ///
        /// Only Kerberos is supported. The Hive metastore also uses it to access a Kerberos-secured
        /// HDFS, so keep it configured in that case, even if `enabled` is `false`.
        pub authentication: Option<ThriftAuthenticationConfig>,
    }

    #[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct IcebergRestCatalogConfig {
        /// Whether the Iceberg REST catalog is started (defaults to `false`).
        /// Requires Hive 4.2.0 or newer.
        #[serde(default = "default_iceberg_rest_catalog_enabled")]
        pub enabled: bool,

        /// Settings related to user [authentication](DOCS_BASE_URL_PLACEHOLDER/hive/usage-guide/iceberg-rest-catalog#authentication).
        ///
        /// If not specified, the Iceberg REST catalog does not authenticate requests at all.
        ///
        /// Required if `authorization.opa` is configured.
        pub authentication: Option<IcebergRestCatalogAuthenticationConfig>,
    }

    #[derive(Clone, Debug, Fragment, JsonSchema, PartialEq)]
    #[fragment_attrs(
        derive(
            Clone,
            Debug,
            Default,
            Deserialize,
            Merge,
            JsonSchema,
            PartialEq,
            Serialize
        ),
        serde(rename_all = "camelCase")
    )]
    pub struct MetaStoreConfig {
        /// The location of default database for the Hive warehouse.
        /// Maps to the `hive.metastore.warehouse.dir` setting.
        ///
        /// Moved to `.spec.clusterConfig.warehouseDir` in v1alpha2.
        #[versioned(removed(in = "v1alpha2"))]
        pub warehouse_dir: Option<String>,

        #[fragment_attrs(serde(default))]
        pub resources: Resources<MetastoreStorageConfig, NoRuntimeLimits>,

        #[fragment_attrs(serde(default))]
        pub logging: Logging<Container>,

        #[fragment_attrs(serde(default))]
        pub affinity: StackableAffinity,

        // docs are on the struct
        #[fragment_attrs(serde(default))]
        pub containerdebug: ContainerdebugConfig,

        /// Time period Pods have to gracefully shut down, e.g. `30m`, `1h` or `2d`. Consult the operator documentation for details.
        #[fragment_attrs(serde(default))]
        pub graceful_shutdown_timeout: Option<Duration>,
    }

    #[derive(Clone, Debug, Default, Deserialize, Eq, JsonSchema, Merge, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct HiveConfigOverrides {
        #[serde(default, rename = "hive-site.xml")]
        pub hive_site_xml: KeyValueConfigOverrides,

        #[serde(default, rename = "security.properties")]
        pub security_properties: KeyValueConfigOverrides,
    }
}

fn default_thrift_api_enabled() -> bool {
    true
}

fn default_iceberg_rest_catalog_enabled() -> bool {
    false
}

impl Default for v1alpha2::HiveMetastoreRoleConfig {
    fn default() -> Self {
        v1alpha2::HiveMetastoreRoleConfig {
            listener_class: metastore_default_listener_class(),
            common: Default::default(),
        }
    }
}

impl Default for v1alpha2::ThriftApiConfig {
    fn default() -> Self {
        Self {
            enabled: default_thrift_api_enabled(),
            authentication: None,
        }
    }
}

impl Default for v1alpha2::IcebergRestCatalogConfig {
    fn default() -> Self {
        Self {
            enabled: default_iceberg_rest_catalog_enabled(),
            authentication: None,
        }
    }
}

impl Default for v1alpha1::HiveMetastoreRoleConfig {
    fn default() -> Self {
        Self {
            common: Default::default(),
            listener_class: metastore_default_listener_class(),
        }
    }
}

impl HasStatusCondition for v1alpha2::HiveCluster {
    fn conditions(&self) -> Vec<ClusterCondition> {
        match &self.status {
            Some(status) => status.status.conditions.clone(),
            None => vec![],
        }
    }
}

impl v1alpha2::HiveCluster {
    pub fn role_config(&self, role: &HiveRole) -> &v1alpha2::HiveMetastoreRoleConfig {
        match role {
            HiveRole::MetaStore => &self.spec.metastore.role_config,
        }
    }

    pub fn thrift_kerberos_secret_class(&self) -> Option<SecretClassName> {
        self.spec
            .cluster_config
            .thrift_api
            .authentication
            .as_ref()
            .map(|a| &a.kerberos)
            .map(|k| k.secret_class.clone())
    }

    pub fn get_opa_config(&self) -> Option<&OpaConfig> {
        self.spec
            .cluster_config
            .authorization
            .as_ref()
            .and_then(|a| a.opa.as_ref())
    }
}

impl v1alpha2::MetaStoreConfig {
    pub(crate) fn default_config(
        cluster_name: &str,
        role: &HiveRole,
        opa_config: Option<&OpaConfig>,
    ) -> v1alpha2::MetaStoreConfigFragment {
        v1alpha2::MetaStoreConfigFragment {
            resources: ResourcesFragment {
                cpu: CpuLimitsFragment {
                    min: Some(Quantity("250m".to_owned())),
                    max: Some(Quantity("1000m".to_owned())),
                },
                memory: MemoryLimitsFragment {
                    limit: Some(Quantity("768Mi".to_owned())),
                    runtime_limits: NoRuntimeLimitsFragment {},
                },
                storage: MetastoreStorageConfigFragment {
                    data: PvcConfigFragment {
                        capacity: Some(Quantity("0Mi".to_owned())), // "0Mi" is a marker for us, so we don't warn unnecessarily
                        storage_class: None,
                        selectors: None,
                    },
                },
            },
            logging: product_logging::spec::default_logging(),
            affinity: get_affinity(cluster_name, role, opa_config),
            containerdebug: default_containerdebug_config(),
            graceful_shutdown_timeout: Some(DEFAULT_METASTORE_GRACEFUL_SHUTDOWN_TIMEOUT),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HdfsConnection {
    /// Name of the [discovery ConfigMap](DOCS_BASE_URL_PLACEHOLDER/concepts/service_discovery)
    /// providing information about the HDFS cluster.
    /// See also the [Stackable Operator for HDFS](DOCS_BASE_URL_PLACEHOLDER/hdfs/) to learn
    /// more about setting up an HDFS cluster.
    pub config_map: ConfigMapName,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum HiveRole {
    MetaStore,
}

impl HiveRole {
    /// A Kerberos principal has three parts, with the form username/fully.qualified.domain.name@YOUR-REALM.COM.
    /// We only have one role and will use "hive" everywhere (which e.g. differs from the current hdfs implementation).
    pub fn kerberos_service_name(&self) -> &'static str {
        "hive"
    }
}

impl Deref for HiveRole {
    type Target = RoleName;

    fn deref(&self) -> &Self::Target {
        match self {
            HiveRole::MetaStore => &METASTORE_ROLE_NAME,
        }
    }
}

#[derive(
    Clone,
    Debug,
    Deserialize,
    Display,
    Eq,
    EnumIter,
    JsonSchema,
    Ord,
    PartialEq,
    PartialOrd,
    Serialize,
)]
#[serde(rename_all = "kebab-case")]
#[strum(serialize_all = "kebab-case")]
pub enum Container {
    Hive,
    Vector,
}

// Typed container names. They must match the strum `Display` (kebab-case) of the variants above,
// which is pinned by a unit test.
constant!(HIVE_CONTAINER_NAME: ContainerName = "hive");
constant!(VECTOR_CONTAINER_NAME: ContainerName = "vector");

impl Container {
    /// The typed container name of this variant.
    pub fn name(&self) -> &'static ContainerName {
        match self {
            Container::Hive => &HIVE_CONTAINER_NAME,
            Container::Vector => &VECTOR_CONTAINER_NAME,
        }
    }
}

#[derive(Clone, Debug, Default, JsonSchema, PartialEq, Fragment)]
#[fragment_attrs(
    derive(
        Clone,
        Debug,
        Default,
        Deserialize,
        Merge,
        JsonSchema,
        PartialEq,
        Serialize
    ),
    serde(rename_all = "camelCase")
)]
pub struct MetastoreStorageConfig {
    /// This field is deprecated. It was never used by Hive and will be removed in a future
    /// CRD version. The controller will warn if it's set to a non zero value.
    #[fragment_attrs(serde(default))]
    pub data: PvcConfig,
}

#[derive(Clone, Default, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HiveClusterStatus {
    /// An opaque value that changes every time a discovery detail does
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discovery_hash: Option<String>,
    #[serde(default)]
    pub conditions: Vec<ClusterCondition>,
}

#[cfg(test)]
mod tests {
    use stackable_operator::versioned::{TrackingInto, test_utils::RoundtripTestData};
    use strum::IntoEnumIterator;

    use super::*;
    use crate::crd::v1alpha2::{IcebergRestCatalogConfig, ThriftApiConfig};

    #[test]
    fn test_constants() {
        // Test that dereferencing the constants does not panic.
        let _ = *METASTORE_ROLE_NAME;
        let _ = *DEFAULT_LISTENER_CLASS;
        let _ = *STACKABLE_CONFIG_DIR_NAME;
        let _ = *STACKABLE_CONFIG_MOUNT_DIR_NAME;
        let _ = *STACKABLE_LOG_DIR_NAME;
        let _ = *STACKABLE_LOG_CONFIG_MOUNT_DIR_NAME;
        let _ = *HIVE_CONTAINER_NAME;
        let _ = *VECTOR_CONTAINER_NAME;
    }

    /// The typed container names returned by `name` must agree with the strum `Display`
    /// of `Container`, which the logging configuration still uses as the per-container key.
    #[test]
    fn container_names_match_display() {
        for container in Container::iter() {
            assert_eq!(container.name().to_string(), container.to_string());
        }
    }

    impl RoundtripTestData for v1alpha1::HiveClusterSpec {
        fn roundtrip_test_data() -> Vec<Self> {
            stackable_operator::utils::yaml_from_str_singleton_map(indoc::indoc! {r#"
              - image:
                  productVersion: 1.2.3
                  pullPolicy: IfNotPresent
                clusterOperation:
                  stopped: false
                  reconciliationPaused: true
                clusterConfig:
                  authentication:
                    kerberos:
                      secretClass: my-kerberos
                  authorization:
                    opa:
                      configMapName: opa
                      package: hms
                  metadataDatabase:
                    postgresql:
                      host: postgresql
                      database: hive
                      credentialsSecretName: hive-credentials
                  s3:
                    reference: minio
                  hdfs:
                    configMap: hdfs
                  vectorAggregatorConfigMapName: vector-aggregator-discovery
                metastore:
                  config:
                    logging:
                      enableVectorAgent: true
                      containers:
                        hive:
                          console:
                            level: INFO
                          file:
                            level: INFO
                          loggers:
                            ROOT:
                              level: INFO
                        vector:
                          console:
                            level: INFO
                          file:
                            level: INFO
                          loggers:
                            ROOT:
                              level: INFO
                    resources:
                      cpu:
                        min: 400m
                        max: "4"
                      memory:
                        limit: 4Gi
                  podOverrides:
                    spec:
                      containers:
                        - name: vector
                          volumeMounts:
                            - name: prepared-logs
                              mountPath: /stackable/log/prepared-logs
                      volumes:
                        - name: prepared-logs
                          configMap:
                            name: prepared-logs
                  configOverrides:
                    hive-site.xml:
                      hive.metastore.warehouse.dir: s3a://override
                      common-var: role-value
                      role-var: role-value
                  envOverrides:
                    COMMON_VAR: role-value
                    ROLE_VAR: role-value
                  roleGroups:
                    default:
                      replicas: 1
                      config:
                        logging:
                          enableVectorAgent: true
                          containers:
                            hive:
                              custom:
                                configMap: hive-log-config
                      configOverrides:
                        hive-site.xml:
                          common-var: group-value
                          group-var: group-value
                      envOverrides:
                        COMMON_VAR: group-value
                        GROUP_VAR: group-value
        "#})
            .expect("Failed to parse HiveClusterSpec YAML")
        }
    }

    impl RoundtripTestData for v1alpha2::HiveClusterSpec {
        fn roundtrip_test_data() -> Vec<Self> {
            stackable_operator::utils::yaml_from_str_singleton_map(indoc::indoc! {r#"
              - image:
                  productVersion: 1.2.3
                clusterConfig:
                  metadataDatabase:
                    postgresql:
                      host: postgresql
                      database: hive
                      credentialsSecretName: hive-credentials
                  warehouseDir: s3a://my-bucket/warehouse/
                metastore:
                  roleGroups:
                    default:
                      replicas: 1
              - image:
                  productVersion: 1.2.3
                clusterConfig:
                  thriftApi:
                    enabled: true
                    authentication:
                      kerberos:
                        secretClass: my-kerberos
                  icebergRestCatalog:
                    enabled: false
                  metadataDatabase:
                    postgresql:
                      host: postgresql
                      database: hive
                      credentialsSecretName: hive-credentials
                  warehouseDir: s3a://my-bucket/warehouse/
                metastore:
                  roleGroups:
                    default:
                      replicas: 1
              - image:
                  productVersion: 1.2.3
                clusterConfig:
                  thriftApi:
                    enabled: true
                    authentication:
                      kerberos:
                        secretClass: my-kerberos
                  icebergRestCatalog:
                    enabled: true # defaults to false
                    authentication:
                      oAuth2:
                        issuerUrl: https://keycloak.my-namespace.svc.cluster.local:8443/realms/test
                        audience: hive-metastore
                  metadataDatabase:
                    postgresql:
                      host: postgresql
                      database: hive
                      credentialsSecretName: hive-credentials
                  warehouseDir: s3a://my-bucket/warehouse/
                metastore:
                  roleGroups:
                    default:
                      replicas: 1
              - image:
                  productVersion: 1.2.3
                clusterConfig:
                  thriftApi:
                    enabled: false # defaults to true
                  icebergRestCatalog:
                    enabled: true
                  metadataDatabase:
                    postgresql:
                      host: postgresql
                      database: hive
                      credentialsSecretName: hive-credentials
                  warehouseDir: s3a://my-bucket/warehouse/
                  warehouseExternalDir: s3a://my-bucket/warehouse/external/
                metastore:
                  roleGroups:
                    default:
                      replicas: 1
        "#})
            .expect("Failed to parse HiveClusterSpec YAML")
        }
    }

    #[test]
    fn cluster_config_v1_to_v2_keeps_thrift_authentication() {
        let mut status = HiveClusterStatusWithChangedValues::default();
        let v1: v1alpha1::HiveClusterSpec =
            stackable_operator::utils::yaml_from_str_singleton_map(indoc::indoc! {r#"
              image:
                productVersion: 1.2.3
              clusterConfig:
                authentication:
                  kerberos:
                    secretClass: my-kerberos
                metadataDatabase:
                  postgresql:
                    host: postgresql
                    database: hive
                    credentialsSecretName: hive-credentials
              metastore:
                roleGroups:
                  default:
                    replicas: 1
        "#})
            .expect("Failed to parse HiveClusterSpec YAML");

        let v2: v1alpha2::HiveClusterSpec = v1.clone().tracking_into(&mut status, "$");
        assert_eq!(
            v2.cluster_config.thrift_api,
            ThriftApiConfig {
                enabled: true,
                // Assert that the old authentication (Kerberos) is still active
                authentication: v1.cluster_config.authentication
            }
        );
        assert_eq!(
            v2.cluster_config.iceberg_rest_catalog,
            IcebergRestCatalogConfig {
                enabled: false,
                authentication: None
            }
        );
    }

    /// A HiveCluster as stored in v1alpha2, using settings v1alpha1 can not express (Iceberg REST
    /// catalog, external warehouse directory).
    fn stored_v1alpha2_spec() -> v1alpha2::HiveClusterSpec {
        stackable_operator::utils::yaml_from_str_singleton_map(indoc::indoc! {r#"
          image:
            productVersion: 1.2.3
          clusterConfig:
            icebergRestCatalog:
              enabled: true
            metadataDatabase:
              postgresql:
                host: postgresql
                database: hive
                credentialsSecretName: hive-credentials
            warehouseDir: s3a://my-bucket/warehouse/
            warehouseExternalDir: s3a://my-bucket/warehouse/external/
          metastore:
            roleGroups:
              default:
                replicas: 1
        "#})
        .expect("Failed to parse HiveClusterSpec YAML")
    }

    /// A client still using v1alpha1 (e.g. `kubectl apply` of an old manifest) makes the API
    /// server downgrade the stored v1alpha2 object, apply the change and upgrade it again, with the
    /// status (and its tracked values) carried along. Kerberos added in v1alpha1 must survive this
    /// instead of being replaced by the `thriftApi` tracked during the downgrade.
    #[test]
    fn cluster_config_keeps_thrift_authentication_edited_in_v1() {
        let mut status = HiveClusterStatusWithChangedValues::default();
        let stored = stored_v1alpha2_spec();

        let mut v1: v1alpha1::HiveClusterSpec = stored.clone().tracking_into(&mut status, "$");
        let kerberos = Some(ThriftAuthenticationConfig {
            kerberos: security::KerberosConfig {
                secret_class: SecretClassName::from_str("my-kerberos")
                    .expect("valid SecretClass name"),
            },
        });
        v1.cluster_config.authentication = kerberos.clone();
        let v2: v1alpha2::HiveClusterSpec = v1.tracking_into(&mut status, "$");

        let mut expected = stored;
        expected.cluster_config.thrift_api.authentication = kerberos;
        assert_eq!(v2, expected);
    }

    /// Same as [`cluster_config_keeps_thrift_authentication_edited_in_v1`], but for the warehouse
    /// directory, which v1alpha1 has on the metastore role config.
    #[test]
    fn cluster_config_keeps_warehouse_dir_edited_in_v1() {
        let mut status = HiveClusterStatusWithChangedValues::default();
        let stored = stored_v1alpha2_spec();

        let mut v1: v1alpha1::HiveClusterSpec = stored.clone().tracking_into(&mut status, "$");
        v1.metastore.config.config.warehouse_dir = Some("s3a://other-bucket/warehouse/".to_owned());
        let v2: v1alpha2::HiveClusterSpec = v1.tracking_into(&mut status, "$");

        let mut expected = stored;
        expected.cluster_config.warehouse_dir = "s3a://other-bucket/warehouse/".to_owned();
        assert_eq!(v2, expected);
    }
}
