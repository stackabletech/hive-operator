//! Per-file builders for the Hive metastore config files.

pub mod core_site;
pub mod hive_site;
pub mod product_logging;
pub mod security_properties;

/// The names of the Hive config files assembled into the rolegroup `ConfigMap`.
#[derive(Clone, Copy, Debug, strum::Display)]
pub enum ConfigFileName {
    #[strum(serialize = "hive-site.xml")]
    HiveSite,
    #[strum(serialize = "core-site.xml")]
    CoreSite,
    #[strum(serialize = "hdfs-site.xml")]
    HdfsSite,
    #[strum(serialize = "security.properties")]
    Security,
    #[strum(serialize = "metastore-log4j2.properties")]
    Log4j2,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_names_match_the_hive_on_disk_names() {
        assert_eq!(ConfigFileName::HiveSite.to_string(), "hive-site.xml");
        assert_eq!(ConfigFileName::CoreSite.to_string(), "core-site.xml");
        assert_eq!(ConfigFileName::HdfsSite.to_string(), "hdfs-site.xml");
        assert_eq!(ConfigFileName::Security.to_string(), "security.properties");
        assert_eq!(
            ConfigFileName::Log4j2.to_string(),
            "metastore-log4j2.properties"
        );
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use stackable_operator::{config::fragment, crd::s3};

    use crate::{
        controller::{ValidatedClusterConfig, test_support::DERBY_YAML}, crd::{
            HiveRole, databases::{MetadataDatabaseConnection, derby_driver_class}, v1alpha2::{self, MetaStoreConfig},
        },
    };

    /// The merged [`MetaStoreConfig`] of a role group that configures nothing itself.
    pub fn default_metastore_config() -> MetaStoreConfig {
        fragment::validate(MetaStoreConfig::default_config(
            "simple-hive",
            &HiveRole::MetaStore,
            None,
        ))
        .expect("the default config is complete")
    }

    /// Build a minimal Derby-backed [`ValidatedClusterConfig`] for builder tests.
    pub fn derby_cluster_config() -> ValidatedClusterConfig {
        let hive: v1alpha2::HiveCluster =
            stackable_operator::utils::yaml_from_str_singleton_map(DERBY_YAML)
                .expect("valid HiveCluster YAML");
        let metadata_database_connection_details = hive
            .spec
            .cluster_config
            .metadata_database
            .jdbc_connection_details("METADATA")
            .expect("derby connection details");
        let connection_driver = match &hive.spec.cluster_config.metadata_database {
            MetadataDatabaseConnection::Derby(_) => derby_driver_class("4.0.0").to_owned(),
            _ => metadata_database_connection_details.driver.clone(),
        };
        let db_type = hive
            .spec
            .cluster_config
            .metadata_database
            .as_hive_db_type()
            .to_owned();
        ValidatedClusterConfig {
            metadata_database_connection_details,
            connection_driver,
            db_type,
            hdfs: None,
            s3_connection_spec: None,
            hive_opa_config: None,
            thrift_api_enabled: hive.spec.cluster_config.thrift_api.enabled,
            iceberg_rest_catalog_enabled: hive.spec.cluster_config.iceberg_rest_catalog.enabled,
            warehouse_dir: hive.spec.cluster_config.warehouse_dir.clone(),
            warehouse_external_dir: hive.spec.cluster_config.warehouse_external_dir.clone(),
            thrift_kerberos_secret_class: hive
                .spec
                .cluster_config
                .thrift_api
                .authentication
                .map(|a| a.kerberos.secret_class),
            iceberg_rest_catalog_authentication: hive
                .spec
                .cluster_config
                .iceberg_rest_catalog
                .authentication,
        }
    }

    /// Build a Derby-backed [`ValidatedClusterConfig`] with an S3 connection for builder tests.
    pub fn s3_cluster_config() -> ValidatedClusterConfig {
        let s3_connection_spec: s3::v1alpha1::ConnectionSpec =
            stackable_operator::utils::yaml_from_str_singleton_map(indoc::indoc! {r#"
                host: minio
                port: 9000
                accessStyle: Path
            "#})
            .expect("valid S3 ConnectionSpec YAML");

        ValidatedClusterConfig {
            s3_connection_spec: Some(s3_connection_spec),
            ..derby_cluster_config()
        }
    }
}
