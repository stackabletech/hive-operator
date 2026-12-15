Part of https://github.com/stackabletech/hive-operator/issues/678

Apache Hive Metastore (HMS) can serve the Apache Iceberg REST Catalog API. We need to decide how hive-operator
exposes it.

## Option A: "Just" enable it in HMS

A setting on the metastore role. HMS then serves `/iceberg` on a second port, next to Thrift (`metastore.catalog.servlet.port`).
This is basically what we already do in https://github.com/stackabletech/nifi-operator/blob/4d02ceb039159bb1d71827d9ffac94d6da5424a3/tests/templates/kuttl/iceberg-rest/30_hive.yaml.j2#L31-L36.

**Pros**
- Works today without patches. It has been available since Hive 4.1.0, although it started working in 4.2.0
- Small operator change: a few config keys, one port, one discovery entry.
- No extra network hop.
- Scales with the metastore role (HMS is stateless).

**Cons**
- No independent scaling or resource isolation
- No health or metrics endpoints specific to REST.

## Option B: Dedicated role (standalone server)

A new role running the standalone REST Catalog server.
This was added in [HIVE-29391](https://issues.apache.org/jira/browse/HIVE-29391).
It in turn talks to HMS via Thrift.

**Pros**
- Scales and fails independently of HMS.
- Can be exposed separately through its own Listener.
  - This is especially interesting, as HMS security sucks (only Kerberos is supported by most HMS clients).
  - We can mitigate this by disabling thrift when REST is enabled.
- Liveness and readiness probes plus Prometheus metrics come built in.

**Cons**
- Only available in Hive 4.3.0, which is not released yet.
- Currently broken upstream (see below). We would need to carry patches until it's fixed.
- No launcher script upstream.
- Much more operator work: the role, a Listener, discovery, probes, and Spring-specific logging and TLS config.
- One extra Thrift network hop per request.

## Recommendation

Go with **A** now, especially as the original scope is a MVP.
We are not sure yet what tool will establish itself as "the" REST catalog we should support.
We can always implement Option B as needed later.

## Additional context

We currently default the Hive warehouse to `/stackable/warehouse`, which IMHO is a very bad default (it writes to local disk when using S3!).
It has caused much confusion and data loss for customers.
One example: You create a table with Trino, restart your worker and your data is gone. But the metadata is still there, so not only did you loose your data, but also also need to clean the resulting mess.
And shit hits the fan as soon as you have multiple Trino workers or Spark executors.

Therefore I always wanted to make the warehouse dir mandatory (there is no good default).
Additionally, as of Hive 4.2 the `hive.metastore.warehouse.external.dir` is required for the REST catalog to start (likely a bug in Hive - it's complicated). We have a potential fix in https://github.com/stackabletech/docker-images/pull/1722.
Therefore I added it as field to our CRD to avoid customers having to use configOverrides.

Too make matters worse, `warehouseDir` and `warehouseExternalDir` are cluster-wide settings, it doesn't make sense to have different paths for different rolegroups.
Therefore I also moved the configs from the rolegroup config to the clusterConfig.

## Proposed CRD change

Going with Option A I propose the following CRD change.
It introduces a new v1alpha2 version, that has the following diff compared to v1alpha1.
It can be automatically converted.

By now serving two different APIs (thrift and REST) we have two different ways of authenticating, so I moved the existing `.spec.clusterConfig.authentication` to `.spec.clusterConfig.thriftApi.authentication`.

```yaml
apiVersion: hive.stackable.tech/v1alpha1
kind: HiveCluster
metadata:
  name: simple-hive-derby
spec:
  clusterConfig:
    # MOVED FROM (1)
    authentication:
      kerberos:
        secretClass: kerberos
    
    # MOVED TO (1)
    thriftApi:
      enabled: true # defaults to true
      authentication:
        kerberos:
          secretClass: kerberos

    # NEW
    icebergRestCatalog:
      enabled: true # defaults to false
      authentication:
        # See https://hive.apache.org/docs/latest/admin/oauth2/keycloak/
        oAuth2:
          issuer: https://keycloak.$NAMESPACE.svc.cluster.local:8443/realms/test
          audience: hive-metastore
  
    # MOVED TO (2)
    warehouseDir: s3a://my-bucket/warehouse/ # NEW, mandatory
    warehouseExternalDir: s3a://my-bucket/warehouse/external # NEW, optional

  # MOVED FROM (2)
  metastore:
    config:
      warehouseDir: foo # REMOVED, moved to clusterConfig
    roleGroups:
      default:
        replicas: 1
        config:
          warehouseDir: foo # REMOVED, moved to clusterConfig
```

### A note on CRD versioning

I had to do some foundation work in stackable-versioned (which unlocks other changes going forward), but I was able to implement this in such a way that it also survives roundtrips :rocket: Definitively our most complex conversion so far.

It's technically impossible to convert an old HiveCluster with e.g. 3 different warehouseDirs (1 role + 2 rolegroup places) to a single warehouseDirs (clusterConfig place).
I therefore implemented a simple precedence order during the conversion. It's super edge-case though, feel free to have a look at the implementation if you are interested.
