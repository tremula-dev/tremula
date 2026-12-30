# Tremula

Runs a [Tremula](../../../README.md) cluster: a StatefulSet with a volume for each node, a service for clients, and, if you want, backups, a ServiceMonitor, alerts, and a NetworkPolicy.

```shell
helm install cache . \
  --set image.repository=REGISTRY/tremula \
  --set store.uri=s3://BUCKET/cache \
  --set store.existingSecret=tremula-store \
  --set acl.existingSecret=tremula-tokens
helm test cache
```

[guides/OPERATIONS.md](../../../guides/OPERATIONS.md#installing-it-in-kubernetes) explains this, sizing, backups, upgrades, and what to do about alerts. [values.yaml](values.yaml) has all settings with explanations, and [ci/full-values.yaml](ci/full-values.yaml) an example that uses most of them.
