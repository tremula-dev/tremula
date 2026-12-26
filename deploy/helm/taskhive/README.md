# TaskHive

Runs a [TaskHive](../../../README.md) cluster: a StatefulSet with a volume for each node, a service for clients, and, if you want, backups, a ServiceMonitor, alerts, and a NetworkPolicy.

```shell
helm install cache . \
  --set image.repository=REGISTRY/taskhive \
  --set store.uri=s3://BUCKET/cache \
  --set store.existingSecret=taskhive-store \
  --set acl.existingSecret=taskhive-tokens
helm test cache
```

[docs/OPERATIONS.md](../../../docs/OPERATIONS.md#installing-it-in-kubernetes) explains this, sizing, backups, upgrades, and what to do about alerts. [values.yaml](values.yaml) has all settings with explanations, and [ci/full-values.yaml](ci/full-values.yaml) an example that uses most of them.
