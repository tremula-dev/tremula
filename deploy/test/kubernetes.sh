#!/usr/bin/env bash
# Installs the chart in a cluster of its own (kind), with TLS and tokens, and checks that no write is lost or fails
# while pods are replaced, killed, and scaled, that new tokens are used, and that a backup can be restored.
#
#   deploy/test/kubernetes.sh          KEEP=1 leaves the cluster running
set -euo pipefail
cd "$(dirname "$0")/../.."

cluster=taskhive-test
work=$(mktemp -d)
export KUBECONFIG=$work/kubeconfig
finish() {
  status=$?
  if [ $status -ne 0 ]; then
    kubectl get pods -o wide || true
    kubectl describe pods -l app.kubernetes.io/name=taskhive | tail -40 || true
    kubectl logs -l app.kubernetes.io/component=node --tail=30 --prefix || true
  fi
  if [ -n "${KEEP:-}" ]; then
    echo "export KUBECONFIG=$KUBECONFIG"
  else
    kind delete cluster --name $cluster
    rm -r "$work"
  fi
  exit $status
}
step() { echo; echo "=== $* ($SECONDS s)"; }

step "Build"
[ -n "${IMAGE:-}" ] || docker build --quiet --tag taskhive:test .
[ -z "${IMAGE:-}" ] || docker tag "$IMAGE" taskhive:test
docker build --quiet --tag taskhive-load:test --file deploy/test/Dockerfile .

trap finish EXIT
kind create cluster --name $cluster --wait 90s
kind load docker-image taskhive:test taskhive-load:test --name $cluster
kubectl apply -f deploy/test/s3.yaml

step "Install"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=test-ca -keyout "$work/ca.key" -out "$work/ca.crt" 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj /CN=taskhive -keyout "$work/tls.key" -out "$work/tls.csr" 2>/dev/null
echo "subjectAltName=DNS:hive-taskhive.default.svc,DNS:*.hive-taskhive-nodes.default.svc,DNS:localhost" >"$work/ext"
openssl x509 -req -in "$work/tls.csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" -CAcreateserial -days 2 -extfile "$work/ext" -out "$work/tls.crt" 2>/dev/null
kubectl create secret generic tls --from-file=tls.crt="$work/tls.crt" --from-file=tls.key="$work/tls.key" --from-file=ca.crt="$work/ca.crt"
kubectl create secret generic peer --from-literal=secret="$(openssl rand -hex 24)"
token=$(openssl rand -hex 16)
kubectl create secret generic tokens --from-literal=tokens="$token:test:*=rwsa"

cat >"$work/values.yaml" <<YAML
image: {repository: docker.io/library/taskhive, tag: test, pullPolicy: Never}
store: {uri: s3://taskhive/one, existingSecret: s3}
acl: {existingSecret: tokens}
peerSecret: {existingSecret: peer}
tls: {enabled: true, existingSecret: tls}
config: {workers: 2, shard_depths: {sessions: 2}}
resources: {requests: {cpu: 100m, memory: 256Mi}, limits: {memory: 1Gi}}
persistence: {size: 1Gi}
backup: {enabled: true, uri: s3://backups/one, schedule: "0 0 1 1 *", keep: 3}
YAML
helm install hive deploy/helm/taskhive --values "$work/values.yaml" --wait --timeout 3m
helm test hive

# hive COMMAND...: runs commands of the shell on the first node.
hive() {
  local arguments=()
  for command in "$@"; do arguments+=("--execute=$command"); done
  kubectl exec hive-taskhive-0 -- env TASKHIVE_TOKEN="$token" taskhive shell --host=localhost --tls-ca=/etc/taskhive/tls/ca.crt "${arguments[@]}"
}
hive 'set sessions.s1 {"user":"ada"}' 'get sessions.s1.user'

# under_load SECONDS COMMAND...: no write may fail or get lost while the command runs.
under_load() {
  local seconds=$1
  shift
  kubectl delete pod load --ignore-not-found --wait >/dev/null
  kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: load}
spec:
  restartPolicy: Never
  containers:
    - name: load
      image: docker.io/library/taskhive-load:test
      imagePullPolicy: Never
      args: [hive-taskhive.default.svc, "$seconds", "$token"]
      env: [{name: SSL_CERT_FILE, value: /tls/ca.crt}, {name: LOAD_TLS, value: "1"}, {name: LOAD_LIMIT_MS, value: "3000"}]
      volumeMounts: [{name: tls, mountPath: /tls}]
  volumes: [{name: tls, secret: {secretName: tls, items: [{key: ca.crt, path: ca.crt}]}}]
YAML
  kubectl wait --for=condition=Ready pod/load --timeout=30s >/dev/null
  "$@"
  if ! kubectl wait --for=jsonpath='{.status.phase}'=Succeeded pod/load --timeout=$((seconds + 30))s >/dev/null; then
    kubectl logs load
    return 1
  fi
  kubectl logs load
}

step "A pod is killed"
under_load 15 kubectl delete pod hive-taskhive-1 --grace-period=0 --force
kubectl rollout status statefulset/hive-taskhive --timeout=2m

step "All pods are replaced, one after the other"
restart() {
  kubectl rollout restart statefulset/hive-taskhive
  kubectl rollout status statefulset/hive-taskhive --timeout=3m
}
under_load 100 restart

step "More and fewer nodes"
scale() {
  kubectl scale statefulset/hive-taskhive --replicas=4
  kubectl rollout status statefulset/hive-taskhive --timeout=2m
  kubectl scale statefulset/hive-taskhive --replicas=3
  kubectl wait --for=delete pod/hive-taskhive-3 --timeout=2m
}
under_load 60 scale

step "Another token"
former=$token
token=$(openssl rand -hex 16)
kubectl create secret generic tokens --from-literal=tokens="$token:test:*=rwsa" --dry-run=client -o yaml | kubectl apply -f -
for _ in $(seq 60); do
  if hive ping "get sessions.s1.user" 2>/dev/null; then break; fi
  sleep 2
done
hive "get sessions.s1.user" | grep ada
if (token=$former && hive "get sessions.s1.user"); then echo "The former token still works" >&2; exit 1; fi

step "Backup and restore"
kubectl create job --from=cronjob/hive-taskhive-backup backup-now
kubectl wait --for=condition=Complete job/backup-now --timeout=2m
kubectl logs job/backup-now
hive "del sessions.s1"
kubectl apply -f - <<YAML
apiVersion: v1
kind: Pod
metadata: {name: restore}
spec:
  restartPolicy: Never
  containers:
    - name: restore
      image: docker.io/library/taskhive:test
      imagePullPolicy: Never
      args: [restore, --from=s3://backups/one, --store=s3://taskhive/two, --slots=64]
      envFrom: [{secretRef: {name: s3}}]
YAML
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded pod/restore --timeout=2m
kubectl logs restore
helm upgrade hive deploy/helm/taskhive --values "$work/values.yaml" --set store.uri=s3://taskhive/two --set replicaCount=3 --wait --timeout 5m
hive "get sessions.s1.user" | grep ada

step "Everything works"
