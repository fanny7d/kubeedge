#!/usr/bin/env bash
# This never uses the user's current kubeconfig or an existing cluster.
set -euo pipefail
umask 077
module=$(cd "$(dirname "$0")/.." && pwd)
root=$(dirname "$module")
work=$(mktemp -d)
name="esg-$(basename "$work"|tr '[:upper:].' '[:lower:]-')"
ctx="kind-$name"
export KUBECONFIG="$work/config" GOWORK=off
export CLOUD_ARCH=${CLOUD_ARCH:-$(go env GOARCH)}
export TARGET_NODE="$name-control-plane"
export PROBE_IMAGE="localhost/$name:probe"
export GATEWAY_IMAGE="localhost/$name:gateway"
created=false
cleanup() {
  if $created; then kind delete cluster --name "$name" --kubeconfig "$work/config"; fi
  for tag in probe gateway backend; do docker image rm "localhost/$name:$tag" >/dev/null 2>&1 || true; done
  rm -rf "$work"
}
trap cleanup EXIT
kc() { kubectl --kubeconfig "$work/config" --context "$ctx" "$@"; }
kind create cluster --name "$name" --kubeconfig "$work/config" --wait 90s \
  --image "${KIND_IMAGE:-kindest/node@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5}"
created=true
cd "$module"
mkdir "$work/image"
cp Dockerfile "$work/image"
load_test_image() {
  docker build --platform="linux/$CLOUD_ARCH" -t "localhost/$name:$1" "$work/image" >/dev/null
  docker save "localhost/$name:$1" | docker exec -i "$TARGET_NODE" ctr -n k8s.io images import - >/dev/null
}
build_binary() {
  CGO_ENABLED=0 GOOS=linux GOARCH="$CLOUD_ARCH" go build -trimpath -ldflags='-s -w' -o "$work/image/binary" "$1"
}
build_binary ./cmd/probe
load_test_image probe
build_binary .
load_test_image gateway
jq -n --arg k "$root/cloud/pkg/cloudstream/zz_kind_test.go" \
  --arg v "$module/integration/cloudstream_test.go.in" '{Replace:{($k):$v}}' >"$work/overlay.json"
(cd "$root" && CGO_ENABLED=0 GOOS=linux GOARCH="$CLOUD_ARCH" go test -mod=vendor \
  -overlay="$work/overlay.json" -c -ldflags='-s -w' -o "$work/image/binary" ./cloud/pkg/cloudstream)
load_test_image backend

kc create namespace kubeedge
kc create -f deploy/namespace.yaml
envsubst <deploy/access.yaml | kc create -f -
envsubst <deploy/probe.yaml | kc create -f -
kc -n edge-stream-pre wait --for=condition=ready pod/stream-probe --timeout=60s
target=$(kc -n edge-stream-pre get pod stream-probe -o jsonpath='{.metadata.uid}')
node=$(kc get node "$TARGET_NODE" -o jsonpath='{.metadata.uid}')
export TARGET_UID="$target" TARGET_NODE_UID="$node"
export ALLOWED_USERS='["system:serviceaccount:edge-stream-pre:test-port-only"]'
python3 deploy/test-rbac.py | kc create -f -
deploy/certs.sh "$work/certs"
(
cd "$work/certs"
openssl req -x509 -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 -days 2 -subj /CN=cloudcore.kubeedge.svc \
  -addext 'subjectAltName=DNS:cloudcore.kubeedge.svc' -addext 'extendedKeyUsage=serverAuth' -keyout backend.key -out backend.crt
kc -n edge-stream-pre create secret tls gateway-serving --cert=serving.crt --key=serving.key
kc -n edge-stream-pre create secret generic gateway-upstream --from-file=ca.crt=backend.crt --from-file=tls.crt=client.crt --from-file=tls.key=client.key
kc -n kubeedge create secret generic kind-backend --from-file=tls.crt=backend.crt --from-file=tls.key=backend.key --from-file=client-ca.crt
)
envsubst <integration/kind-backend.yaml | sed "s|localhost/edge-stream:kind-image|localhost/$name:backend|" | kc create -f -
envsubst <deploy/gateway.yaml | sed 's/ENABLE_PORT_FORWARD, value: "false"/ENABLE_PORT_FORWARD, value: "true"/' | kc create -f -
kc -n kubeedge wait --for=condition=ready pod/cloudcore-kind-test --timeout=60s
ip=$(kc -n kubeedge get pod cloudcore-kind-test -o jsonpath='{.status.podIP}')
port=$(kc get node "$TARGET_NODE" -o jsonpath='{.status.daemonEndpoints.kubeletEndpoint.Port}')
kc -n kubeedge create configmap tunnelport
kc -n kubeedge annotate configmap tunnelport "tunnelportrecord.kubeedge.io={\"ipTunnelPort\":{\"$ip\":$port}}"
kc -n edge-stream-pre rollout status deploy/edge-stream-gateway --timeout=60s
export SERVING_CA_BASE64
SERVING_CA_BASE64=$(openssl base64 -A -in "$work/certs/serving-ca.crt")
envsubst <deploy/registration.yaml | kc create -f -
kc wait --timeout=50s --for=condition=Available apiservice/v1alpha1.stream.edge.nxin.com
deploy/context.sh "$ctx" kind-Edge >"$work/client"
kc -n edge-stream-pre create token test-port-only --duration=10m | jq -R --slurpfile c "$work/client" \
  '. as $t|$c[0]|.users=[{name:"limited",user:{token:$t}}]|.contexts[0].context.user="limited"' >"$work/limited"
if KUBECONFIG="$work/limited" kubectl --context kind-Edge exec stream-probe -- /app check >"$work/denied" 2>&1; then
  echo "port-forward user unexpectedly received exec" >&2
  exit 1
fi
grep -q Forbidden "$work/denied"
KUBECONFIG="$work/limited" python3 integration/forward.py --context kind-Edge --uid "$TARGET_UID"
kc -n edge-stream-pre logs -l app=edge-stream-gateway --tail=100 >"$work/audit"
for method in GET POST;do
  grep -F "action=pods/portforward method=$method" "$work/audit" | grep -F "result=authorized"
done
kc -n kubeedge logs cloudcore-kind-test
