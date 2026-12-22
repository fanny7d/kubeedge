#!/bin/sh
# Output an overlay, referencing the existing user by name. No client key is copied.
set -eu
src=${1:?source context}
dst=${2:?new context}
p=/apis/stream.edge.nxin.com/v1alpha1/namespaces/edge-stream-pre/edgestreamgateways/ack/proxy
kubectl --context "$src" config view --minify --flatten --raw -o jsonpath='{.clusters[0].cluster}' | jq -e --arg p "$p" --arg dst "$dst" \
  --arg user "$(kubectl --context "$src" config view --minify -o jsonpath='{.contexts[0].context.user}')" '
  select(.server|startswith("https://")) | select(."insecure-skip-tls-verify" != true) |
  .server=((.server|rtrimstr("/"))+$p) |
  {apiVersion:"v1",kind:"Config",clusters:[{name:$dst,cluster:.}],
   contexts:[{name:$dst,context:{cluster:$dst,user:$user,namespace:"edge-stream-pre"}}]}'
