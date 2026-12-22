"""Generate temporary, namespaced RBAC for real TokenRequest identities."""
import json

ns = "edge-stream-pre"
items = []


def add(kind, name, **fields):
    items.append(dict(
        apiVersion="v1" if kind == "ServiceAccount" else "rbac.authorization.k8s.io/v1",
        kind=kind, metadata=dict(name=name, namespace=ns), **fields))


def rule(resources, verbs, outer=False):
    return dict(apiGroups=["stream.edge.nxin.com" if outer else ""],
                resources=resources, verbs=verbs,
                resourceNames=["ack" if outer else "stream-probe"])


for case in ("meta", "logs", "exec", "forward", "port-only"):
    name = "test-" + case
    entry = ["get"] if case == "logs" else ["get", "create"]
    rules = [rule(["edgestreamgateways/proxy"], entry, outer=True),
             rule(["pods"], ["get"])]
    if case in ("logs", "exec", "forward"):
        rules.append(rule(["pods/log"], ["get"]))
    if case in ("exec", "forward"):
        rules.append(rule(["pods/exec"], ["get", "create"]))
    if case in ("port-only", "forward"):
        rules.append(rule(["pods/portforward"], ["get", "create"]))
    add("ServiceAccount", name, automountServiceAccountToken=False)
    add("Role", name, rules=rules)
    add("RoleBinding", name,
        roleRef=dict(apiGroup="rbac.authorization.k8s.io", kind="Role", name=name),
        subjects=[dict(kind="ServiceAccount", name=name, namespace=ns)])
print(json.dumps(dict(apiVersion="v1", kind="List", items=items)))
