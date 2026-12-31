#!/bin/sh
# Lints the chart, checks the peer names it renders and that it refuses invalid values. Needs helm.
set -eu

here="$(cd "$(dirname "$0")" && pwd)"
chart="$here/../hourwing"

render() {
    helm template t "$chart" --namespace ns --set peerTLS.existingSecret=tls "$@"
}

helm lint --strict "$chart" --set peerTLS.existingSecret=tls --set auth.allowAnonymous=true
helm lint --strict "$chart" -f "$here/values-kind.yaml"

config="$(render --set auth.existingSecret=tokens --set storage.replicas=5 --set gateway.enabled=true \
    --show-only templates/configmap.yaml)"
for want in \
    '"1": "t-hourwing-storage-0.t-hourwing-peers.ns.svc.cluster.local:9301"' \
    '"3": "t-hourwing-storage-2.t-hourwing-peers.ns.svc.cluster.local:9301"' \
    '"join_peers": {' \
    '"5": "t-hourwing-storage-4.t-hourwing-peers.ns.svc.cluster.local:9301"' \
    '"require_route_key": true'; do
    case "$config" in
    *"$want"*) ;;
    *) echo "the rendered cluster.json lacks $want" >&2; exit 1 ;;
    esac
done

refuses() {
    if render "$@" >/dev/null 2>&1; then
        echo "the chart accepted invalid values: $*" >&2
        exit 1
    fi
}

# Storage nodes and gateways read crl.pem through a symlink into the CRL ConfigMap volume.
for kind in statefulset gateway; do
    pod="$(render --set auth.allowAnonymous=true --set gateway.enabled=true \
        --show-only "templates/$kind.yaml")"
    for want in 'ln -s /etc/hourwing/crl/crl.pem /etc/hourwing/tls/crl.pem' \
        'mountPath: /etc/hourwing/crl' 'name: tls-crl' 'optional: true'; do
        case "$pod" in
        *"$want"*) ;;
        *) echo "the rendered $kind lacks $want" >&2; exit 1 ;;
        esac
    done
done
case "$(render --set auth.allowAnonymous=true --set peerTLS.crlConfigMap=revocations \
    --show-only templates/statefulset.yaml)" in
*'name: revocations'*) ;;
*) echo "the chart ignored peerTLS.crlConfigMap" >&2; exit 1 ;;
esac

# Default gateway httpPort aligns with service.port (9201) for Headless Service rewrite environments.
gw_default="$(render --set auth.allowAnonymous=true --set gateway.enabled=true \
    --show-only templates/gateway.yaml)"
for want in 'value: "0.0.0.0:9201"' 'containerPort: 9201'; do
    case "$gw_default" in
    *"$want"*) ;;
    *) echo "the rendered gateway lacks $want" >&2; exit 1 ;;
    esac
done

# Persistence annotations/labels render when set and cluster.extraConfig supports peer_allowed_cidrs.
sts_pvc="$(render --set auth.allowAnonymous=true \
    --set-string 'storage.persistence.labels.owner=team-a' \
    --set-string 'storage.persistence.annotations.volume\.kubernetes\.io/selected-node=node-1' \
    --show-only templates/statefulset.yaml)"
for want in 'owner: team-a' 'volume.kubernetes.io/selected-node: node-1'; do
    case "$sts_pvc" in
    *"$want"*) ;;
    *) echo "the rendered statefulset lacks PVC metadata $want" >&2; exit 1 ;;
    esac
done
cm_cidr="$(render --set auth.allowAnonymous=true \
    --set 'cluster.extraConfig.peer_allowed_cidrs={21.0.0.0/8}' \
    --show-only templates/configmap.yaml)"
case "$cm_cidr" in
*'"peer_allowed_cidrs": ['*'"21.0.0.0/8"'*) ;;
*) echo "the rendered cluster.json lacks peer_allowed_cidrs" >&2; exit 1 ;;
esac

if helm template t "$chart" --set auth.allowAnonymous=true >/dev/null 2>&1; then
    echo "the chart accepted values without peerTLS.existingSecret" >&2
    exit 1
fi
refuses
refuses --set auth.allowAnonymous=true --set auth.existingSecret=tokens
refuses --set auth.allowAnonymous=true --set storage.replicas=7
refuses --set auth.allowAnonymous=true --set storage.replicas=2
refuses --set auth.allowAnonymous=true --set cluster.genesisNodes=2
refuses --set auth.allowAnonymous=true --set cluster.genesisNodes=4 --set storage.replicas=3
refuses --set auth.allowAnonymous=true --set cluster.tablets=24
refuses --set auth.allowAnonymous=true --set storage.replicas=6 --set cluster.tablets=4
refuses --set auth.allowAnonymous=true --set cluster.extraConfig.tablets=8
# Package the chart and verify the unpacked archive is self-contained without a source tree.
pkg_tmp="$(mktemp -d)"
trap 'rm -rf "$pkg_tmp"' EXIT
helm package "$chart" --destination "$pkg_tmp/pkg" >/dev/null
mkdir -p "$pkg_tmp/unpack"
tar -xzf "$pkg_tmp/pkg"/hourwing-*.tgz -C "$pkg_tmp/unpack"
unpacked="$pkg_tmp/unpack/hourwing"
helm lint --strict "$unpacked" --set peerTLS.existingSecret=tls --set auth.existingSecret=hourwing-tokens >/dev/null
helm lint --strict "$unpacked" --set peerTLS.existingSecret=tls --set auth.allowAnonymous=true >/dev/null
strict_rendered="$(helm template hourwing "$unpacked" --namespace monitoring \
    --set peerTLS.existingSecret=hourwing-peer-tls \
    --set auth.existingSecret=hourwing-tokens \
    --show-only templates/configmap.yaml --show-only templates/statefulset.yaml)"
for want in '"require_route_key": true' '"auth_tokens_file": "/etc/hourwing/auth/tokens.json"' \
    'secretName: hourwing-tokens' 'mountPath: /etc/hourwing/auth'; do
    case "$strict_rendered" in
    *"$want"*) ;;
    *) echo "unpacked chart strict render lacks $want" >&2; exit 1 ;;
    esac
done

# Render templates/NOTES.txt offline via Helm for strict/non-default and anonymous/default installs.
cp -R "$unpacked" "$pkg_tmp/notes-chart"
{
    printf 'apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: notes-probe\ndata:\n  NOTES.txt: |\n'
    sed 's/^/    /' "$unpacked/templates/NOTES.txt"
} > "$pkg_tmp/notes-chart/templates/notes-render.yaml"
helm template hourwing "$pkg_tmp/notes-chart" --namespace monitoring \
    --set peerTLS.existingSecret=hourwing-peer-tls \
    --set auth.existingSecret=hourwing-tokens \
    --show-only templates/notes-render.yaml > "$pkg_tmp/strict-notes.yaml"
helm template hourwing "$pkg_tmp/notes-chart" \
    --set peerTLS.existingSecret=hourwing-peer-tls \
    --set auth.allowAnonymous=true \
    --show-only templates/notes-render.yaml > "$pkg_tmp/anon-notes.yaml"

repo_root="$(cd "$here/../../.." && pwd)"
python3 -B - "$unpacked" "$pkg_tmp/strict-notes.yaml" "$pkg_tmp/anon-notes.yaml" "$repo_root" <<'PY'
import json
import re
import sys
from pathlib import Path

unpacked = Path(sys.argv[1]).resolve()
strict_notes = Path(sys.argv[2]).read_text()
anon_notes = Path(sys.argv[3]).read_text()
repo_root = Path(sys.argv[4]).resolve()


def fail(msg: str) -> None:
    print(msg, file=sys.stderr)
    sys.exit(1)


def split_sections(text: str) -> dict[str, str]:
    sections: dict[str, list[str]] = {"": []}
    current = ""
    for line in text.splitlines():
        if line.startswith("## "):
            current = line[3:].strip()
            sections.setdefault(current, [])
        else:
            sections[current].append(line)
    return {k: "\n".join(v) for k, v in sections.items()}


def validate_tokens_json_examples(doc_name: str, text: str) -> None:
    blocks = re.findall(r"^[ \t]*```json[ \t]*\n(.*?)\n[ \t]*```", text, flags=re.DOTALL | re.MULTILINE)
    token_arrays = []
    for raw in blocks:
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:
            if "bearer" in raw or "grants" in raw:
                fail(f"{doc_name}: invalid JSON in tokens.json example: {exc}")
            continue
        if isinstance(parsed, list) and parsed and all(isinstance(item, dict) for item in parsed):
            if any("grants" in item or "bearer" in item for item in parsed):
                token_arrays.append(parsed)
    if not token_arrays:
        fail(f"{doc_name}: lacks a parseable fenced JSON tokens.json example")
    valid_access = {"read", "write", "read_write"}
    for arr in token_arrays:
        bearers = set()
        has_platform_read = False
        has_scoped_route = False
        for idx, entry in enumerate(arr):
            bearer = entry.get("bearer")
            principal = entry.get("principal")
            grants = entry.get("grants")
            if not isinstance(bearer, str) or not bearer.strip():
                fail(f"{doc_name}: tokens.json[{idx}] missing non-empty string 'bearer'")
            if bearer in bearers:
                fail(f"{doc_name}: tokens.json[{idx}] duplicate 'bearer' value")
            bearers.add(bearer)
            if not isinstance(principal, str) or not principal.strip():
                fail(f"{doc_name}: tokens.json[{idx}] missing non-empty string 'principal'")
            if not isinstance(grants, list) or not grants:
                fail(f"{doc_name}: tokens.json[{idx}] missing non-empty 'grants' list")
            for gidx, grant in enumerate(grants):
                if not isinstance(grant, dict):
                    fail(f"{doc_name}: tokens.json[{idx}].grants[{gidx}] must be an object")
                route = grant.get("route")
                access = grant.get("access")
                if not isinstance(route, str) or not route.strip():
                    fail(f"{doc_name}: tokens.json[{idx}].grants[{gidx}] missing 'route'")
                if access not in valid_access:
                    fail(
                        f"{doc_name}: tokens.json[{idx}].grants[{gidx}] invalid access {access!r}; "
                        f"expected one of {sorted(valid_access)}"
                    )
                if route == "*" and access in ("read", "read_write"):
                    has_platform_read = True
                if route != "*":
                    has_scoped_route = True
        if not has_platform_read:
            fail(f"{doc_name}: tokens.json example must include a platform read grant (route '*')")
        if not has_scoped_route:
            fail(f"{doc_name}: tokens.json example must include a scoped tenant grant (route != '*')")


# 1. Packaged chart README.md: all relative links must resolve inside the unpacked chart archive.
chart_readme_path = unpacked / "README.md"
chart_readme = chart_readme_path.read_text()
for match in re.finditer(r"\]\(([^)\s]+)\)", chart_readme):
    href = match.group(1)
    if href.startswith(("http://", "https://", "mailto:", "#")):
        continue
    rel_target = href.split("#", 1)[0]
    if not rel_target:
        continue
    resolved = (chart_readme_path.parent / rel_target).resolve()
    try:
        resolved.relative_to(unpacked)
    except ValueError:
        fail(f"packaged chart README.md contains relative link escaping chart archive: {href}")
    if not resolved.exists():
        fail(f"packaged chart README.md contains broken local relative link: {href}")

# 2. Packaged chart README.md: structural strict-auth, namespace, status, and upgrade backup checks.
validate_tokens_json_examples("packaged chart README.md", chart_readme)
sections = split_sections(chart_readme)
install_sec = sections.get("Install", "")
upgrades_sec = sections.get("Upgrades and Restarts", "")

for want in (
    "deploy/helm/create-peer-tls-secret.sh hourwing-peer-tls monitoring",
    "kubectl create secret generic hourwing-tokens --namespace monitoring --from-file=tokens.json",
    "helm install hourwing",
    "--namespace monitoring",
):
    if want not in install_sec:
        fail(f"packaged chart README.md ## Install lacks: {want}")

install_status_cmds = re.findall(r"`(hourwing status\s+[^`]+)`", install_sec)
if not install_status_cmds or not all("--bearer-token-file" in cmd for cmd in install_status_cmds):
    fail("packaged chart README.md ## Install hourwing status command must include --bearer-token-file")

if "python3 -B tools/backup/online.py --help" not in upgrades_sec:
    fail("packaged chart README.md ## Upgrades and Restarts lacks runnable online.py --help command")
if re.search(r"(?<!tools/backup/)offline\.py", chart_readme):
    fail("packaged chart README.md contains bare offline.py invocation without tools/backup/ path")
if "hourwing status" in upgrades_sec and "--bearer-token-file" not in upgrades_sec:
    fail("packaged chart README.md ## Upgrades and Restarts hourwing status must note --bearer-token-file")

# 3. Rendered NOTES.txt: verify strict/monitoring vs anonymous/default sections and namespaces.
for want in (
    "kubectl -n monitoring rollout status",
    "kubectl -n monitoring port-forward",
    "type: Bearer",
    "credentials_file: /path/to/route-writer.token",
    "Authorization: Bearer",
    '"route": "*"',
    "hourwing status --url http://127.0.0.1:9201 --bearer-token-file /path/to/admin.token",
):
    if want not in strict_notes:
        fail(f"strict NOTES.txt lacks: {want}")

for want in (
    "kubectl -n default rollout status",
    "kubectl -n default port-forward",
    "hourwing status --url http://127.0.0.1:9201",
):
    if want not in anon_notes:
        fail(f"anonymous NOTES.txt lacks: {want}")

for forbidden in ("--bearer-token-file", "credentials_file:", "Authorization: Bearer"):
    if forbidden in anon_notes:
        fail(f"anonymous NOTES.txt unexpectedly contains strict-mode auth requirement: {forbidden}")

# 4. Native archive root README.md (when invoked inside a source checkout): verify bundled entrypoints.
root_readme_path = repo_root / "README.md"
if root_readme_path.is_file():
    root_readme = root_readme_path.read_text()
    validate_tokens_json_examples("README.md", root_readme)
    for required_tool in (
        "deploy/helm/create-peer-tls-secret.sh",
        "tools/backup/online.py",
        "tools/backup/offline.py",
    ):
        if not (repo_root / required_tool).is_file():
            fail(f"repository missing archive tool referenced by README.md: {required_tool}")
    for want in (
        "(deploy/helm/create-peer-tls-secret.sh)",
        "python3 -B tools/backup/online.py --help",
        "python3 -B tools/backup/offline.py --help",
        "helm show readme oci://ghcr.io/hourwing/charts/hourwing",
    ):
        if want not in root_readme:
            fail(f"README.md lacks self-contained native archive guidance: {want}")
    if re.search(r"`offline\.py\s+", root_readme):
        fail("README.md contains bare offline.py command")
    native_status_lines = [
        line for line in root_readme.splitlines()
        if line.strip().startswith("hourwing status --url ")
    ]
    if not native_status_lines or not all("--bearer-token-file" in line for line in native_status_lines):
        fail("README.md strict-mode hourwing status --url example must include --bearer-token-file")
PY

echo "chart checks passed"
