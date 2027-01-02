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
python3 -B - "$unpacked" "$pkg_tmp/strict-notes.yaml" "$pkg_tmp/anon-notes.yaml" "$repo_root" "$pkg_tmp" <<'PY'
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path

unpacked = Path(sys.argv[1]).resolve()
strict_notes = Path(sys.argv[2]).read_text()
anon_notes = Path(sys.argv[3]).read_text()
repo_root = Path(sys.argv[4]).resolve()
pkg_tmp = Path(sys.argv[5]).resolve()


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


def collect_tokens_json_errors(doc_name: str, text: str) -> list[str]:
    errors: list[str] = []
    blocks = re.findall(r"^[ \t]*```json[ \t]*\n(.*?)\n[ \t]*```", text, flags=re.DOTALL | re.MULTILINE)
    token_arrays = []
    for raw in blocks:
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:
            if "bearer" in raw or "grants" in raw:
                errors.append(f"{doc_name}: invalid JSON in tokens.json example: {exc}")
            continue
        if isinstance(parsed, list) and parsed and all(isinstance(item, dict) for item in parsed):
            if any("grants" in item or "bearer" in item for item in parsed):
                token_arrays.append(parsed)
    if not token_arrays:
        errors.append(f"{doc_name}: lacks a parseable fenced JSON tokens.json example")
        return errors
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
                errors.append(f"{doc_name}: tokens.json[{idx}] missing non-empty string 'bearer'")
            elif bearer in bearers:
                errors.append(f"{doc_name}: tokens.json[{idx}] duplicate 'bearer' value")
            else:
                bearers.add(bearer)
            if not isinstance(principal, str) or not principal.strip():
                errors.append(f"{doc_name}: tokens.json[{idx}] missing non-empty string 'principal'")
            if not isinstance(grants, list) or not grants:
                errors.append(f"{doc_name}: tokens.json[{idx}] missing non-empty 'grants' list")
                continue
            for gidx, grant in enumerate(grants):
                if not isinstance(grant, dict):
                    errors.append(f"{doc_name}: tokens.json[{idx}].grants[{gidx}] must be an object")
                    continue
                route = grant.get("route")
                access = grant.get("access")
                if not isinstance(route, str) or not route.strip():
                    errors.append(f"{doc_name}: tokens.json[{idx}].grants[{gidx}] missing 'route'")
                if access not in valid_access:
                    errors.append(
                        f"{doc_name}: tokens.json[{idx}].grants[{gidx}] invalid access {access!r}; "
                        f"expected one of {sorted(valid_access)}"
                    )
                if route == "*" and access in ("read", "read_write"):
                    has_platform_read = True
                if isinstance(route, str) and route.strip() and route != "*":
                    has_scoped_route = True
        if not has_platform_read:
            errors.append(f"{doc_name}: tokens.json example must include a platform read grant (route '*')")
        if not has_scoped_route:
            errors.append(f"{doc_name}: tokens.json example must include a scoped tenant grant (route != '*')")
    return errors


def validate_tokens_json_examples(doc_name: str, text: str) -> None:
    errors = collect_tokens_json_errors(doc_name, text)
    if errors:
        fail("\n".join(errors))


def clean_env(home_dir: Path, tmp_dir: Path) -> dict[str, str]:
    home_dir.mkdir(parents=True, exist_ok=True)
    tmp_dir.mkdir(parents=True, exist_ok=True)
    return {
        "PATH": "/usr/bin:/bin",
        "HOME": str(home_dir),
        "TMPDIR": str(tmp_dir),
        "LC_ALL": "C",
    }


def run_backup_help_checks(unpacked_native: Path, env: dict[str, str]) -> None:
    online_required = [
        ("cut", "--bearer-token-file"),
        ("export-node", "--snapshot"),
        ("assemble", "--config"),
        ("verify", "--sha256"),
        ("restore-plan", "--sha256"),
        ("restore", "--isolation"),
        ("restore", "--new-tls-dir"),
        ("cleanup", "--receipt-sha256"),
    ]
    for sub, flag in online_required:
        proc = subprocess.run(
            ["python3", "-B", "tools/backup/online.py", sub, "--help"],
            cwd=unpacked_native,
            env=env,
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            fail(f"unpacked online.py {sub} --help exited {proc.returncode}: {proc.stderr.strip()}")
        if flag not in proc.stdout:
            fail(f"unpacked online.py {sub} --help output missing documented flag {flag}")
        if ("--hourwing-bin" in proc.stdout) != (sub not in ("cut", "export-node")):
            fail(f"unexpected --hourwing-bin support for online.py {sub}")

    offline_required = [
        ("create", "--stopped"),
        ("verify", "--sha256"),
        ("restore-plan", "--sha256"),
        ("restore", "--backup"),
    ]
    for sub, flag in offline_required:
        proc = subprocess.run(
            ["python3", "-B", "tools/backup/offline.py", sub, "--help"],
            cwd=unpacked_native,
            env=env,
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            fail(f"unpacked offline.py {sub} --help exited {proc.returncode}: {proc.stderr.strip()}")
        if flag not in proc.stdout:
            fail(f"unpacked offline.py {sub} --help output missing documented flag {flag}")

    helper_sh = unpacked_native / "deploy/helm/create-peer-tls-secret.sh"
    if not helper_sh.is_file() or not os.access(helper_sh, os.X_OK):
        fail(f"unpacked helper script missing or not executable: {helper_sh}")
    proc = subprocess.run(
        ["/bin/sh", "-n", "./deploy/helm/create-peer-tls-secret.sh"],
        cwd=unpacked_native,
        env=env,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        fail(f"unpacked create-peer-tls-secret.sh syntax check failed: {proc.stderr.strip()}")


def validate_native_readme(
    doc_label: str,
    readme_path: Path,
    package_root: Path,
    query_503_prefix: str = "| Query `503`",
) -> None:
    if not readme_path.is_file():
        fail(f"{doc_label} missing: {readme_path}")
    native_readme = readme_path.read_text()
    errors = collect_tokens_json_errors(doc_label, native_readme)
    for required_tool in (
        "deploy/helm/create-peer-tls-secret.sh",
        "tools/backup/online.py",
        "tools/backup/offline.py",
    ):
        if not (package_root / required_tool).is_file():
            errors.append(f"{doc_label}: missing archive tool {required_tool} under {package_root}")
    for want in (
        "(deploy/helm/create-peer-tls-secret.sh)",
        "HOURWING=./hourwing ./deploy/helm/create-peer-tls-secret.sh hourwing-peer-tls monitoring",
        "`docs/`",
        "python3 -B tools/backup/online.py <subcommand> --help",
        "python3 -B tools/backup/offline.py <subcommand> --help",
        "helm show readme oci://ghcr.io/hourwing/charts/hourwing",
    ):
        if want not in native_readme:
            errors.append(f"{doc_label} lacks self-contained native archive guidance: {want}")
    if re.search(r"`offline\.py\s+", native_readme):
        errors.append(f"{doc_label} contains bare offline.py command")
    q503_rows = [line for line in native_readme.splitlines() if line.startswith(query_503_prefix)]
    if not q503_rows:
        errors.append(f"{doc_label} missing Query 503 table row ({query_503_prefix})")
    for row in q503_rows:
        if "`./hourwing status --json`" not in row:
            errors.append(f"{doc_label} Query 503 row must use `./hourwing status --json`: {row}")
        if "`hourwing status --json`" in row:
            errors.append(f"{doc_label} Query 503 row contains bare `hourwing status --json`: {row}")
        if "--bearer-token-file" not in row:
            errors.append(f"{doc_label} Query 503 row must include --bearer-token-file for strict mode: {row}")
    native_status_lines = [
        line.strip() for line in native_readme.splitlines()
        if re.match(r"^(?:\./)?hourwing status --url ", line.strip())
    ]
    if not native_status_lines:
        errors.append(f"{doc_label} lacks strict-mode ./hourwing status --url example")
    for line in native_status_lines:
        if not line.startswith("./hourwing status --url "):
            errors.append(f"{doc_label} native status command must use explicit ./hourwing: {line}")
        if "--bearer-token-file" not in line:
            errors.append(f"{doc_label} strict-mode status example must include --bearer-token-file: {line}")
    if errors:
        fail("\n".join(errors))


def check_native_commands(root: Path, env: dict[str, str]) -> None:
    def expect_error(argv: list[str], message: str, **extra_env: str) -> None:
        result = subprocess.run(argv, cwd=root, env={**env, **extra_env},
                                capture_output=True, text=True, timeout=10)
        if result.returncode != 1 or message not in result.stderr:
            fail(f"{argv}: expected exit 1 with {message!r}, got {result.returncode}: {result.stderr.strip()}")

    # Stop before the HTTP request, even on a host with a running cluster.
    readme = (root / "README.md").read_text()
    status = "./hourwing status --json"
    if not any(line.startswith("| Query `503`") and f"`{status}`" in line for line in readme.splitlines()):
        fail(f"unpacked README.md Query 503 row must use {status}")
    expect_error([*status.split(), "--bearer-token-file", "../missing.token"], "read bearer token file")

    # Both failed lookup and a rejected backup exit 1. Check which validation ran.
    (root.parent / "empty-input").mkdir(mode=0o700)
    (root.parent / "new-tls").mkdir(mode=0o700)
    online = ["python3", "-B", "tools/backup/online.py"]
    assemble = [*online, "assemble", "--receipt", "../missing-receipt", "--receipt-sha256", "0" * 64,
                "--node-dir", "1=../empty-input", "--config", "../missing-config", "--backup", "../assembled"]
    restore_args = [*online, "restore", "--sha256", "0" * 64, "--out", "../out",
                    "--isolation", "isolated-network", "--new-tls-dir", "../new-tls"]
    restore = [*restore_args, "--backup", "../empty-input"]
    binary = str(root / "hourwing")
    for argv, next_error in ((assemble, "filesystem error (ENOENT)"), (restore, "invalid online backup layout")):
        expect_error(argv, "hourwing binary not found for backup-inspect")
        expect_error([*argv, "--hourwing-bin", binary], next_error)
        expect_error(argv, next_error, HOURWING_BIN=binary)
    expect_error([*restore, "--hourwing-bin", "README.md"], "binary is not executable", HOURWING_BIN=binary)
    expect_error([*restore_args, "--backup", ".", "--hourwing-bin", binary],
                 "refusing to execute a binary located inside a backup")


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

# 2. Packaged chart README.md: strict-auth, namespace, explicit ./hourwing, and subcommand help checks.
validate_tokens_json_examples("packaged chart README.md", chart_readme)
sections = split_sections(chart_readme)
install_sec = sections.get("Install", "")
upgrades_sec = sections.get("Upgrades and Restarts", "")

for want in (
    "HOURWING=./hourwing ./deploy/helm/create-peer-tls-secret.sh hourwing-peer-tls monitoring",
    "kubectl create secret generic hourwing-tokens --namespace monitoring --from-file=tokens.json",
    "helm install hourwing",
    "--namespace monitoring",
):
    if want not in install_sec:
        fail(f"packaged chart README.md ## Install lacks: {want}")

install_status_cmds = re.findall(r"`((?:\./)?hourwing status\s+[^`]+)`", install_sec)
if not install_status_cmds:
    fail("packaged chart README.md ## Install lacks ./hourwing status command")
for cmd in install_status_cmds:
    if not cmd.startswith("./hourwing status "):
        fail(f"packaged chart README.md ## Install status command must use explicit ./hourwing: {cmd}")
    if "--bearer-token-file" not in cmd:
        fail(f"packaged chart README.md ## Install hourwing status command must include --bearer-token-file: {cmd}")

if "python3 -B tools/backup/online.py <subcommand> --help" not in upgrades_sec:
    fail("packaged chart README.md ## Upgrades and Restarts must reference per-subcommand online.py <subcommand> --help")
for want in ('`--hourwing-bin "$PWD/hourwing"`', '`export HOURWING_BIN="$PWD/hourwing"`',
             "`cut` and `export-node`", "`assemble`, `verify`, `cleanup`, `restore-plan`, and `restore`"):
    if want not in upgrades_sec:
        fail(f"packaged chart README.md lacks native backup guidance: {want}")
if re.search(r"(?<!tools/backup/)offline\.py", chart_readme):
    fail("packaged chart README.md contains bare offline.py invocation without tools/backup/ path")
upgrade_status_cmds = re.findall(r"`((?:\./)?hourwing status\s+[^`]+)`", upgrades_sec)
if not upgrade_status_cmds or not all(cmd.startswith("./hourwing status ") for cmd in upgrade_status_cmds):
    fail("packaged chart README.md ## Upgrades and Restarts status command must use explicit ./hourwing")
if "--bearer-token-file" not in upgrades_sec:
    fail("packaged chart README.md ## Upgrades and Restarts hourwing status must note --bearer-token-file")

# 3. Rendered NOTES.txt: verify strict/monitoring vs anonymous/default sections, namespaces, and ./hourwing.
for want in (
    "kubectl -n monitoring rollout status",
    "kubectl -n monitoring port-forward",
    "type: Bearer",
    "credentials_file: /path/to/route-writer.token",
    "Authorization: Bearer",
    '"route": "*"',
    "./hourwing status --url http://127.0.0.1:9201 --bearer-token-file /path/to/admin.token",
):
    if want not in strict_notes:
        fail(f"strict NOTES.txt lacks: {want}")

for want in (
    "kubectl -n default rollout status",
    "kubectl -n default port-forward",
    "./hourwing status --url http://127.0.0.1:9201",
):
    if want not in anon_notes:
        fail(f"anonymous NOTES.txt lacks: {want}")

for forbidden in ("--bearer-token-file", "credentials_file:", "Authorization: Bearer"):
    if forbidden in anon_notes:
        fail(f"anonymous NOTES.txt unexpectedly contains strict-mode auth requirement: {forbidden}")

# 4. Native archive verification:
#    - When HOURWING_NATIVE_ARCHIVE is set, unpack and validate the ACTUAL archive's README.md,
#      ./hourwing binary, and bundled tools (never substituting source-tree README.md).
#    - Otherwise (CI/chart mode), validate the source-tree README.md, README.zh-CN.md,
#      and staged archive tools.
env = clean_env(pkg_tmp / "clean-home", pkg_tmp / "clean-tmp")
native_archive = os.environ.get("HOURWING_NATIVE_ARCHIVE", "").strip()
if native_archive:
    archive_path = Path(native_archive)
    if not archive_path.is_file():
        fail(f"HOURWING_NATIVE_ARCHIVE not found: {archive_path}")
    real_dir = pkg_tmp / "real-native-unpack"
    real_dir.mkdir(parents=True)
    with tarfile.open(archive_path, "r:gz") as tf:
        members = tf.getmembers()
        for m in members:
            parts = Path(m.name).parts
            if len(parts) <= 1:
                continue
            m.name = str(Path(*parts[1:]))
            tf.extract(m, real_dir)
    validate_native_readme("unpacked native archive README.md", real_dir / "README.md", real_dir)
    bin_path = real_dir / "hourwing"
    if not bin_path.is_file() or not os.access(bin_path, os.X_OK):
        fail(f"real native archive missing executable ./hourwing: {bin_path}")
    chart_yaml = (unpacked / "Chart.yaml").read_text()
    app_match = re.search(r'^appVersion:\s*"?([^"\n]+)"?\s*$', chart_yaml, flags=re.MULTILINE)
    if not app_match:
        fail("Chart.yaml missing appVersion")
    expected_prefix = f"hourwing {app_match.group(1)} "
    ver = subprocess.run(["./hourwing", "--version"], cwd=real_dir, env=env, capture_output=True, text=True)
    if ver.returncode != 0 or not ver.stdout.startswith(expected_prefix):
        fail(f"real unpacked ./hourwing --version failed or mismatched {expected_prefix!r}: rc={ver.returncode} out={ver.stdout!r} err={ver.stderr!r}")
    st = subprocess.run(["./hourwing", "status", "--help"], cwd=real_dir, env=env, capture_output=True, text=True)
    if st.returncode != 0:
        fail(f"real unpacked ./hourwing status --help exited {st.returncode}: {st.stderr.strip()}")
    st_text = st.stdout + st.stderr
    for flag in ("--url", "--json", "--bearer-token-file"):
        if flag not in st_text:
            fail(f"real unpacked ./hourwing status --help missing documented flag {flag}")
    run_backup_help_checks(real_dir, env)
    check_native_commands(real_dir, env)
else:
    root_readme_path = repo_root / "README.md"
    if root_readme_path.is_file():
        validate_native_readme("README.md", root_readme_path, repo_root, query_503_prefix="| Query `503`")
        root_readme_zh_path = repo_root / "README.zh-CN.md"
        if not root_readme_zh_path.is_file():
            fail(f"README.zh-CN.md missing alongside README.md: {root_readme_zh_path}")
        validate_native_readme("README.zh-CN.md", root_readme_zh_path, repo_root, query_503_prefix="| 查询 `503`")
        stage = pkg_tmp / "native-scripts-unpack"
        (stage / "tools/backup").mkdir(parents=True)
        (stage / "deploy/helm").mkdir(parents=True)
        for rel, mode in (
            ("tools/backup/online.py", 0o644),
            ("tools/backup/offline.py", 0o644),
            ("deploy/helm/create-peer-tls-secret.sh", 0o755),
        ):
            dst_file = stage / rel
            shutil.copy2(repo_root / rel, dst_file)
            dst_file.chmod(mode)
        run_backup_help_checks(stage, env)
PY

echo "chart checks passed"
