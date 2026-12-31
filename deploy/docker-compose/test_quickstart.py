"""Test the Compose configuration and native entrypoint with a freshly built hourwing on PATH."""

import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import ExitStack
from html.parser import HTMLParser
from http.client import HTTPConnection, HTTPException
from pathlib import Path
from urllib.parse import urljoin

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "bench/product-path"))
from wire import write_payload

PORT_ENV_VARS = ("HOURWING_CONSOLE_PORT", "HOURWING_GRAFANA_PORT", "HOURWING_PROMETHEUS_PORT")
OVERRIDABLE_UI_PORTS = ("18381", "3000", "9090")


def services(overrides=None):
    env = {k: v for k, v in os.environ.items() if k not in PORT_ENV_VARS}
    if overrides:
        env.update(overrides)
    config = subprocess.check_output(
        [
            "docker", "compose",
            "--env-file", os.devnull,
            "-f", HERE / "docker-compose.yml",
            "config", "--format", "json",
        ],
        env=env,
    )
    return json.loads(config)["services"]


def render_nginx_template(console_env):
    template = (HERE / "config/console.nginx.conf.template").read_text(encoding="utf-8")
    pattern = console_env.get("NGINX_ENVSUBST_FILTER", "")
    selected = {
        key: str(value)
        for key, value in console_env.items()
        if not pattern or re.search(pattern, key)
    }
    return re.sub(
        r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}",
        lambda match: selected.get(match.group(1), match.group(0)),
        template,
    )


class _PageLinkParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self._in_launch_tip = False
        self._hero_depth = 0
        self._current_a = None
        self._current_zh_span = None
        self.all_links = []
        self.hero_links = []
        self.all_zh_texts = []
        self.launch_tip_links = []
        self.launch_tip_text_parts = []
        self.launch_tip_p_has_data_zh = False
        self.launch_tip_zh_spans = []

    def handle_starttag(self, tag, attrs):
        attr_map = dict(attrs)
        if "data-zh" in attr_map:
            self.all_zh_texts.append(attr_map["data-zh"])
        if tag == "section":
            classes = attr_map.get("class", "").split()
            if self._hero_depth > 0 or "hero" in classes:
                self._hero_depth += 1
        if tag == "p" and attr_map.get("data-tip") == "launch":
            self._in_launch_tip = True
            self.launch_tip_p_has_data_zh = "data-zh" in attr_map
        elif tag == "span" and self._in_launch_tip and "data-zh" in attr_map:
            self._current_zh_span = {"en": "", "zh": attr_map["data-zh"]}
        elif tag == "a":
            self._current_a = {
                "href": attr_map.get("href", ""),
                "text": "",
                "in_launch": self._in_launch_tip,
                "in_hero": self._hero_depth > 0,
            }

    def handle_endtag(self, tag):
        if tag == "a" and self._current_a is not None:
            entry = (self._current_a["href"], self._current_a["text"].strip())
            self.all_links.append(entry)
            if self._current_a["in_hero"]:
                self.hero_links.append(entry)
            if self._current_a["in_launch"]:
                self.launch_tip_links.append(entry)
            self._current_a = None
        elif tag == "span" and self._current_zh_span is not None:
            self.launch_tip_zh_spans.append((self._current_zh_span["en"].strip(), self._current_zh_span["zh"].strip()))
            self._current_zh_span = None
        elif tag == "p" and self._in_launch_tip:
            self._in_launch_tip = False
        elif tag == "section" and self._hero_depth > 0:
            self._hero_depth -= 1

    def handle_data(self, data):
        if self._current_a is not None:
            self._current_a["text"] += data
        if self._current_zh_span is not None:
            self._current_zh_span["en"] += data
        if self._in_launch_tip:
            self.launch_tip_text_parts.append(data)


def parse_html_links(html):
    parser = _PageLinkParser()
    parser.feed(html)
    return parser


def stop(process):
    if process.poll() is None:
        process.kill()
    process.wait(timeout=10)


def http_response(port, path, body=None):
    conn = HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        headers = {"Content-Encoding": "snappy", "Content-Type": "application/x-protobuf"}
        conn.request("GET" if body is None else "POST", path, body, headers)
        response = conn.getresponse()
        return response.status, response.read(), dict(response.getheaders())
    finally:
        conn.close()


def http(port, path, body=None):
    status, payload, _ = http_response(port, path, body)
    return status, payload


def eventually(check):
    deadline = time.monotonic() + 40
    while True:
        try:
            check()
            return
        except (AssertionError, OSError, HTTPException):
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.15)


class Quickstart(unittest.TestCase):
    def test_compose_defaults(self):
        config = services()
        ports = [port for service in config.values() for port in service.get("ports", [])]
        self.assertCountEqual([p["published"] for p in ports],
                              ["9200", "9201", "9202", "9203", "9090", "3000", "18381"])
        for port in ports:
            self.assertEqual(port.get("host_ip"), "127.0.0.1", port)
        console = config["console"]
        self.assertEqual(console["depends_on"]["hourwing-gateway"]["condition"], "service_healthy")
        [assets] = [volume for volume in console["volumes"] if volume["target"] == "/srv/hourwing-ui"]
        self.assertTrue(assets["read_only"])
        self.assertEqual(Path(assets["source"]).resolve(), HERE / "console")
        from sync_ui import ASSETS
        for name in ASSETS:
            self.assertTrue((HERE / "console" / name).is_file(), name)
        [report] = [volume for volume in console["volumes"] if volume["target"] == "/srv/report.json"]
        self.assertTrue(report["read_only"])
        self.assertEqual(json.loads(Path(report["source"]).read_bytes())["schema_version"], 2)
        self.assertIn(b"<body data-readonly>", (HERE / "console/index.html").read_bytes())
        grafana = config["grafana"]["environment"]
        self.assertEqual(grafana["GF_AUTH_ANONYMOUS_ENABLED"], "true")
        self.assertEqual(grafana["GF_AUTH_ANONYMOUS_ORG_ROLE"], "Viewer")
        self.assertEqual(grafana["GF_AUTH_DISABLE_LOGIN_FORM"], "false")
        self.assertTrue(any(volume["source"] == "grafana-data" and volume["target"] == "/var/lib/grafana"
                            for volume in config["grafana"]["volumes"]))
        certs = config["hourwing-certs"]
        self.assertEqual(certs["entrypoint"], ["hourwing", "cert", "--out", "/etc/hourwing/tls"])
        self.assertEqual(certs["network_mode"], "none")
        for name in ("hourwing-1", "hourwing-2", "hourwing-3", "hourwing-gateway"):
            tls = [v for v in config[name]["volumes"] if v["target"] == "/etc/hourwing/tls"]
            self.assertEqual(len(tls), 1, name)
            self.assertTrue(tls[0]["read_only"], name)
            self.assertEqual(config[name]["environment"]["HOURWING_ALLOW_ANONYMOUS"], "true", name)
        for node in range(1, 4):
            name = f"hourwing-{node}"
            self.assertEqual(config[name]["depends_on"]["hourwing-certs"]["condition"],
                             "service_completed_successfully")
            self.assertEqual(config["hourwing-gateway"]["depends_on"][name]["condition"], "service_healthy")
            self.assertFalse(config[name]["environment"].get("HOURWING_RETENTION_PERIOD"))
        self._assert_portal_entry(config, "18381", "3000")

    def _assert_portal_entry(self, config, console_port, grafana_port):
        console = config["console"]
        self.assertEqual(console["ports"][0]["host_ip"], "127.0.0.1")
        self.assertEqual(console["ports"][0]["target"], 8080)
        self.assertEqual(console["ports"][0]["published"], console_port)
        self.assertEqual(console["environment"]["HOURWING_GRAFANA_PORT"], grafana_port)
        rendered_nginx = render_nginx_template(console["environment"])
        self.assertNotIn("${HOURWING_", rendered_nginx)
        self.assertIn("listen 8080;", rendered_nginx)
        self.assertIn("try_files /portal.html =404;", rendered_nginx)
        self.assertIn(f"rewrite ^/grafana(/.*)$ http://localhost:{grafana_port}$1 redirect;", rendered_nginx)
        self.assertIn("limit_except GET { deny all; }", rendered_nginx)
        self.assertIn("location / { return 404; }", rendered_nginx)

        portal_html = (HERE / "console/portal.html").read_text(encoding="utf-8")
        portal = parse_html_links(portal_html)
        self.assertEqual(len(portal.launch_tip_links), 1)
        tip_href, tip_label = portal.launch_tip_links[0]
        self.assertTrue(tip_href.startswith("/") and not tip_href.startswith("//"), tip_href)
        for origin in (f"http://localhost:{console_port}/", f"http://127.0.0.1:{console_port}/"):
            self.assertEqual(urljoin(origin, tip_href), f"{origin.rstrip('/')}/console/#query")
        self.assertIn("/console/", tip_label)
        tip_text = "".join(portal.launch_tip_text_parts)
        tip_zh_text = "".join(zh for _, zh in portal.launch_tip_zh_spans)
        for fixed_port in OVERRIDABLE_UI_PORTS:
            self.assertNotIn(fixed_port, tip_text)
            self.assertNotIn(fixed_port, tip_zh_text)
        self.assertNotIn("18381", tip_label)
        self.assertIn("HOURWING_CONSOLE_PORT", tip_text)
        self.assertIn("HOURWING_CONSOLE_PORT", tip_zh_text)
        self.assertFalse(portal.launch_tip_p_has_data_zh)
        self.assertTrue(portal.launch_tip_zh_spans)
        for en_text, zh_text in portal.launch_tip_zh_spans:
            self.assertTrue(en_text and zh_text, (en_text, zh_text))
        hero_console_links = [href for href, _ in portal.hero_links if "/console/" in href]
        self.assertEqual(len(hero_console_links), 1, portal.hero_links)
        hero_href = hero_console_links[0]
        self.assertTrue(hero_href.startswith("/") and not hero_href.startswith("//"), hero_href)
        for origin in (f"http://localhost:{console_port}/", f"http://127.0.0.1:{console_port}/"):
            self.assertEqual(urljoin(origin, hero_href), f"{origin.rstrip('/')}/console/#query")
        portal_hrefs = {href for href, _ in portal.all_links}
        for route in ("/", "/bench/", "/console/", "/grafana/", "/console/#query"):
            self.assertIn(route, portal_hrefs)

        hardcoded = re.compile(
            r"https?://(?:localhost|127\.0\.0\.1):(?:" + "|".join(OVERRIDABLE_UI_PORTS) + r")\b"
        )
        hardcoded_host_port = re.compile(
            r"(?:localhost|127\.0\.0\.1):(?:" + "|".join(OVERRIDABLE_UI_PORTS) + r")\b"
        )
        for page in ("portal.html", "console.html", "index.html"):
            parsed = parse_html_links((HERE / "console" / page).read_text(encoding="utf-8"))
            for href, label in parsed.all_links:
                self.assertIsNone(hardcoded.search(href), f"{page} link hardcodes UI port: {href}")
                self.assertIsNone(hardcoded_host_port.search(label), f"{page} label hardcodes UI port: {label}")
            for zh_attr in parsed.all_zh_texts:
                self.assertIsNone(hardcoded_host_port.search(zh_attr), f"{page} data-zh hardcodes UI port: {zh_attr}")

    def test_compose_port_overrides(self):
        config = services({
            "HOURWING_CONSOLE_PORT": "28381",
            "HOURWING_GRAFANA_PORT": "13000",
            "HOURWING_PROMETHEUS_PORT": "19090",
        })
        ports = [port for service in config.values() for port in service.get("ports", [])]
        self.assertCountEqual([p["published"] for p in ports],
                              ["9200", "9201", "9202", "9203", "19090", "13000", "28381"])
        for port in ports:
            self.assertEqual(port.get("host_ip"), "127.0.0.1", port)
        self._assert_portal_entry(config, "28381", "13000")

    def test_console_mobile_table_css_contract(self):
        css = (HERE / "console/console.css").read_text(encoding="utf-8")
        table_wrap = re.search(r"\.table-wrap\s*\{([^}]*)\}", css)
        self.assertIsNotNone(table_wrap)
        self.assertRegex(table_wrap.group(1), r"scroll-margin-top:\s*[1-9]\d*px")
        self.assertRegex(table_wrap.group(1), r"padding-right:\s*[1-9]\d*px")
        mobile_block = re.search(r"@media\s*\(max-width:\s*760px\)\s*\{([\s\S]*?)\n\}", css)
        self.assertIsNotNone(mobile_block)
        self.assertRegex(
            mobile_block.group(1),
            r"\.header-inner,\s*\.wrap\s*\{\s*width:\s*calc\(100%\s*-\s*32px\);\s*\}",
        )

    @unittest.skipUnless(os.environ.get("HOURWING_TEST_NGINX") == "1", "requires a local Docker daemon")
    def test_local_site_with_nginx(self):
        cases = (
            (None, "18381", "3000"),
            ({"HOURWING_CONSOLE_PORT": "28381", "HOURWING_GRAFANA_PORT": "13000"}, "28381", "13000"),
        )
        assets = HERE / "console"
        for overrides, console_port, grafana_port in cases:
            with self.subTest(console_port=console_port, grafana_port=grafana_port):
                config = services(overrides)["console"]
                command = ["docker", "run", "--detach", "--rm", "--add-host", "hourwing-gateway:127.0.0.1",
                           "--publish", "127.0.0.1::8080"]
                for key, value in config["environment"].items():
                    command.extend(["--env", f"{key}={value}"])
                for volume in config["volumes"]:
                    self.assertTrue(volume["read_only"])
                    command.extend(["--volume", f'{volume["source"]}:{volume["target"]}:ro'])
                container = subprocess.check_output(command + [config["image"]], text=True).strip()
                try:
                    address = subprocess.check_output(["docker", "port", container, "8080/tcp"], text=True).strip()
                    host, port = address.split(":")
                    self.assertEqual(host, "127.0.0.1")
                    port = int(port)
                    eventually(lambda: self.assertEqual(http(port, "/")[0], 200))
                    paths = {"/": "portal.html", "/portal.css": "portal.css", "/portal.js": "portal.js",
                             "/bench/": "index.html", "/bench/evolution.js": "evolution.js", "/bench/live.css": "live.css",
                             "/console/": "console.html", "/console/console.js": "console.js", "/console/console.css": "console.css"}
                    for route, name in paths.items():
                        with self.subTest(route=route):
                            self.assertEqual(http(port, route), (200, (assets / name).read_bytes()))
                    root_html = http(port, "/")[1].decode("utf-8")
                    tip_href, _ = parse_html_links(root_html).launch_tip_links[0]
                    self.assertEqual(urljoin(f"http://localhost:{console_port}/", tip_href),
                                     f"http://localhost:{console_port}/console/#query")
                    [report] = [volume for volume in config["volumes"] if volume["target"] == "/srv/report.json"]
                    self.assertEqual(http(port, "/bench/api/evolution"), (200, Path(report["source"]).read_bytes()))
                    redir_status, _, redir_headers = http_response(port, "/grafana/")
                    self.assertEqual(redir_status, 302)
                    self.assertEqual(redir_headers.get("Location"), f"http://localhost:{grafana_port}/")
                    self.assertEqual(http(port, "/bench/api/run", b"{}")[0], 404)
                    self.assertEqual(http(port, "/api/v1/write", b"")[0], 404)
                finally:
                    subprocess.check_call(["docker", "stop", "--timeout", "3", container], stdout=subprocess.DEVNULL)

    def test_interrupted_first_boot_and_retention_change(self):
        binary = shutil.which("hourwing")
        self.assertIsNotNone(binary, "put the newly built hourwing on PATH")
        config = services()
        manifest = json.loads((HERE / "config/cluster.json").read_text())
        self.assertEqual(manifest["retention_period"], "7d")
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as cleanup:
            root = Path(tmp)
            # Pin one build across every restart, including on a shared Cargo target directory.
            shutil.copy2(binary, root / "hourwing")
            sockets = [cleanup.enter_context(socket.create_server(("127.0.0.1", 0))) for _ in range(7)]
            ports = [s.getsockname()[1] for s in sockets]
            manifest["peers"] = {str(i): f"127.0.0.1:{port}" for i, port in enumerate(ports[:3], 1)}
            config_path = root / "cluster.json"
            config_path.write_text(json.dumps(manifest))
            base_env = {k: v for k, v in os.environ.items() if not k.startswith("HOURWING_")}
            base_env["PATH"] = str(root) + os.pathsep + os.environ["PATH"]
            tls = root / "tls"
            subprocess.run([root / "hourwing", "cert", "--out", tls], check=True, capture_output=True)
            names = ["hourwing-1", "hourwing-2", "hourwing-3", "hourwing-gateway"]
            identities = ["node-1", "node-2", "node-3", "gateway"]
            envs = [
                {
                    **base_env,
                    **config[name]["environment"],
                    "HOURWING_CONFIG": str(config_path),
                    "HOURWING_MEMORY_PERCENT": "50",
                    "HOURWING_MEMORY_BUDGET_MIB": "128",
                    "HOURWING_LABEL_CACHE_MIB": "2",
                    "HOURWING_PEER_TLS_DIR": str(tls / identity),
                    "HOURWING_DATA_DIR": str(root / name),
                    "HOURWING_LISTEN": f"127.0.0.1:{port}",
                }
                for name, identity, port in zip(names, identities, ports[3:])
            ]

            def rejected(env, message):
                result = subprocess.run(
                    [HERE / "entrypoint.sh"], env=env, cwd=root, capture_output=True, text=True, timeout=15
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)

            def raft_summary(node_dir):
                result = subprocess.run(
                    [root / "hourwing", "offline-raft-check", "--summary"],
                    cwd=node_dir, env=base_env, capture_output=True, timeout=15,
                )
                self.assertEqual(result.returncode, 0, result.stderr[-800:])
                state = json.loads(result.stdout)
                self.assertIsInstance(state, dict)
                self.assertEqual(state.keys(), {"log_empty", "vote", "committed"})
                self.assertIsInstance(state["log_empty"], bool)
                return state

            rejected(dict(envs[0], HOURWING_MEMORY_PERCENT="100"), "--memory-percent")
            rejected(dict(envs[0], HOURWING_MEMORY_BUDGET_MIB="0"), "--memory-budget-mib")
            # Node 1 enrolls its disk, then fails to bind the reserved peer port.
            rejected(envs[0], "bind tablet RPC")
            disk = root / names[0]
            self.assertTrue((disk / "tablet-enrolled").is_file())
            raft = disk / "raft-state.json"
            self.assertIs(raft_summary(disk)["log_empty"], True)
            # A retry must still reject another node's TLS identity or missing enrolled Raft state.
            rejected(dict(envs[0], HOURWING_PEER_TLS_DIR=str(tls / "node-2")), "node-1.hourwing")
            raft.rename(root / "saved-raft")
            rejected(envs[0], "open raft-state.json")
            self.assertFalse(raft.exists())
            (root / "saved-raft").rename(raft)
            # Without the opt-in, a process refuses anonymous access outside loopback before binding.
            rejected(dict(envs[3], HOURWING_LISTEN="0.0.0.0:0", HOURWING_ALLOW_ANONYMOUS=""),
                     "refusing anonymous HTTP access on 0.0.0.0:0")
            for sock in sockets:
                sock.close()

            def metric(name, port):
                status, body = http(port, "/metrics")
                self.assertEqual(status, 200)
                values = [float(line.split()[1]) for line in body.decode().splitlines()
                          if line.startswith(name + " ")]
                self.assertEqual(len(values), 1, name)
                return values[0]

            def start(days):
                children = []
                for name, env, port in zip(names, envs, ports[3:]):
                    log = root / f"{name}-{days}.log"
                    with log.open("wb") as output:
                        proc = subprocess.Popen(
                            [HERE / "entrypoint.sh"], cwd=root, env=env, stdout=output, stderr=subprocess.STDOUT
                        )
                    cleanup.callback(stop, proc)
                    children.append((proc, port, log))

                def ready():
                    for proc, port, log in children:
                        if proc.poll() is not None:
                            raise RuntimeError(log.read_text())
                        status, body = http(port, "/-/ready")
                        self.assertEqual(status, 200, body)

                try:
                    eventually(ready)
                except (AssertionError, OSError, HTTPException) as error:
                    details = []
                    for name, (_, _, log) in zip(names, children):
                        state = None
                        if name != "hourwing-gateway":
                            try:
                                state = raft_summary(root / name)
                            except (AssertionError, OSError, ValueError, subprocess.SubprocessError) as exc:
                                state = f"Raft summary failed: {exc}"
                        try:
                            tail = log.read_text(errors="replace")[-800:]
                        except OSError as exc:
                            tail = f"log read failed: {exc}"
                        details.append((name, state, tail))
                    self.fail(f"readiness failed: {error}; nodes: {details}")
                for port in ports[3:]:
                    self.assertEqual(metric("hourwing_memory_percent", port), 50)
                    self.assertEqual(metric("hourwing_memory_target_bytes", port), 128 << 20)
                for port in ports[3:6]:
                    self.assertEqual(metric("hourwing_label_cache_budget_bytes", port), 2 << 20)
                    self.assertEqual(metric("hourwing_storage_retention_period_seconds", port), days * 86400)
                status, body = http(ports[6], "/api/v1/status/cluster")
                self.assertEqual(status, 200)
                gateway = json.loads(body)["data"]["self"]
                self.assertEqual(gateway["role"], "gateway")
                self.assertEqual(gateway["self_monitoring"]["enabled"], manifest["self_monitoring"])
                return [proc for proc, _, _ in children]

            def write_sample(timestamp, value):
                payload = write_payload([({"__name__": "quickstart_probe"}, timestamp, value)])
                code, body = http(ports[3], "/r/smoke/api/v1/write", payload)
                self.assertEqual(code, 204, body)

            def check_values(timestamp, expected):
                path = f"/r/smoke/api/v1/query?query=quickstart_probe&time={timestamp}"
                for port in (ports[4], ports[6]):  # Node 2 and the stateless gateway
                    status, body = http(port, path)
                    self.assertEqual(status, 200, body)
                    values = [float(row["value"][1]) for row in json.loads(body)["data"]["result"]]
                    self.assertEqual(values, expected)

            first = start(7)
            now = int(time.time())
            eventually(lambda: write_sample(now, 42))
            eventually(lambda: check_values(now, [42]))
            for proc in first:
                stop(proc)
            manifest["retention_period"] = "30d"
            manifest["self_monitoring"] = False
            config_path.write_text(json.dumps(manifest))
            start(30)
            eventually(lambda: check_values(now, [42]))

            def maintenance_total(counter):
                return sum(metric("hourwing_tablet_maintenance_" + counter, port) for port in ports[3:6])

            # With the telemetry writer disabled, two more checkpointed rows account for
            # both replicas of the day-eight sample. Keep the expiry control in a later part.
            eventually(lambda: self.assertEqual(maintenance_total("pending_durable_staging_rows"), 0))
            previous = maintenance_total("checkpoint_rows_total")
            eight_days_ago = now - 8 * 86400
            eventually(lambda: write_sample(eight_days_ago, 8))
            eventually(lambda: self.assertGreaterEqual(maintenance_total("checkpoint_rows_total"), previous + 2))
            thirty_one_days_ago = now - 31 * 86400
            eventually(lambda: write_sample(thirty_one_days_ago, 31))
            eventually(lambda: self.assertGreaterEqual(maintenance_total("expired_parts_total"), 2))
            eventually(lambda: check_values(thirty_one_days_ago, []))
            eventually(lambda: check_values(eight_days_ago, [8]))


if __name__ == "__main__":
    unittest.main()
