# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in **Hourwing** (such as tenant isolation bypass across `RouteKey`, authentication/peer-RPC flaws, memory safety issues, or DoS vectors in Remote Write / PromQL parsing), please **do not** disclose it in a public GitHub issue.

Instead, report it privately via GitHub Security Advisories on the repository (or contact the maintainers directly) with:

- A clear description of the vulnerability and affected component/version.
- Minimal reproduction steps or proof-of-concept payload.
- Estimated impact (e.g., cross-tenant data leak, unauthorized RPC access, crash).

We aim to acknowledge reports within **72 hours** and coordinate a fix and disclosure timeline with you.

## Deployment Hardening Checklist

- **Peer RPC Identities (`--peer-tls-dir`)**: All node-to-node and gateway-to-node traffic is TLS 1.3 with mandatory client certificates from a per-cluster CA (`hourwing cert --out DIR`, ECDSA P-256). Each storage node holds only its own `node-N/` directory and each gateway only `gateway/`; keep `ca.key` offline and never copy it to a node. Key files are written `0600`; in Linux Docker deployments running as UID `10001` (`hourwing`), give that user ownership. The Docker Compose quickstart creates a fresh CA per installation in a volume that all of its containers can read, which is suitable for local evaluation only.
- **What the peer identities guarantee**: A client verifies that it reached `node-<target>`; a server takes the caller's identity from its certificate, so a node cannot impersonate another node or the gateway, and gateways can call only client and status methods (never Raft or replication). Traffic is encrypted, and replayed or injected frames fail TLS record authentication.
- **If a node or gateway key leaks**: revoke its certificate with `hourwing cert --out DIR --revoke node-N` (or `gateway`) on the CA host and copy the new `crl.pem` into every identity directory in use. Each process applies it within about two seconds without a restart: it refuses the revoked certificate and closes its connections with it. Then issue and install the replacement identity ([procedure](docs/configuration.md#revoking-a-certificate)). If `ca.key` leaks, issue a new CA and new identities, then restart every process.
- **Network Isolation**: Hourwing still refuses non-private peer addresses. Keep peer ports on private/VPC networks, place HTTP client endpoints behind TLS termination (e.g., Nginx / Envoy / Ingress), and restrict `/metrics` and `/api/v1/status/cluster` to internal monitoring networks.
- **Tenant Isolation**: Use distinct `RouteKey` prefixes (`/r/<tenant>/api/v1/...`, `X-Hourwing-Route-Key`, or `X-Scope-OrgID`) enforced at your authenticating API gateway.
- **HTTP API Default**: The client HTTP listener defaults to loopback, and the default tenant policy is relaxed (anonymous writes and reads on the default scope). A process refuses to serve the relaxed policy on any other address and exits with `refusing anonymous HTTP access`. Enable the built-in tenant authorization below before listening beyond loopback. `--allow-anonymous` (`HOURWING_ALLOW_ANONYMOUS=true`) lifts the check; use it only when every client that can reach the listener is trusted, for example behind an authenticating proxy. The Docker Compose quickstart sets it, because its services talk over the Compose network and its published ports bind to the host's loopback.

### Dependency advisories

- `serde_json` is pinned at `1.0.157`, which fixes `RUSTSEC-2026-0649` and `RUSTSEC-2026-0650` (`RawValue` validation and depth-limit bypass). Hourwing does not deserialize untrusted `RawValue`s, but the lock file no longer contains an affected version.

### Built-in tenant authorization

Set `"require_route_key": true` and `"auth_tokens_file": "tenant-tokens.json"` in the tablet manifest on each storage node and gateway. Relative paths resolve from the manifest directory. Restrict the credentials file to the service account. Restart each process after updating it. The default policy is relaxed.

The credentials file is a JSON array. Replace the example credential before use.

```json
[{"bearer":"EXAMPLE_ONLY","principal":"billing-reader","grants":[{"route":"billing:*","access":"read"}]}]
```

Clients send an `Authorization: Bearer TOKEN` header and their route key. A grant accepts an exact key, a tenant namespace such as `billing:*`, or `*` for a platform administrator. Access can be `read`, `write`, or `read_write`. Scraping `/metrics` and accessing `/api/v1/status/cluster` in strict mode require a platform read grant. The status CLI accepts `hourwing status --bearer-token-file PATH`, where the file contains that one token. Use the CLI with a trusted local listener. Health and readiness probes remain public.
