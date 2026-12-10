# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in **Hourwing** (such as tenant isolation bypass across `RouteKey`, authentication/peer-RPC flaws, memory safety issues, or DoS vectors in Remote Write / PromQL parsing), please **do not** disclose it in a public GitHub issue.

Instead, report it privately via GitHub Security Advisories on the repository (or contact the maintainers directly) with:

- A clear description of the vulnerability and affected component/version.
- Minimal reproduction steps or proof-of-concept payload.
- Estimated impact (e.g., cross-tenant data leak, unauthorized RPC access, crash).

We aim to acknowledge reports within **72 hours** and coordinate a fix and disclosure timeline with you.

## Deployment Hardening Checklist

- **Peer RPC Secret (`--tablet-peer-key-file`)**: Always generate a unique 256-bit random hex key (`openssl rand -hex 32`, never all zeros) with `0600` permissions; never reuse the local development placeholder in `deploy/docker-compose/config/dev-peer-secret.hex`. In Linux Docker deployments running as UID `10001` (`hourwing`), set ownership to `10001:10001` before applying `0600`.
- **Network Isolation & Transport Boundary**: Current peer RPC authenticates frames with the static shared secret over private TCP without built-in TLS/mTLS encryption; always run peer RPC strictly on trusted private/VPC networks (Hourwing refuses non-private peer addresses by design) or wrap peer links in WireGuard/IPsec/mesh TLS. Place HTTP client endpoints behind TLS termination (e.g., Nginx / Envoy / Ingress) and restrict `/metrics` and `/api/v1/status/cluster` to internal monitoring networks.
- **Tenant Isolation**: Use distinct `RouteKey` prefixes (`/r/<tenant>/api/v1/...`, `X-Hourwing-Route-Key`, or `X-Scope-OrgID`) enforced at your authenticating API gateway.

### Built-in tenant authorization

Set `"require_route_key": true` and `"auth_tokens_file": "tenant-tokens.json"` in the tablet manifest on each storage node and gateway. Relative paths resolve from the manifest directory. Restrict the credentials file to the service account. Restart each process after updating it. The default policy is relaxed.

The credentials file is a JSON array. Replace the example credential before use.

```json
[{"bearer":"EXAMPLE_ONLY","principal":"billing-reader","grants":[{"route":"billing:*","access":"read"}]}]
```

Clients send an `Authorization: Bearer TOKEN` header and their route key. A grant accepts an exact key, a tenant namespace such as `billing:*`, or `*` for a platform administrator. Access can be `read`, `write`, or `read_write`. Scraping `/metrics` and accessing `/api/v1/status/cluster` in strict mode require a platform read grant. The status CLI accepts `hourwing status --bearer-token-file PATH`, where the file contains that one token. Use the CLI with a trusted local listener. Health and readiness probes remain public.
