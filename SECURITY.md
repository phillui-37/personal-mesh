# Security Policy

## Supported Versions

Security fixes are applied to the `main` branch and included in the latest tagged release.

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for suspected security vulnerabilities.

Instead, report vulnerabilities privately through GitHub's **Security Advisories** ("Report a vulnerability" in the repository Security tab). Include:
- Affected component and version/commit
- Steps to reproduce or proof of concept
- Impact assessment and any suggested mitigation

## Security Architecture & Trust Boundaries

1. **Loopback-Only Companion Daemon (`companiond`)**:
   - `companiond` unconditionally binds to loopback (`127.0.0.1`/`::1`/`localhost`) and enforces HTTPS for non-loopback `server_url` endpoints (plaintext HTTP is allowed only for loopback SSH/VPN tunnels).
2. **Hub Relay Registration Trust Boundary (`model-hub` / `model-edge`)**:
   - Cluster registration credentials (`cluster_token_env`) are **privileged network-routing credentials**: a registered node advertises `lan_endpoint` and `relay_endpoint` URLs used by `model-hub` for fallback relay forwarding.
   - Only issue cluster registration credentials to trusted, owner-administered nodes. Where nodes are independently administered, pin per-node relay destinations via reverse tunnels (`127.0.0.1:<port>`) or dedicated mTLS client certificates (`require_client_cert: true`) rather than sharing a single flat cluster token across untrusted hosts.
3. **GitHub Webhook vs Generic Webhook Authentication**:
   - `adapters/emitters/github` **fails closed**: startup requires both a non-empty HMAC-SHA256 webhook secret (`secret_env`) and a non-empty `allowed_repos` list.
   - `adapters/emitters/webhook` is a generic internal adapter where an HMAC secret is optional unless explicitly configured; always configure a secret and keep it behind an authenticated reverse proxy when exposed outside loopback.
4. **Autonomous Issue Screening & Approval Binding**:
   - Incoming GitHub issues pass deterministic screening and optional random-2 cross-family multi-model guard checks before waking coding workers. High-risk, external-author, or disputed issues are held in `waiting_approval` with a SHA-256 cryptographic `ApprovalBinding` requiring explicit owner `/approve`.
