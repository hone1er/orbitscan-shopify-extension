# Security Policy

## Reporting a Vulnerability

Please report security issues privately using GitHub's **Private Vulnerability Reporting** on `hone1er/orbitscan-shopify-extension`.

## Security Defaults

- **Loopback Binding:** Binds strictly to `127.0.0.1:8500` by default.
- **Upload Limits & Path Confinement:** All uploads and base64 STL payloads are size-capped (`PIPELINE_MAX_UPLOAD_MB`, default 120 MB) and strictly confined via `ensure_within_dir()`.
- **Safe Artifact Serving:** Artifact responses set `X-Content-Type-Options: nosniff`, `Content-Security-Policy: sandbox`, and `Content-Disposition: attachment`.
- **Zero Hardcoded Credentials:** All store/workspace paths and external tool settings are supplied strictly via local `.env` environment variables (never committed to git).
