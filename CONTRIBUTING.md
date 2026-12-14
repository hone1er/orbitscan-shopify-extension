# Contributing to OrbitScan Shopify Extension

Thanks for contributing!

## Development Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install "pytest>=8.3.0" "httpx>=0.27.0" "ruff==0.17.7"
ruff check .
pytest -v
```

## Guidelines

- Keep the extension 100% generic — never commit personal paths, private store names, Shopify tokens, or LAN IPs.
- Preserve `SPDX-License-Identifier: AGPL-3.0-or-later` headers on all Python source files.
- Ensure all new routes maintain path confinement (`security.ensure_within_dir`) and upload caps.
