# OrbitScan Shopify Storefront Publisher Extension

Standalone **and** [OrbitScan Studio](https://github.com/hone1er/orbitscan-studio) plugin server (AGPL-3.0-or-later) that intakes calibrated millimeter 3D scans, CAD parts, studio renders, and upstream Cost/DFM/Batch pipeline outputs — and publishes or updates products & inventory directly in your **Shopify store** via the Shopify Admin API.

## Quick Start (Standalone or OrbitScan Studio Plugin)

```bash
git clone https://github.com/hone1er/orbitscan-shopify-extension.git
cd orbitscan-shopify-extension
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
python server.py
```

Open **`http://127.0.0.1:8560`** to:
1. Connect your Shopify store (`your-store.myshopify.com` + Admin API token `shpat_...` with `write_products`, `write_inventory`, and `read_locations` scopes) and click **Test Connection**.
2. Upload any part + product photos directly, OR send parts straight from **OrbitScan Studio → 3. Extensions** (including multi-step pipelines like `DFM Inspector → Cost Estimator → Bambu Slicer → Shopify`).
3. Create Draft or Active Shopify products with auto-generated SKUs, pricing (manual or pulled automatically from OrbitScan's Cost Estimator), uploaded product photos, and live inventory sync (`set` exact stock or `adjust` `+X` after a print completes).

## Adding to OrbitScan Studio (1 Click via Extension Store)

1. Start this server on `http://127.0.0.1:8560` (`python server.py`).
2. In **OrbitScan Studio**, open **3. Extensions → 🛒 Extension Store**, locate **Shopify Storefront Publisher**, and click **`+ Add Extension`** (default URL `http://127.0.0.1:8560`).
3. It immediately connects live and becomes available both standalone in Tab 3 and as a chainable step inside **Multi-Step Workflow Pipelines**.

## Extension & Shopify API Endpoints

| Endpoint | Purpose |
| --- | --- |
| `GET /manifest.json` | OrbitScan Studio extension metadata, pipeline `inputs`/`outputs`/`events`, and dynamic form fields |
| `POST /run` | Accepts OrbitScan Studio sessions (`stl_base64`, `reference_photos`, `dimensions_mm`) and upstream pipeline outputs/artifacts, stages listing, and publishes directly to Shopify |
| `GET /jobs`, `GET /jobs/{job_id}` | Lists staged & published listings with Shopify Admin & Storefront links |
| `POST /jobs/{job_id}/reply` | Interactive approval (`approve` / `publish`) to push a staged part to Shopify |
| `GET /jobs/{job_id}/artifacts/{name}` | Downloads `SHOPIFY_RECEIPT.txt`, `shopify_listing.json`, renders, and `.3mf`/`.stl` files safely |
| `GET / POST /api/shopify/config` | Read masked config or save `*.myshopify.com` + Admin token (`0600`, loopback-only) |
| `POST /api/shopify/test` | Verify Shopify Admin API credentials and discover store inventory locations |
| `POST /api/shopify/intake` | Standalone multipart intake (mesh + product photos + pricing/inventory) |
| `POST /api/shopify/publish/{job_id}` | Publish or update any staged job directly in Shopify |

## Security

- Strict `*.myshopify.com` domain validation blocks SSRF to arbitrary hosts or IP literals.
- Admin tokens are stored locally in `.shopify_config.json` with `0600` permissions, masked in all API responses, and `/api/shopify/config` + `/api/shopify/test` are restricted to loopback (`127.0.0.1` / `localhost`).
- HTML product descriptions are strictly escaped via `html.escape`.

## License

GNU Affero General Public License v3.0 (`AGPL-3.0-or-later`). See [LICENSE](LICENSE).
