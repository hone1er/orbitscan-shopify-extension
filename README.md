# OrbitScan Shopify Print-to-Store Extension

Standalone **and** [OrbitScan Studio](https://github.com/hone1er/orbitscan-studio) plugin server that connects calibrated millimeter 3D scans to an automated CAD replication, 3MF slicing, QA review, and Shopify store staging pipeline.

## Quick Start (Standalone or Plugin)

```bash
git clone https://github.com/hone1er/orbitscan-shopify-extension.git
cd orbitscan-shopify-extension
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
python server.py
```

Open `http://127.0.0.1:8500` for the standalone web UI.

## Adding This Extension to OrbitScan Studio

1. Start `orbitscan-shopify-extension` on `http://127.0.0.1:8500` (see Quick Start above).
2. Point **OrbitScan Studio** at it by adding the URL to your OrbitScan Studio `.env` (or environment):
   ```bash
   ORBITSCAN_EXTENSION_URLS="http://127.0.0.1:8500"
   ```
   *(You can combine multiple extensions with commas, e.g. `ORBITSCAN_EXTENSION_URLS="http://127.0.0.1:8520,http://127.0.0.1:8500"` for Bambu Studio + Shopify!)*
3. Restart OrbitScan Studio and open the **3. Extensions** tab — OrbitScan automatically discovers `/manifest.json` and renders the **Shopify Print-to-Store Pipeline** card with live job tracking, interactive replies, and downloadable deliverables.

## Extension HTTP Contract

| Endpoint | Purpose |
| --- | --- |
| `GET /manifest.json` | Extension metadata & dynamic UI form fields |
| `POST /run` | Accepts calibrated STL (base64) + bounding box + reference photos + fields |
| `GET /jobs` | Lists staged & active pipeline jobs |
| `GET /jobs/{job_id}` | Detailed job view, open questions, and artifact links |
| `POST /jobs/{job_id}/reply` | Sends answers to a waiting workflow job |
| `GET /jobs/{job_id}/artifacts/{name}` | Serves preview images, `.3mf`, `.step`, and reports safely (`nosniff`, `sandbox`, `attachment`) |

## License

GNU Affero General Public License v3.0 (`AGPL-3.0-or-later`). See [LICENSE](LICENSE).
