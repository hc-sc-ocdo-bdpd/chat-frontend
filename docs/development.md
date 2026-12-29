# Development

The FastAPI service in [`app/`](../app/) manages the job queue, SQLite database and Foundry connection. The React client in [`web/`](../web/) uses the local `/api` routes. Docker serves the built client from [`vendor/ui/`](../vendor/ui/).

## Environment

Use Python 3.12 and Node.js 24. From the repository root, create a virtual environment with `python -m venv .venv`. Activate it with `.\.venv\Scripts\Activate.ps1` in PowerShell or `source .venv/bin/activate` in Bash.

```sh
python -m pip install -r requirements-dev.txt
cd web
npm ci
```

## Local servers

Use two terminals. Stop any Docker instance using the same `data/` directory first. The development server uses the [deployments in `.env`](configuration.md) and can incur Azure charges.

From the repository root, with the virtual environment active:

```sh
python -m uvicorn app.main:app --host 127.0.0.1 --port 8510
```

From `web/`:

```sh
npm run dev
```

Open the address printed by Vite. The [development proxy](../web/vite.config.ts) forwards `/api` to port 8510.

## Tests

Run the Python suite and lint checks at the repository root:

```sh
python -m pytest -q
ruff check app tests tools
```

Run the browser tests from `web/` with the Python environment still active:

```sh
npm run build
npx playwright install chromium
npm test
```

Set `CHROMIUM_PATH` to use an installed browser instead of downloading Chromium. Playwright serves the built UI on `127.0.0.1:8511` with [temporary storage and a simulated Foundry transport](../tests/fixture.py). Neither suite requires Azure credentials.

## Bundled dependencies

- **Web client:** `npm run build` runs the TypeScript check and writes static assets and third-party notices to `vendor/ui/`. Commit the build alongside changes to `web/`.
- **Python runtime:** Pin all runtime packages in [`requirements.txt`](../requirements.txt). Run `python tools/bundle_wheels.py` at the root to refresh the CPython 3.12 Linux wheels for x86-64 and ARM64 and their SHA-256 manifest. Keep development tools in `requirements-dev.txt`.
- **Image:** The build requires BuildKit and may pull `python:3.12-slim`. The package installation step uses only verified wheels from `vendor/wheels/` with networking disabled.

[Foundry Chat](../README.md) · [Release checks](../RELEASE.md)
