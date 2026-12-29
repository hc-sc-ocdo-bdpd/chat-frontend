# Foundry Chat 2.2.0 — release checks

For Windows upgrade instructions and rollback see [README](README.md#updating-from-v2-or-v21-windows--docker-desktop). Keep the existing `.env`, the whole `data/` directory and your own CA bundle if used. `/api/health` reports the running version.

## What changed, and why

These are before/after observations with temporary storage and simulated Foundry responses. No live model was used.

| Workflow | v2.1 reproduction | v2.2 result |
| --- | --- | --- |
| Send a PDF + workbook with Code Interpreter off | Accepted the draft, uploaded the PDF, then made a failed chat for the workbook. | The local API names the problem before acceptance. No upstream uploads or chat; the same staged files can be sent after correcting the setting. Small text CSV/TSV also works directly without tools. |
| Ask a follow-up about an attachment | A file-only question disappeared from replay, leaving an assistant answer first. Repeated YAML analysis uploaded the same ZIP twice. Two copies of `März.csv` were listed without identifying the project vs. the new file. | The file-review request is preserved. Same ZIP uploaded once. Current names are identified by origin. Cache keys distinguish the resource, filename and exact batch; changed selections cannot reuse the old archive. |
| Come back later | Chat search missed filenames and project names. `MÄRZ` missed `März.csv` even in Files. Two deployments could show the same current label. | New file chats lead with the filename. Search includes linked files and projects with Unicode case folding. Colliding labels get distinguishing suffixes without changing deployment IDs. |
| Connection fails mid-reply | A burst ending with a status-only completion showed **Total: 1** as complete instead of **Total: 100 USD.** A run abandoned polling after 16 consecutive 503s. | Final part records correct the text. Unconfirmed prefixes are checked using the saved ID; if still unverified they are flagged, with **Check response** where possible. Ordinary and Persistent jobs both recovered through 18 simulated 503s, with **one** generation each. |
| Retrieve or reuse a result | Same-length changes on disk went unnoticed on download, ZIP and reuse. A failed replacement silently sent the older `report.csv` on a follow-up. | Recorded hashes are checked. Damaged copies were refused, and superseded copies remain downloadable but are not silently included. Simulated exits on either side of the final rename recovered verified bytes without contacting the provider. |
| Recover from a setup typo | An invalid output limit or flag in one profile raised during startup. | Invalid deployments are skipped with local setup issues. Other deployments and history stay accessible. Check Settings and verify the chosen model after changing configuration. |

### Separate same-name download check

One reply linked `sandbox:/mnt/data/before/report.csv` and `sandbox:/mnt/data/after/report.csv`, without file annotations. v2.1 saved only one row and **both** inline links resolved to the first file. v2.2 keeps the scoped source paths separate. File cards, inline destinations and ZIP names agree. Both byte sequences were checked after expiry, including after reopening the database. Conflicting matches fail rather than picking the first ready file. Old ambiguous transcripts do not recreate missing bytes.

**Source review:** the shipped Markdown renderer looks up a ready file by decoded basename within a turn. The service now assigns distinct download names and projects the matching destinations for that existing client, including SSE snapshots. Copied/exported Markdown can thus use disambiguated names. The original provider answer stays in SQLite and in model history. No client-side mapping to remote IDs or local disk paths is needed.

## Verification and limits

- Baseline: 34 Python tests. Release: 93 Python tests, including interruption, cancellation, stale selections, concurrent send receipts, resource changes, profiles, CA verification and file recovery. Retry times were accelerated; no 24-hour wall-clock run. A restart before receiving an ID still cannot determine whether Foundry accepted the request. It never automatically submits that generation again.
- Exercised the actual loopback server, static assets, API, event stream and local downloads against `tests/fixture.py`. Also opened a v2.1-created data folder with files, a pinned project chat, a saved alias and a running Persistent turn; recovery used one status GET and no new generation.
- Python 3.11 was available. Repeated the suite with 16 bundled pure-Python runtime packages and the installed Pydantic/core pair. Verified wheel hashes and offline pip resolution for both CPython 3.12 Linux targets. Docker, Windows and the exact 3.12 image were not run.
- Node/npm, a browser, Playwright and Ruff were unavailable. No React runtime source or shipped UI assets changed. The new Playwright cases are provided but were not run. Isolated JS checks exercised the source and shipped link lookup and the composer's rejection/reset and model preference logic using a local JS engine and TypeScript transpilation, not a DOM or a full Vite build. Black, isort and selected Flake8 checks were used for Python.
- This verifies local behavior, not Azure feature availability, pricing, retention or the accuracy of model answers. Keep the server running until downloads finish. A brand-new manual send can incur a new charge.
