# Foundry Chat v2.2

A single-user chat app for OpenAI deployments on Microsoft Foundry. The browser talks only to a local Python service. The release includes the React and TypeScript source, the built UI and the Python packages for Docker. Fonts, Markdown, code highlighting and math are served locally.

## Updating from v2 or v2.1 (Windows / Docker Desktop)

1. Let replies and downloads finish. From your **old** folder run `docker compose down`. Back up the whole folder, especially the hidden `.env`, `data/` and any custom `certs/organization.pem`.
2. Extract `chat-frontend-v2.2.zip` into a **new location**. Copy your old `.env` and the **entire** `data/` next to the new `docker-compose.yml`. If used, copy the corporate PEM into the new `certs/` directory. Keep the new source and `vendor/` together. Don't copy an old Dockerfile or replace your `.env` with `.env.example`.
3. Open PowerShell in the new `chat-frontend` folder and run `docker compose up --build -d`. Open [localhost:3000](http://localhost:3000) at the same host and port as before for browser drafts/preferences. [Local health](http://localhost:3000/api/health) should report version `2.2.0`. Adjust the port for `APP_PORT`.

This release uses the same `data/chat-v2.sqlite3` and `files-v2/`. It adds a cache table automatically. No manual migration or reset is needed. To roll back, stop the app and use your pre-upgrade backup. See [what changed and how it was tested](RELEASE.md).

Docker uses Linux containers on x86-64 or ARM64. The only image it needs to pull is `python:3.12-slim` if missing. The package installation runs with networking disabled, verifies the included wheel checksums and uses no package registries. Keep TLS verification enabled. A certificate error **pulling the base image** requires configuring Docker's trust settings with your IT team.

## Upgrade from the original (pre-v2) repo

1. Let existing runs and file transfers finish. Stop the old app with `docker compose down`.
2. **Back up your entire old folder, especially the hidden `.env` and all of `data/`.** Keep the backup outside the repo. Extract the new `chat-frontend/` directory into a clean location. For an existing Git checkout, replace the tracked files with the contents of that directory, including dotfiles. Keep your `.git` directory.
3. Copy your original `.env` and the entire `data/` folder next to the new `docker-compose.yml` **before first launch**. The old endpoint, API key, numbered deployment and label variables still work. Remove obsolete token caps or tool restrictions you no longer want. No need to copy old source files or YAML.
4. Run `docker compose up --build -d`. Open [localhost:3000](http://localhost:3000).

The first launch reads `data/app.db` once and creates `data/chat-v2.sqlite3`. It imports projects, messages, and references to local files with matching sizes. Keep `data/uploads/` and `data/generated/` in place. Imported chat files start excluded from new requests, and active project files stay active. Open the paperclip in the chat header to include old files. Old running jobs, temporary sandboxes, remote-only files and unsaved drafts cannot be imported.

The new app leaves the old database and original binaries in place. To roll back, stop this app and use the backed-up folder. New chats stay in the v2 database. If you started with an empty data folder by accident, stop the app, save that folder separately and start with a fresh copy of the old data.

## Fresh install

Install current Docker Desktop with Linux containers or Docker Engine with BuildKit and the Compose plugin. Copy `.env.example` to `.env` and fill in three values.

```dotenv
AZURE_OPENAI_BASE_URL=https://YOUR-RESOURCE.openai.azure.com/openai/v1/
AZURE_OPENAI_API_KEY=YOUR_RESOURCE_KEY
AZURE_OPENAI_DEPLOYMENT_1=gpt-6.3-astra
```

Use the **deployment name** from Foundry. An HTTPS resource root or a `/openai/v1/` URL works, including `https://YOUR-RESOURCE.services.ai.azure.com/openai/v1/`. Use the OpenAI v1 endpoint for a resource that supports stored background Responses. Project URLs and versioned Chat Completions URLs use different APIs.

```sh
docker compose up --build -d
docker compose ps
```

Open [localhost:3000](http://localhost:3000). Later configuration changes take effect with `docker compose up -d` and a browser refresh. Use `docker compose logs -f app` for logs and `docker compose down` to stop. The optional `run-local.cmd` and `run-local.sh` launch the same Docker service.

If the app starts but reports a TLS certificate error when sending to Foundry, check the endpoint. On a network that inspects HTTPS, ask IT for its trusted CA bundle in PEM format, place it at [certs/organization.pem](certs/README.md) and run `docker compose restart app`. No certificate is required in that directory for installation.

### A quick check with your resource

- Send “Reply with just OK.” This verifies the deployment name, credentials and Responses API.
- Attach a small CSV. Ask for a filtered CSV as a downloadable file. Check the download and reopen the chat. A saved file should still download when the sandbox is gone.
- Start an ordinary reply and refresh the page or switch chats. The same run should appear when you return. Try Stop on a longer task.

These checks use your Azure quota. The Docker health check only tests the local server. No model requests run at installation.

## Models and options

Use the model menu at the upper left. For a custom deployment like `production-east`, select **Choose profile** once and match it to the underlying model in Foundry. This binding stays in SQLite for that resource and deployment. Until mapped, an unknown alias uses the basic profile and omits optional model settings. The server always sends the real deployment name.

You can also pin the mapping in `.env`. An explicit model takes precedence over the saved choice. Numbers set menu order. Add more deployments with distinct names, and optionally override the resource URL and API key per number.

```dotenv
AZURE_OPENAI_DEPLOYMENT_1=production-east
AZURE_OPENAI_MODEL_1=gpt-6.3-astra
AZURE_OPENAI_LABEL_1=Astra
AZURE_OPENAI_DEPLOYMENT_2=gpt-6.2-sol
```

| Profiles | Fixed reasoning efforts | Extra mode |
| --- | --- | --- |
| GPT-6.3 Astra | Low, medium, high, extra high, max | Persistent |
| GPT-6.2 Astra and Sol, GPT-6.1 Sol, GPT-6 Astra | Low through max | Pro |
| GPT-6.1 Terra, GPT-6 Sol and Luna, GPT-5.6 Sol, Terra and Luna | None, low through max | Pro with reasoning |
| GPT-5.5, GPT-5.4, 5.4 mini and nano | None through extra high | Standard |

**Default** omits the effort field. **None** explicitly turns reasoning off where supported. Response settings control verbosity, Code Interpreter, and an optional output budget shared by reasoning and answer tokens. Blank leaves the limit to the service. The initial effort is medium for known models. The UI remembers regular preferences per deployment and profile in the browser. Search and Pro are one-turn choices. Availability and cost depend on your resource. Use the numbered switches in `.env.example` to hide unavailable features.

The UI and request validator share [config/models.json](config/models.json). A future compatible model can reuse a profile with a single entry and a Docker rebuild. The app does not probe paid features or guess the underlying model of arbitrary aliases.

If a deployment is missing, check **Settings** for setup problems. Invalid entries are left out rather than preventing access to local history. Duplicate deployment names must be fixed before either entry can be used. Duplicate *labels* get a distinguishing suffix in the menus. Check the selected deployment when returning to a chat after changing `.env`.

## Persistent reasoning and ordinary long replies

For **GPT-6.3 Astra**, open the brain menu beside **+**, select **Persistent**, and send one message. A banner lets you switch it off before sending. This experimental mode can spend up to 24 hours on one task and may cost substantially more. It can finish earlier. The service can still apply quotas, output caps or other limits. The app sends the hosted clock tool and `reasoning.experimental.persistent.deadline="24h"`, omitting fixed effort. It shows the service's deadline when returned. Your next message goes back to regular reasoning.

All replies run independently of the browser. Normal turns request background streaming. Persistent turns start in background polling mode. The service records the response ID and progress in SQLite. A dropped provider stream or server restart switches to GET requests for that same response. Reopening the browser attaches to the existing job. Stop requests cancellation at Foundry once an ID is available. If the connection breaks before Foundry returns an ID, the app reports the ambiguity. An unconfirmed run can still incur charges.

After an ID has been saved, a stream with only heartbeats for 90 seconds switches to polling. Transient network or service failures back off to one check every two minutes, with automatic recovery extended through the first 25 hours of a job. This **does not** extend the model's deadline. Permanent errors, missing responses and unconfirmed stops can require your attention sooner. Keep Docker running so the service can collect results before remote files expire.

**Check response** retrieves an existing job. **Edit and retry** puts the message back in the composer for you to review. Only sending creates a new generation. There are no automatic paid continuations. If the browser loses the send acknowledgement, check **Recent chats** before starting another message. An explicit resend is a new request. If a provider cuts off a reply, the partial answer and reason are retained. If streaming is unreliable on your Azure deployment, set `AZURE_OPENAI_STREAM_1=false` for polling from the start.

## Files

### Add, find and include files

- Drop files in a chat, paste a screenshot or click **+**. Uploads are staged locally with progress and can be removed before sending. A predictable file/profile conflict is reported before accepting the draft or sending to Foundry. Fix **Response settings**, change deployment or remove the file. Check one-turn choices before sending, especially after switching models.
- A new file chat starts with the first filename in its title. **Ctrl + K** (⌘ K on Mac) also finds chats by upload, result, project name or shared project file, even after you rename the chat. **Files** in the sidebar searches saved files.
- **Chat files** in the header controls which originals and outputs go into future turns. Switching a file off does not remove quotes from the transcript. Active project files and instructions apply to the whole project. Changing models or moving a chat can send selected files and visible history to another configured resource.

### How files reach Foundry

- Images and documents can go directly into Responses; small text files can be included inline. With Code Interpreter **off**, a CSV or TSV up to 32 KiB can also go as text (UTF-8 or BOM-marked UTF-16; shared 384 KiB inline budget). This is for quick questions, not spreadsheet execution. Larger tables, workbooks and archives need Code Interpreter.
- Unsupported extensions and groups over 50 files are packed into ZIPs for Python. The server does not extract uploaded archives. The default local limit is 512 MiB per file, up to 300 newly attached files per message. Direct document/image input uses a combined budget under 50 MiB. Provider and proxy limits may be smaller. Split overly large requests into batches.
- Code Interpreter is offered by default on known profiles. Azure may charge for sessions. Disable it in **Response settings** for text and direct document work. Search is opt-in and can send queries to Bing. Follow your organization’s data-handling rules.
- Files API uploads use Azure's `assistants` purpose. The app reuses upstream IDs per resource, including for renamed files and unchanged batches, and rechecks older IDs. When files carry over, the request distinguishes new attachments, project files, earlier uploads and saved results.
- Each turn rebuilds visible history and the selected files. It doesn't require a live Python session. Variables, unlinked intermediate files and hidden reasoning do not carry over. Start a new chat or reduce included files if you reach the context limit.

### Results and follow-ups

- The app saves files from output citations and sandbox links locally in `data/files-v2/`. **Download all** creates a local ZIP. When two directories contain `report.csv`, the downloads can be called `before - report.csv` and `after - report.csv`. If the service cannot identify a unique file, the app won't guess.
- Wait for **Saving…** to finish before asking about results. When a result replaces an older result of the same name, the older download stays on disk but drops out of the next request even if the replacement fails. You can explicitly include it again in **Chat files**.
- The app checks scoped citations, container listings and delayed annotations. Keep Docker running while downloads are pending. **Retry download** never asks the model to regenerate a file. A missing or expired remote file cannot always be recovered.
- Local size and recorded SHA-256 are checked before serving, archiving or reusing files. Verification can be reused while the filesystem stamp is unchanged. Some older imports only have a size. If a copy is damaged, restore your backup with the app stopped or exclude the file and attach a fresh copy.

## Privacy and operations

Compose binds to **127.0.0.1**. There is no multiuser authentication. Keep this on a trusted computer, with one app process per data folder. Do not expose the port publicly. File and chat data is stored unencrypted on your disk. Drafts use browser storage. Staged, unattached files older than seven days are cleared on server startup.

The API key stays on the server. The interface uses local assets and does not auto-fetch remote Markdown images. Inference is hosted on Azure. Background requests require `store=true`. Microsoft documents 30-day default response retention. Files API uploads have independent retention. Deleting a local chat does not delete Azure copies or original legacy files. Protect both `.env` and `data/` and back up the complete data folder with the app stopped.

If Foundry returns 401 or 403, check your key, resource, firewall and permissions. For 404, check the deployment spelling and resource URL. For a rejected option, verify the underlying model, disable the unavailable tool or use provider defaults. A 429 generally means a rate or quota limit. No key is needed for the offline tests.

## Development

Use Python 3.12 and Node 24. In a virtual environment at the repo root, run the following commands.

```sh
python -m pip install -r requirements-dev.txt
python -m pytest -q
ruff check app tests
cd web
npm ci
npm run build
npx playwright install chromium
npm test
```

Set `CHROMIUM_PATH` to use an installed Chromium. Browser tests launch their own loopback fixture with temporary storage and a simulated Foundry transport. The tests do not use your Azure credentials. For local development run `python -m uvicorn app.main:app --port 8510` from the repo root and `npm run dev` in `web/`. Vite proxies the API to the Python service.

### Updating the bundled release

The Docker image consumes `vendor/` directly. Only developers refreshing dependencies or rebuilding the UI need package registry access.

- After a UI edit, run `npm run build` inside `web/` and commit the updated `vendor/ui/` with the source. Vite includes third-party notices.
- When changing runtime dependencies, pin all versions in `requirements.txt` and run `python tools/bundle_wheels.py` at the root. Check the changes to `vendor/wheels/` and its SHA-256 manifest. Each wheel retains its package metadata. Developer dependencies stay outside the image.
- Run `python -m pytest -q` and `docker compose build --no-cache` to validate the package inventory, static assets and Linux installation.

### API references

- [Microsoft Foundry reasoning models and persistent mode](https://learn.microsoft.com/en-us/azure/foundry/openai/how-to/reasoning#persistent-reasoning-experimental)
- [Azure OpenAI Responses API, files and background tasks](https://learn.microsoft.com/en-us/azure/foundry/openai/how-to/responses)
- [Foundry model capabilities](https://learn.microsoft.com/en-us/azure/foundry/foundry-models/concepts/models-sold-directly-by-azure)
- [OpenAI persistent reasoning](https://developers.openai.com/api/docs/guides/persistent-reasoning) and [GPT-6.3 migration notes](https://developers.openai.com/api/docs/guides/latest-model)

This independent client is distributed under the [MIT license](LICENSE).
