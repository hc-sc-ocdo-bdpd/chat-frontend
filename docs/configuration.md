# Configuration

Edit `.env` beside `docker-compose.yml`. After changing it, run `docker compose up -d` from the repository root and refresh the browser. A restart alone does not reload `.env`.

## Resource and deployment names

Use the HTTPS **resource endpoint** for the [OpenAI v1 Responses API](https://learn.microsoft.com/en-us/azure/foundry/openai/how-to/responses). The app accepts the resource root or a URL ending in `/openai/v1/`. Both `openai.azure.com` and `services.ai.azure.com` resource hosts work. Project URLs, Chat Completions paths and `api-version` query strings are not valid here.

The app uses the model profile to decide which controls to show. If it cannot infer the profile from the deployment name, it starts with basic controls. Select **Choose profile**, match **Underlying model** to the model in Foundry and select **Save profile**. The choice is saved for that resource and deployment.

## Multiple deployments

The numeric suffix sets the order in the model menu. Deployment names must be unique across all resources. In this example, the first deployment uses the shared URL and key. The second uses a separate resource:

```dotenv
AZURE_OPENAI_DEPLOYMENT_1=research
AZURE_OPENAI_MODEL_1=gpt-6.3-astra
AZURE_OPENAI_LABEL_1=Research

AZURE_OPENAI_DEPLOYMENT_2=reports
AZURE_OPENAI_MODEL_2=gpt-6.2-sol
AZURE_OPENAI_LABEL_2=Reports
AZURE_OPENAI_BASE_URL_2=https://SECOND-RESOURCE.services.ai.azure.com/openai/v1/
AZURE_OPENAI_API_KEY_2=SECOND_RESOURCE_KEY
```

- `DEPLOYMENT` is the name sent to Azure. `LABEL` changes only the display name.
- `MODEL` pins a [model profile](../config/models.json) and takes precedence over a saved selection. Omit it to allow profile selection for an unknown deployment name.
- Omit the numbered URL and key to use the shared credentials. Keep `.env` out of source control.

## Response settings

Select a deployment in the upper left. The browser saves preferences per deployment and profile. To apply new `.env` defaults to an existing profile, open **Response settings → Restore defaults** and select **Done**. Available tools and charges depend on the deployment.

| Setting for deployment 1 | Effect |
| --- | --- |
| `AZURE_OPENAI_CODE_INTERPRETER_1=false` | Disable Python sessions for analysis and file creation. |
| `AZURE_OPENAI_WEB_SEARCH_1=false` | Hide web search. When available, search is opt-in per message and may send queries to Bing. |
| `AZURE_OPENAI_DEFAULT_REASONING_EFFORT_1=medium` | Set the initial effort. `auto` uses the provider default; `none` turns reasoning off on supported models. |
| `AZURE_OPENAI_DEFAULT_VERBOSITY_1=auto` | Use the provider default, or set `low`, `medium` or `high`. |
| `AZURE_OPENAI_MAX_OUTPUT_TOKENS_1=64000` | Set the initial budget for reasoning and answer tokens combined. Valid range: 16–128,000 on supported profiles. Leave blank for the service default. |
| `AZURE_OPENAI_STREAM_1=false` | Poll for the stored response instead of streaming. |
| `AZURE_OPENAI_PRO_1=false` | Hide Pro mode on supported profiles. |
| `AZURE_OPENAI_PERSISTENT_1=false` | Hide Persistent reasoning on supported profiles. |

**Pro** and **Persistent** apply to one message and can significantly increase cost. Pro requires reasoning. On the GPT-6.3 Astra profile, **Reasoning effort → Persistent** requests an experimental 24-hour deadline instead of a fixed effort. Persistent jobs use polling and can finish earlier. Keep Docker running to collect results.

## Local settings

| Variable | Default | Purpose |
| --- | --- | --- |
| `APP_PORT` | `3000` | Host port on `127.0.0.1`. A different port uses separate browser storage for drafts and preferences. |
| `APP_MAX_UPLOAD_MB` | `512` | Local limit per upload, in MiB (1–512). Azure and network limits may be lower. |

[Quick start](../README.md#quick-start) · [Projects and files](usage.md) · [Troubleshooting](troubleshooting.md)
