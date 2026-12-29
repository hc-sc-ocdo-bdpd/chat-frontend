# Troubleshooting

## Local service

Run these commands from the directory containing `docker-compose.yml`:

```sh
docker compose ps
docker compose logs --tail=100 app
```

Check the [health endpoint](http://localhost:3000/api/health) on the configured port. `ok` checks the local service. `configured` indicates whether at least one deployment passed local validation. Neither check contacts Azure.

| Symptom | Check |
| --- | --- |
| Page unavailable | Start Docker with Linux containers. Check the port from `docker compose ps`. If port 3000 is in use, set `APP_PORT` in `.env` and run `docker compose up -d`. |
| Missing deployment | Open **Settings** for setup errors. Check `.env` for missing credentials, duplicate deployment names and invalid options. Run `docker compose up -d` and refresh the page. |
| Missing model controls | For a custom deployment, choose the underlying model in **Response settings**. An explicit `AZURE_OPENAI_MODEL_1` overrides the saved profile for deployment 1. |
| Certificate error during image pull | Configure trust for Docker on the host. The app certificate directory does not affect image pulls. |
| Certificate error when sending | Verify the resource URL. For HTTPS inspection, configure the [organization CA bundle](../certs/README.md). |

## Foundry requests

| Response | Action |
| --- | --- |
| 400 or rejected option | Check the model profile and support for stored background responses. Restore defaults or disable unsupported tools. |
| 401 or 403 | Check that the API key belongs to the resource. Review access permissions and network rules. |
| 404 on submission | Check the [resource endpoint](configuration.md#resource-and-deployment-names) and exact deployment name. |
| 429 | Check the resource quota and rate limits before sending again. |
| Repeated stream interruptions | Set `AZURE_OPENAI_STREAM_1=false` for deployment 1 to use polling. Apply the change with `docker compose up -d`. |

## Recovery

Check **Recent chats** before resending. If the connection failed before the service received a response ID, Foundry may still be processing the request. Sending another message can incur a second charge.

| Action | Result |
| --- | --- |
| **Check response** | Retrieves the existing job using its saved ID. Keep the original deployment and resource configured. |
| **Stop** | Requests cancellation. Closing the tab does not cancel a job. |
| **Edit and retry** | Restores the draft for review. Sending it creates a new request. |
| **Retry download** | Retries the file transfer without generating another response. |

If a remote file has expired, only a saved copy or backup can restore it. The app rejects ambiguous download links rather than substituting another file with the same name. For a missing or damaged local file, restore a backup with the service stopped or exclude the file and attach a fresh copy.

[Foundry Chat](../README.md) · [Configuration](configuration.md) · [Projects and files](usage.md)
