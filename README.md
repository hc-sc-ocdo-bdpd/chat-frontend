<h1 align="center">
  <img src="web/public/mark.svg" alt="" width="38" align="middle">
  Foundry Chat
</h1>

<p align="center">
  A local chat client for OpenAI deployments on Microsoft Foundry.<br>
  Keep files organized by project and let long replies finish in the background.
</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/composer-dark.png">
    <img src="docs/assets/composer-light.png" width="100%" alt="Trails.csv and Park guide.pdf attached to the question: Which trails under 8 km have lake views?">
  </picture>
</p>

<p align="center">
  <a href="docs/configuration.md">Configuration</a> &nbsp;·&nbsp;
  <a href="docs/usage.md">Projects &amp; files</a> &nbsp;·&nbsp;
  <a href="docs/troubleshooting.md">Troubleshooting</a> &nbsp;·&nbsp;
  <a href="docs/development.md">Development</a> &nbsp;·&nbsp;
  <a href="LICENSE">MIT license</a>
</p>

## Quick start

Use Docker Compose (Linux containers) and a deployment that supports [stored background responses](https://learn.microsoft.com/en-us/azure/foundry/openai/how-to/responses).

1. Copy [`.env.example`](.env.example) to `.env` beside `docker-compose.yml`.

2. Enter the resource URL, API key and **deployment name** from Foundry.

   ```dotenv
   AZURE_OPENAI_BASE_URL=https://YOUR-RESOURCE.openai.azure.com/openai/v1/
   AZURE_OPENAI_API_KEY=YOUR_RESOURCE_KEY
   AZURE_OPENAI_DEPLOYMENT_1=YOUR_DEPLOYMENT_NAME
   ```

3. Start the app from the repository root:

   ```sh
   docker compose up --build -d
   ```

   Open **[localhost:3000](http://localhost:3000)**. If **Choose profile** appears, select the model listed for that deployment.

> **Local** · Chats and files are saved in `data/`. Keep the app on localhost; it has no sign-in.<br>
> **Azure** · Foundry processes messages and selected files, then stores the response. Usage charges apply.
