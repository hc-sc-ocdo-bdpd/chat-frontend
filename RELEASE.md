# Release checks

## Source and packages

- [ ] Match the version in `app/__init__.py`, `web/package.json` and both root entries in `web/package-lock.json`.
- [ ] Run the [Python and browser checks](docs/development.md#tests) against a fresh UI build. Verify that `vendor/ui/` includes the third-party notices.
- [ ] Check both Linux wheel inventories and `SHA256SUMS` with [the distribution tests](tests/test_distribution.py).
- [ ] Confirm that the release excludes `.env`, local data, private certificates and test output.

## Docker smoke test

Use a clean checkout, an isolated data directory and a copy of `.env.example` named `.env`. Leave the API key blank for this check.

```sh
docker compose build --no-cache
docker compose up -d --wait
docker compose ps
```

- [ ] The service listens only on the configured loopback port.
- [ ] [Local health](http://localhost:3000/api/health) returns the release version, `ok: true` and `configured: false`.
- [ ] [The UI](http://localhost:3000) renders the setup screen without a model request.

Run `docker compose down` after the check.
