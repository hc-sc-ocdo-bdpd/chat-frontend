# Foundry CA bundle

The app uses the default public trust store. A network that inspects HTTPS may require an additional certificate authority for requests to Foundry.

1. Obtain the approved CA certificate or bundle in PEM format from the network administrator. Do not include a private key.
2. Save it as `certs/organization.pem`. Check the file extension on Windows.
3. From the repository root, run `docker compose restart app`.

The service loads the bundle alongside its default certificates and verifies hostnames. Compose mounts `certs/` read-only. Git and Docker builds exclude the bundle. Remove it and restart the service to restore the defaults.

For certificate errors while pulling an image, configure trust in Docker instead.

[Troubleshooting](../docs/troubleshooting.md)
