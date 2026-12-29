# Optional certificate for Foundry

Leave this directory as it is unless your network uses an internal certificate authority for HTTPS and the app fails to verify Foundry.

1. Obtain the trusted root or CA bundle in PEM format from your IT team. Never put a private key here.
2. Save it as `organization.pem` in this directory. On Windows check that the filename does not end in `.txt`.
3. Run `docker compose restart app` from the repository root.

The app loads this file alongside its usual public authorities and verifies hostnames. The file is mounted read-only at runtime and excluded from Git and Docker builds. Remove it and restart to restore the default trust settings. This folder does not affect Docker image pulls.
