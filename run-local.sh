#!/bin/sh
set -eu
cd "$(dirname "$0")"
if [ ! -f .env ]; then
    cp .env.example .env
    echo 'Fill in the Azure URL, API key and deployment name in .env. Then run this script again.'
    exit 1
fi
docker compose up -d --build --wait
docker compose port app 8000
