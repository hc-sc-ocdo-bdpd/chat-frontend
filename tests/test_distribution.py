"""Offline Docker release checks. No registry or live deployment is needed."""

import hashlib
import json
import re
import ssl

from app import __version__
from app.azure import foundry_tls
from app.config import ROOT


def test_wheel_inventory():
    folder = ROOT / "vendor/wheels"
    sums = (folder / "SHA256SUMS").read_text().splitlines()
    hashes = {name: digest for digest, name in (row.split() for row in sums)}
    wheels = sorted(folder.glob("*.whl"))
    assert hashes == {
        w.name: hashlib.sha256(w.read_bytes()).hexdigest() for w in wheels
    }
    pins = {
        tuple(line.replace("-", "_").split("=="))
        for line in (ROOT / "requirements.txt").read_text().splitlines()
        if line.strip() and not line.startswith("#")
    }
    for arch in ("x86_64", "aarch64"):
        supported = [w for w in wheels if w.name.endswith(("any.whl", f"{arch}.whl"))]
        assert {tuple(w.name.split("-")[:2]) for w in supported} == pins


def test_bundled_ui():
    folder = ROOT / "vendor/ui"
    html = (folder / "index.html").read_text()
    assets = re.findall(r'(?:href|src)="([^"]+)"', html)
    assert any(a.endswith(".js") for a in assets)
    assert any(a.endswith(".css") for a in assets)
    for asset in assets:
        assert asset.startswith("/") and (folder / asset[1:]).is_file()


def test_invalid_or_missing_ca_preserves_verification(tmp_path):
    issues = []
    ca = tmp_path / "organization.pem"
    default = foundry_tls(ca, issues)
    assert default.verify_mode == ssl.CERT_REQUIRED and default.check_hostname
    assert not issues
    ca.write_text("not a certificate")
    context = foundry_tls(ca, issues)
    assert "organization.pem" in issues[0]
    assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname
    assert context.get_ca_certs() == default.get_ca_certs()


def test_optional_ca_adds_trust_without_replacing_the_defaults(tmp_path, monkeypatch):
    # Stand in for a company CA with a second public certificate, no keys.
    ca = tmp_path / "organization.pem"
    issues = []
    certs = foundry_tls(ca, issues).get_ca_certs(binary_form=True)
    first, extra = certs[:2]

    def one_root():
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.load_verify_locations(cadata=first)
        return context

    monkeypatch.setattr("app.azure.httpx.create_ssl_context", one_root)
    ca.write_text(ssl.DER_cert_to_PEM_cert(extra), encoding="ascii")
    result = foundry_tls(ca, issues)
    assert not issues
    assert result.check_hostname and result.verify_mode == ssl.CERT_REQUIRED
    assert set(result.get_ca_certs(binary_form=True)) == {first, extra}


def test_release_metadata_agrees():
    package = json.loads((ROOT / "web/package.json").read_text())
    lock = json.loads((ROOT / "web/package-lock.json").read_text())
    assert (
        package["version"]
        == lock["version"]
        == lock["packages"][""]["version"]
        == __version__
    )
