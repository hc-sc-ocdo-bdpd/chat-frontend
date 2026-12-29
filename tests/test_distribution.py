"""Offline Docker release checks. No registry or live deployment is needed."""

import hashlib
import re
import ssl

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
