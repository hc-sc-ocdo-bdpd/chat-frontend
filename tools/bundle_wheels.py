"""Refresh the Docker install files after updating requirements.txt."""

import hashlib
import shutil
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
WHEELS = ROOT / "vendor" / "wheels"


def refresh():
    with TemporaryDirectory() as folder:
        for arch in ("x86_64", "aarch64"):
            subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "pip",
                    "download",
                    "--only-binary=:all:",
                    "--no-deps",
                    "--implementation=cp",
                    "--python-version=3.12",
                    "--abi=cp312",
                    f"--platform=manylinux_2_28_{arch}",
                    f"--platform=manylinux_2_17_{arch}",
                    f"--platform=manylinux2014_{arch}",
                    "-d",
                    folder,
                    "-r",
                    str(ROOT / "requirements.txt"),
                ],
                check=True,
            )
        WHEELS.mkdir(parents=True, exist_ok=True)
        sums = []
        for wheel in sorted(Path(folder).glob("*.whl")):
            digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
            sums.append(f"{digest}  {wheel.name}\n")
            shutil.copyfile(wheel, WHEELS / wheel.name)
        for old in WHEELS.glob("*.whl"):
            if not (Path(folder) / old.name).exists():
                old.unlink()
        (WHEELS / "SHA256SUMS").write_text(
            "".join(sums), encoding="ascii", newline="\n"
        )


if __name__ == "__main__":
    refresh()
