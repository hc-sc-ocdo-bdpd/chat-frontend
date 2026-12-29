"""Parse secrets on the server. Only Model instances are sent to the browser."""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, SecretStr

ROOT = Path(__file__).resolve().parents[1]
CATALOG = json.loads((ROOT / "config/models.json").read_text())


class Options(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    effort: str = "auto"
    verbosity: str = "auto"
    persistent: bool = False
    pro: bool = False
    code: bool = False
    search: bool = False
    limit: int | None = Field(None, ge=16, le=128000)


class Model(BaseModel):
    id: str
    label: str
    family: str
    profiles: list[str] = []
    efforts: list[str]
    verbosity: list[str] = ["low", "medium", "high"]
    limit: int | None = 128000
    code: bool = True
    search: bool = True
    persistent: bool = False
    pro: bool = False
    defaults: Options = Options()

    def validate_options(self, o: Options):
        if o.persistent and (not self.persistent or o.pro or o.effort != "auto"):
            raise ValueError(
                "Persistent reasoning needs GPT-6.3 Astra without a fixed effort or Pro."
            )
        if o.pro and (not self.pro or o.effort == "none"):
            raise ValueError("This reasoning setting cannot use Pro.")
        if o.effort != "auto" and o.effort not in self.efforts:
            raise ValueError("Unsupported reasoning effort. Check the model settings.")
        if o.verbosity != "auto" and o.verbosity not in self.verbosity:
            raise ValueError("Unsupported verbosity. Check the model settings.")
        if (o.search and not self.search) or (o.code and not self.code):
            raise ValueError("A selected tool is unavailable for this deployment.")
        if o.limit is not None and o.limit > (self.limit or 0):
            raise ValueError("Output limit exceeds this model’s maximum.")


@dataclass(frozen=True)
class Deployment:
    model: Model
    url: str
    key: SecretStr = field(repr=False)
    stream: bool = True
    choices: dict[str, Model] = field(default_factory=dict, repr=False)

    @property
    def preference_key(self):
        return "profile:" + self.url + self.model.id


@dataclass
class Settings:
    data: Path
    deployments: dict[str, Deployment]
    max_upload: int
    issues: list[str]


def detect_family(name: str):
    name = re.sub(r"-20\d\d-\d\d-\d\d$", "", name.lower())
    if name == "gpt-5.6":
        return "gpt-5.6-sol"
    if name == "gpt-6.3":
        return "gpt-6.3-astra"
    return name if name in CATALOG["models"] else "basic"


def load(env=None):
    env = os.environ if env is None else env
    config = Settings(
        Path(env.get("APP_DATA_DIR", ROOT / "data")).resolve(),
        {},
        min(512, max(1, int(env.get("APP_MAX_UPLOAD_MB", "512")))) * 1024**2,
        [],
    )
    numbers = sorted(
        int(m[1])
        for k in env
        if (m := re.fullmatch(r"AZURE_OPENAI_DEPLOYMENT_(\d+)", k)) and env[k].strip()
    )
    if not numbers and env.get("AZURE_OPENAI_DEPLOYMENT"):
        numbers = [1]
    if not numbers:
        config.issues.append("Set AZURE_OPENAI_DEPLOYMENT_1 in .env.")
    for index in numbers:

        def get(k, default="", index=index):
            return env.get(f"AZURE_OPENAI_{k}_{index}", "").strip() or default

        def flag(k, default, index=index):
            v = get(k, str(default)).lower()
            if v not in {"on", "off", "true", "false", "yes", "no", "1", "0"}:
                raise ValueError(f"AZURE_OPENAI_{k}_{index} must be true or false.")
            return v in {"on", "true", "yes", "1"}

        name = get("DEPLOYMENT", env.get("AZURE_OPENAI_DEPLOYMENT", "")).strip()
        key = get("API_KEY", env.get("AZURE_OPENAI_API_KEY", "")).strip()
        url = get("BASE_URL", env.get("AZURE_OPENAI_BASE_URL", "")).strip().rstrip("/")
        u = urlsplit(url)
        if not key or not url or "YOUR-RESOURCE" in url:
            config.issues.append(
                f"Deployment {index} needs a resource URL and API key in .env."
            )
            continue
        if (
            u.scheme != "https"
            or not u.hostname
            or u.username
            or u.password
            or u.query
            or u.fragment
            or u.path not in ("", "/openai/v1")
        ):
            config.issues.append(
                f"Deployment {index} needs an HTTPS resource URL ending in /openai/v1/."
            )
            continue
        if not u.path:
            url += "/openai/v1"
        family = detect_family(get("MODEL", name))
        if get("MODEL") and family == "basic" and get("MODEL") != "basic":
            config.issues.append(
                f"Unknown model profile for deployment {index}. Check AZURE_OPENAI_MODEL_{index}."
            )
            continue
        if name in config.deployments:
            raise ValueError(
                "Duplicate deployment name. Use distinct names for each deployment."
            )
        # A custom alias can be mapped from the UI. An explicit environment
        # binding always wins and disables changes from the browser.
        profiles = (
            ["basic", *CATALOG["models"]]
            if family == "basic" and not get("MODEL")
            else []
        )

        def build(family, name=name, profiles=profiles, get=get, flag=flag):
            display = (
                family.replace("gpt-", "GPT-")
                .replace("-astra", " Astra")
                .replace("-sol", " Sol")
                .replace("-luna", " Luna")
                .replace("-terra", " Terra")
            )
            model = Model(
                id=name,
                label=get(
                    "LABEL",
                    display
                    if detect_family(name) == family and family != "basic"
                    else name,
                ),
                family=family,
                profiles=profiles,
                **CATALOG["profiles"][CATALOG["models"].get(family, "basic")],
            )
            for prop, k in (
                ("efforts", "REASONING_EFFORTS"),
                ("verbosity", "VERBOSITY_OPTIONS"),
            ):
                if get(k):
                    # Old .env files can list values a particular model cannot accept.
                    choices = [s.strip() for s in get(k).split(",")]
                    setattr(
                        model, prop, [v for v in getattr(model, prop) if v in choices]
                    )
            model.code = flag("CODE_INTERPRETER", model.code)
            model.search = flag("WEB_SEARCH", model.search)
            model.persistent = model.persistent and flag("PERSISTENT", True)
            model.pro = model.pro and flag("PRO", True)
            effort = get("DEFAULT_REASONING_EFFORT", "medium")
            detail = get("DEFAULT_VERBOSITY", "auto")
            model.defaults = Options(
                effort=effort if effort in model.efforts else "auto",
                verbosity=detail if detail in model.verbosity else "auto",
                limit=int(get("MAX_OUTPUT_TOKENS"))
                if get("MAX_OUTPUT_TOKENS") and model.limit
                else None,
                code=model.code,
            )
            model.validate_options(model.defaults)
            return model

        choices = {key: build(key) for key in profiles}
        model = choices.get(family) or build(family)
        config.deployments[name] = Deployment(
            model, url + "/", SecretStr(key), flag("STREAM", True), choices
        )
    return config
