"""Loopback-only Playwright fixture. No external requests or Azure account needed."""

import asyncio
import json
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx
import uvicorn

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.config import load
from app.main import create_app

requests = {}
reports = {}
answer = """I checked the worksheet and grouped the totals by month. **March had the highest volume**, up 18% from February.

| Month | Requests | Change |
| --- | ---: | ---: |
| January | 8,250 | — |
| February | 9,000 | +9.1% |
| March | 10,620 | +18.0% |

[Download the summary](sandbox:/mnt/data/summary.csv)"""


class Tokens(httpx.AsyncByteStream):
    def __init__(self, rid):
        self.rid = rid

    async def __aiter__(self):
        def event(data):
            return ("data: " + json.dumps(data) + "\n\n").encode()

        yield event(
            {
                "type": "response.created",
                "response": {"id": self.rid, "status": "in_progress"},
            }
        )
        text = ""
        for part in [
            "First",
            " and second",
            "\n\nUse \\(x^2\\).\n\n```python\nprint(42)\n```\n\n![remote](https://example.org/pixel.png)",
        ]:
            text += part
            yield event({"type": "response.output_text.delta", "delta": part})
            await asyncio.sleep(0.8)
        yield event(
            {
                "type": "response.completed",
                "response": {
                    "id": self.rid,
                    "status": "completed",
                    "output": [
                        {
                            "type": "message",
                            "content": [{"type": "output_text", "text": text}],
                        }
                    ],
                },
            }
        )


def fake(req):
    path = req.url.path.split("/v1/")[1]
    if path == "files":
        return httpx.Response(200, json={"id": "file-test"})
    if path.startswith("containers/reports-"):
        container = reports[path.split("/")[1]]
        if path.endswith("/content"):
            # Each remote file expires after its first successful read.
            data = container.pop(path.split("/")[-2], None)
            return httpx.Response(200, content=data) if data else httpx.Response(410)
        listing = [
            {"id": folder, "path": f"/mnt/data/{folder}/report.csv", "bytes": len(data)}
            for folder, data in container.items()
        ]
        return httpx.Response(200, json={"data": listing})
    if path == "containers/box/files/file-out/content":
        return httpx.Response(200, content=b"month,requests\nMarch,10620\n")
    if path == "responses":
        data = json.loads(req.content)
        prompt = data["input"][-1]["content"][-1]["text"]
        rid = f"resp_{len(requests)}"
        requests[rid] = (prompt, time.time())
        if prompt == "Compare the two reports":
            cid = "reports-" + rid
            reports[cid] = {"before": b"value\n12\n", "after": b"value\n375\n"}
            return httpx.Response(
                200,
                json={
                    "id": rid,
                    "status": "completed",
                    "output": [
                        {"type": "code_interpreter_call", "container_id": cid},
                        {
                            "type": "message",
                            "content": [
                                {
                                    "type": "output_text",
                                    "text": "[Before](sandbox:/mnt/data/before/report.csv) "
                                    "[After](sandbox:/mnt/data/after/report.csv)",
                                }
                            ],
                        },
                    ],
                },
            )
        if prompt == "Show math and code":
            return httpx.Response(
                200, stream=Tokens(rid), headers={"content-type": "text/event-stream"}
            )
        if data["stream"]:
            events = [
                {
                    "type": "response.created",
                    "response": {"id": rid, "status": "in_progress"},
                },
                {"type": "response.output_text.delta", "delta": "Reviewing the data…"},
            ]
            return httpx.Response(
                200,
                content="".join("data: " + json.dumps(e) + "\n\n" for e in events),
                headers={"content-type": "text/event-stream"},
            )
        return httpx.Response(200, json={"id": rid, "status": "queued"})
    if path.startswith("responses/"):
        rid = path.split("/")[1]
        prompt, started = requests[rid]
        if path.endswith("/cancel"):
            return httpx.Response(200, json={"id": rid, "status": "cancelled"})
        if prompt.startswith("wait") or time.time() - started < 1.2:
            return httpx.Response(200, json={"id": rid, "status": "in_progress"})
        return httpx.Response(
            200,
            json={
                "id": rid,
                "status": "completed",
                "usage": {"input_tokens": 134, "output_tokens": 120},
                "output": [
                    {
                        "type": "message",
                        "content": [
                            {
                                "type": "output_text",
                                "text": answer,
                                "annotations": [
                                    {
                                        "type": "container_file_citation",
                                        "container_id": "box",
                                        "file_id": "file-out",
                                        "filename": "summary.csv",
                                    }
                                ],
                            }
                        ],
                    }
                ],
            },
        )
    return httpx.Response(404)


if __name__ == "__main__":
    with TemporaryDirectory() as folder:
        config = load(
            {
                "APP_DATA_DIR": folder,
                "AZURE_OPENAI_BASE_URL": "https://test.openai.azure.com/",
                "AZURE_OPENAI_API_KEY": "fixture-only",
                "AZURE_OPENAI_DEPLOYMENT_1": "gpt-6.3-astra",
                "AZURE_OPENAI_DEPLOYMENT_2": "gpt-6.2-sol",
                "AZURE_OPENAI_DEPLOYMENT_3": "gpt-6.1-terra",
                "AZURE_OPENAI_DEPLOYMENT_4": "production-east",
            }
        )
        uvicorn.run(
            create_app(config, httpx.MockTransport(fake)),
            host="127.0.0.1",
            port=int(sys.argv[1]) if len(sys.argv) > 1 else 8511,
        )
