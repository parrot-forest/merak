"""Python / Ray Parrot component answering bin:merak.risk.Assess#v1."""

import json
import ray
from parrot_protocol import AsyncTraceActor, current_parent


@ray.remote
class RiskScorer(AsyncTraceActor):
    async def ask(self, key: str, payload: bytes):
        if key != "bin:merak.risk.Assess#v1":
            raise ValueError(f"Unsupported typeKey: {key}")
        req = json.loads(payload.decode("utf-8"))
        amount = req.get("amount", 0)
        score = 23 if amount <= 1000 else 88
        trace = current_parent()
        resp = {
            "score": score,
            "approved": score < 80,
            "traced": trace is not None,
        }
        return "bin:merak.risk.Score#v1", json.dumps(resp).encode("utf-8")


def parrot_entry(context):
    return RiskScorer.remote()
