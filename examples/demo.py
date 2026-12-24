import json
from pathlib import Path

from fjell_schema import domain

from fjell_sync import checkout, edit, reconcile, start


def load(n):
    return json.loads((Path(__file__).parents[1] / "fixtures" / (n + ".json")).read_text())


d = domain(load("cup"))
fixture = load("offline")
g = fixture["grant"]
state = start(d, g["scope"], fixture["record"])
copy = checkout(d, state, g)
for operation, shirt in [("device-1", 11), ("device-2", 9), ("device-1", 11)]:
    result = reconcile(
        d, state, edit(copy, operation, {"shirt": shirt}), g, "2026-07-01T00:00:00.000Z"
    )
    state = result.pop("next")
    print(json.dumps(result))
