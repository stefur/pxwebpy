import json
from pathlib import Path

UPSTREAM = Path("schemas/jsonstat2.upstream.json")
PATCHED = Path("schemas/jsonstat2.json")

schema = json.loads(UPSTREAM.read_text(encoding="utf-8"))

# msgspec can't keep extra keys on an empty Struct, so make extension a plain dict instead. This applies to "show".
schema["$defs"]["extension"] = {"type": "object", "additionalProperties": {}}

PATCHED.write_text(json.dumps(schema, indent=2) + "\n", encoding="utf-8")
