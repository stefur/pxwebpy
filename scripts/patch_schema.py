import json
from pathlib import Path
from typing import Any

import yaml

# There is what seems to be a bug in the API spec which makes this little patch necessary. Essentially strip the faulty pattern that causes the issue

UPSTREAM = Path("schemas/PxAPI-2.upstream.yml")
PATCHED = Path("schemas/PxAPI-2.yml")


def strip_date_pattern(node: dict[str, Any] | list[Any]) -> None:
    """The spec puts a date-only pattern on fields the API sends as date-times."""
    if isinstance(node, dict):
        if str(node.get("pattern", "")).startswith("^((19|20)"):
            del node["pattern"]
        for v in node.values():
            strip_date_pattern(v)
    elif isinstance(node, list):
        for v in node:
            strip_date_pattern(v)


spec = yaml.safe_load(UPSTREAM.read_text(encoding="utf-8"))
strip_date_pattern(spec)
PATCHED.write_text(json.dumps(spec, indent=2) + "\n", encoding="utf-8")
