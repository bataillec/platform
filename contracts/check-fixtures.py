#!/usr/bin/env python3
"""Validates the fixtures against the event schemas: valid/ must pass, invalid/ must fail.

Needs the `jsonschema` package (pip install "jsonschema[format]"; without the format extras, `date-time` is not checked). Run from anywhere: python3 contracts/check-fixtures.py
"""
import json
import sys
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker, RefResolver

root = Path(__file__).parent
schemas = {p.name: json.loads(p.read_text()) for p in (root / "events").glob("*.schema.json")}
store = {s["$id"]: s for s in schemas.values()}
# Sibling refs ("envelope.v1.schema.json") are resolved against the $id of the referring schema
formats = FormatChecker()

# fixtures/<schema name>/{valid,invalid}/*.json -> events/<schema name>.schema.json
failures = 0
checked = 0
for case_dir in sorted((root / "fixtures").iterdir()):
    schema = schemas[f"{case_dir.name}.schema.json"]
    resolver = RefResolver.from_schema(schema, store=store)
    validator = Draft202012Validator(schema, resolver=resolver, format_checker=formats)
    for kind in ("valid", "invalid"):
        for f in sorted((case_dir / kind).glob("*.json")):
            checked += 1
            errors = list(validator.iter_errors(json.loads(f.read_text())))
            ok = (not errors) if kind == "valid" else bool(errors)
            if not ok:
                failures += 1
                detail = "; ".join(e.message for e in errors) if errors else "accepted by the schema"
                print(f"FAIL {f.relative_to(root)}: {detail}")
print(f"{checked} fixtures checked, {failures} failed")
sys.exit(1 if failures else 0)
