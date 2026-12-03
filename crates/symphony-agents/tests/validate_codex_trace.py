"""Validate frames recorded by SYMPHONY_D_TRACE using generated Codex schemas.

Run with Python and the jsonschema package installed. Pass the schema directory
from codex app-server generate-json-schema and the fixture trace path.
"""
import collections
import json
import pathlib
import sys

import jsonschema

directory, trace = (pathlib.Path(path) for path in sys.argv[1:])
counts = collections.Counter()
validators = {}
for line in trace.read_text().splitlines():
    schema, payload = json.loads(line)
    if schema not in validators:
        definition = json.loads((directory / (schema + ".json")).read_text())
        validator = jsonschema.validators.validator_for(definition)
        validator.check_schema(definition)
        validators[schema] = validator(definition)
    try:
        validators[schema].validate(payload)
    except jsonschema.ValidationError as error:
        sys.exit(f"{schema}: {error.message[:600]}")
    counts[schema] += 1

if not counts:
    sys.exit("No frames found")
print(f"Validated {sum(counts.values())} payloads against {len(counts)} Codex schemas")
