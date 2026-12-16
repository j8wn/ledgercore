"""Check tracked source formatting and syntax of JSON supplied with LedgerCore."""
import json
from pathlib import Path

root = Path(__file__).resolve().parents[1]
excluded = {"node_modules", "target", "dist", ".git", "runs"}
extensions = {".java", ".sql", ".css", ".py", ".js", ".tsx", ".yml", ".json", ".sh", ".xml", ".md"}
errors = []
for p in root.rglob("*"):
    relative = p.relative_to(root)
    if not p.is_file() or excluded.intersection(relative.parts) or p.suffix not in extensions:
        continue
    content = p.read_bytes()
    if not content.endswith(b"\n"):
        errors.append(f"{relative}: missing final newline")
    for line, value in enumerate(content.splitlines(), 1):
        if value.endswith((b" ", b"\t")):
            errors.append(f"{relative}:{line}: trailing whitespace")
    if p.suffix == ".json":
        json.loads(content)
    if p.suffix == ".py":
        compile(content, str(p), "exec")
if errors:
    raise SystemExit("\n".join(errors))
print("Source formatting and structured files validated.")
