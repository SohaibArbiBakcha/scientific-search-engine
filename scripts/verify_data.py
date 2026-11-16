"""Vérifie que le jsonl local est identique à celui du MANIFEST (même sha256 pour les 3 membres)."""
import hashlib, json, sys, pathlib
raw = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else "data/raw")
m = json.loads((raw / "MANIFEST.json").read_text())
h = hashlib.sha256()
with open(raw / m["file"], "rb") as f:
    for chunk in iter(lambda: f.read(1 << 20), b""):
        h.update(chunk)
ok = h.hexdigest() == m["sha256"]
print("OK" if ok else "MISMATCH", h.hexdigest())
sys.exit(0 if ok else 1)
