# Sujet 08 - Moteur de recherche arXiv cs.CL (ISMAGI CI3)
HDFS + Spark (calcul batch) -> MongoDB shardé (service) -> FastAPI -> UI. Plan : `docs/implementation_plan.md`.

## Démarrage
1. Copier `arxiv_cs.CL_2023-01_2025-06.jsonl` dans `data/raw/` puis `python scripts/verify_data.py` (doit afficher OK).
2. `python -m venv .venv && .venv\Scripts\activate && pip install -r requirements.txt`
3. `powershell -ExecutionPolicy Bypass -File scripts/up.ps1` (ou `make up`)
4. `powershell -ExecutionPolicy Bypass -File scripts/check.ps1` : 2 datanodes, 2 workers, 2 shards.
UIs : HDFS http://localhost:9870 - Spark http://localhost:8080 - mongos localhost:27017
