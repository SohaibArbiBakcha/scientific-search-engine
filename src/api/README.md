Run from the repository root after installing requirements.txt:

    .\.venv\Scripts\python.exe -m uvicorn src.api.main:app --host 127.0.0.1 --port 8000

Interactive API documentation is at http://127.0.0.1:8000/docs.
MONGO_URI defaults to mongodb://localhost:27117 (the docker-compose mongos; a local MongoDB on 27017 would shadow it) and MONGO_DB to scientific_papers.
The API uses the existing notices collection and never creates or changes indexes.

Search examples:
    /search?q=language&mode=text&year=2024
    /search?q=translation&year_from=2023&year_to=2025

Both /search and /api/v1/search are supported, as are /notice/{id} and
/api/v1/notice/{id}. Limits are 1 through 5. Year ranges are inclusive.
Category filters use primary_category, matching the existing loader and plan.

TF-IDF currently returns HTTP 503 because the team pipeline exports only
top_keywords. Full TF-IDF integration needs the vocabulary, IDF, weights or
postings, normalization and tokenizer contract from the pipeline owners.
S1-13 remains pending full two-mode integration validation.
