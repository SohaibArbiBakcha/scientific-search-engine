"""Engineer C search API. Run from repository root with uvicorn src.api.main:app.

WHAT   : FastAPI service exposing /search and /notice/{id} on top of the sharded MongoDB.
WHAT FOR : the online, low-latency half of the architecture (the UI calls this API).
WHY    : FastAPI gives typed query validation and automatic docs at /docs; the heavy
         computation already happened offline in Spark, so requests are answered by Mongo only.
"""
import os
import re
from contextlib import asynccontextmanager
from pathlib import Path
from time import perf_counter

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from pymongo import MongoClient
from pymongo.errors import PyMongoError
from typing import Literal

from src.api.tfidf_search import tfidf_search  # tfidf ranking from the exported postings (B)


@asynccontextmanager
async def lifespan(app):
    # Startup/shutdown hook: open ONE MongoClient for the whole process (connection pool
    # is reused across requests) and close it cleanly when the server stops.
    # We always connect through mongos (the router) so both shards are queried.
    client = MongoClient(
        os.getenv("MONGO_URI", "mongodb://localhost:27117"),
        serverSelectionTimeoutMS=3000,  # fail fast if mongos is down (useful for the shard-failure demo)
        socketTimeoutMS=10000,  # never hang more than 10 s on a slow shard
    )
    app.state.notices = client[os.getenv("MONGO_DB", "scientific_papers")]["notices"]
    try:
        yield
    finally:
        client.close()


app = FastAPI(title="arXiv Search", version="1.0.0", lifespan=lifespan)


def snippet(abstract, query, size=280):
    """Return a ~280-char excerpt of the abstract, starting ~70 chars before the first
    query term found, so the user sees the match in context (adds ... when cut)."""
    text = " ".join((abstract or "").split())
    terms = re.findall(r"[a-z0-9]{2,}", query.lower())
    positions = [text.lower().find(term) for term in terms]
    matches = [position for position in positions if position >= 0]
    start = max(0, min(matches) - 70) if matches else 0
    excerpt = text[start:start + size]
    return ("…" if start else "") + excerpt + ("…" if start + size < len(text) else "")


def public_notice(doc):
    """Map a MongoDB document to the public JSON contract (plan section 4.3).
    Uses .get() with fallbacks so a missing optional field never crashes the API."""
    identifier = str(doc.get("arxiv_id", doc.get("_id", "")))
    return {
        "arxiv_id": identifier,
        "title": doc.get("title", ""),
        "abstract": doc.get("abstract", ""),
        "authors": doc.get("authors", []),
        "primary_category": doc.get("primary_category"),
        "categories": doc.get("categories", []),
        "published_date": doc.get("published_date", doc.get("published")),
        "published_year": doc.get("published_year"),
        "abs_url": doc.get("abs_url") or f"https://arxiv.org/abs/{identifier}",
    }


def search_tfidf(q, category, year_from, year_to, limit, started):
    """mode=tfidf: rank with the Spark-exported postings, then fetch the 5 notices to display."""
    try:
        db = app.state.notices.database
        ranked, total = tfidf_search(db, q, limit, category, year_from, year_to)
        docs = {d["arxiv_id"]: d for d in app.state.notices.find(
            {"arxiv_id": {"$in": [a for a, _ in ranked]}}).max_time_ms(10000)}
    except PyMongoError as error:
        raise HTTPException(503, "MongoDB tfidf search unavailable. Check the service and postings.") from error
    hits = []
    for arxiv_id, score in ranked:
        doc = docs.get(arxiv_id)
        if doc is None:  # postings and notices out of sync: skip rather than crash
            continue
        notice = public_notice(doc)
        notice.pop("abstract")
        notice["snippet"] = snippet(doc.get("abstract"), q)
        notice["score"] = round(score, 6)
        hits.append(notice)
    return {
        "query": q, "mode": "tfidf", "hits": hits, "total_results": total,
        "execution_time_ms": round((perf_counter() - started) * 1000, 3),
    }


# Same handler exposed on two URLs: /search (short) and /api/v1/search (the plan's contract).
@app.get("/search")
@app.get("/api/v1/search")
def search(
    q: str = Query(min_length=1, max_length=500),
    mode: Literal["text", "tfidf"] = "text",
    category: str | None = Query(default=None, min_length=1, max_length=50),
    year: int | None = Query(default=None, ge=1991, le=2100),
    year_from: int | None = Query(default=None, ge=1991, le=2100),
    year_to: int | None = Query(default=None, ge=1991, le=2100),
    limit: int = Query(default=5, ge=1, le=5),  # the subject asks for the top 5 only
):
    """Search notices. mode=text uses the MongoDB weighted text index; mode=tfidf is
    served from Spark-exported postings (not available until S1-14 is integrated)."""
    started = perf_counter()  # start of the latency measurement (execution_time_ms)
    q = q.strip()
    if not q:
        raise HTTPException(422, "Query must contain non-whitespace characters.")
    # Input validation: reject contradictory filters early with a clear 422 error.
    if year is not None and (year_from is not None or year_to is not None):
        raise HTTPException(422, "Use year or an inclusive year range.")
    if year_from is not None and year_to is not None and year_from > year_to:
        raise HTTPException(422, "year_from must be no greater than year_to.")
    if mode == "tfidf":
        # Served from the postings exported by Spark (S1-14, src/spark/export_postings.py).
        low, high = (year, year) if year is not None else (year_from, year_to)
        return search_tfidf(q, category, low, high, limit, started)
    # Build the Mongo filter: $text uses idx_text_search; category / year narrow the result
    # using the compound index idx_year_cat.
    filters = {"$text": {"$search": q}}
    if category:
        filters["primary_category"] = category
    if year is not None:
        filters["published_year"] = year
    elif year_from is not None or year_to is not None:
        bounds = {}
        if year_from is not None:
            bounds["$gte"] = year_from
        if year_to is not None:
            bounds["$lte"] = year_to
        filters["published_year"] = bounds
    try:
        collection = app.state.notices
        total = collection.count_documents(filters, maxTimeMS=10000)  # total_results shown to the user
        # Sort by textScore (relevance, title weighted 3x abstract); arxiv_id breaks ties so the
        # order is deterministic (needed for reproducible Precision@5 evaluation).
        cursor = collection.find(filters, {"score": {"$meta": "textScore"}})
        documents = list(cursor.sort([
            ("score", {"$meta": "textScore"}), ("arxiv_id", 1)
        ]).limit(limit).max_time_ms(10000))
    except PyMongoError as error:
        # A stopped shard (chaos demo, S2-08) ends up here: an explicit 503, not a crash.
        raise HTTPException(503, "MongoDB search unavailable. Check the service and text index.") from error
    # Shape each hit: drop the long abstract, replace it by a short contextual snippet.
    hits = []
    for doc in documents:
        notice = public_notice(doc)
        notice.pop("abstract")
        notice["snippet"] = snippet(doc.get("abstract"), q)
        notice["score"] = float(doc.get("score", 0))
        hits.append(notice)
    return {
        "query": q, "mode": mode, "hits": hits, "total_results": total,
        "execution_time_ms": round((perf_counter() - started) * 1000, 3),
    }


@app.get("/notice/{arxiv_id:path}")
@app.get("/api/v1/notice/{arxiv_id:path}")
def notice(arxiv_id: str):
    """Return one notice by arXiv id (versions like 2301.00320v2 are accepted)."""
    # Whitelist regex: only valid arXiv id formats reach the database (no injection).
    if not re.fullmatch(r"(?:[0-9]{4}\.[0-9]{4,5}|[a-zA-Z-]+(?:\.[A-Z]{2})?/[0-9]{7})(?:v[0-9]+)?", arxiv_id):
        raise HTTPException(422, "Invalid arXiv identifier.")
    identifier = re.sub(r"v[0-9]+$", "", arxiv_id)  # strip the version suffix
    try:
        doc = app.state.notices.find_one({"arxiv_id": identifier})
    except PyMongoError as error:
        raise HTTPException(503, "MongoDB notice service unavailable.") from error
    if doc is None:
        raise HTTPException(404, "Notice not found.")
    return public_notice(doc)


@app.get("/", include_in_schema=False)
def home():
    """Serve the offline web UI (ui/index.html, task S1-15) from the same origin as the API."""
    return FileResponse(Path(__file__).resolve().parents[2] / "ui" / "index.html")
