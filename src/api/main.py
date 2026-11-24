"""Engineer C search API. Run from repository root with uvicorn src.api.main:app."""
import os
import re
from contextlib import asynccontextmanager
from time import perf_counter

from fastapi import FastAPI, HTTPException, Query
from pymongo import MongoClient
from pymongo.errors import PyMongoError
from typing import Literal


@asynccontextmanager
async def lifespan(app):
    client = MongoClient(
        os.getenv("MONGO_URI", "mongodb://localhost:27017"),
        serverSelectionTimeoutMS=3000,
        socketTimeoutMS=10000,
    )
    app.state.notices = client[os.getenv("MONGO_DB", "scientific_papers")]["notices"]
    try:
        yield
    finally:
        client.close()


app = FastAPI(title="arXiv Search", version="1.0.0", lifespan=lifespan)


def snippet(abstract, query, size=280):
    text = " ".join((abstract or "").split())
    terms = re.findall(r"[a-z0-9]{2,}", query.lower())
    positions = [text.lower().find(term) for term in terms]
    matches = [position for position in positions if position >= 0]
    start = max(0, min(matches) - 70) if matches else 0
    excerpt = text[start:start + size]
    return ("…" if start else "") + excerpt + ("…" if start + size < len(text) else "")


def public_notice(doc):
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


@app.get("/search")
@app.get("/api/v1/search")
def search(
    q: str = Query(min_length=1, max_length=500),
    mode: Literal["text", "tfidf"] = "text",
    category: str | None = Query(default=None, min_length=1, max_length=50),
    year: int | None = Query(default=None, ge=1991, le=2100),
    year_from: int | None = Query(default=None, ge=1991, le=2100),
    year_to: int | None = Query(default=None, ge=1991, le=2100),
    limit: int = Query(default=5, ge=1, le=5),
):
    started = perf_counter()
    q = q.strip()
    if not q:
        raise HTTPException(422, "Query must contain non-whitespace characters.")
    if year is not None and (year_from is not None or year_to is not None):
        raise HTTPException(422, "Use year or an inclusive year range.")
    if year_from is not None and year_to is not None and year_from > year_to:
        raise HTTPException(422, "year_from must be no greater than year_to.")
    if mode == "tfidf":
        raise HTTPException(
            503,
            "TF-IDF ranking awaits Spark vocabulary, IDF weights and document "
            "weights/postings export. Current top_keywords cannot reproduce ranking.",
        )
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
        total = collection.count_documents(filters, maxTimeMS=10000)
        cursor = collection.find(filters, {"score": {"$meta": "textScore"}})
        documents = list(cursor.sort([
            ("score", {"$meta": "textScore"}), ("arxiv_id", 1)
        ]).limit(limit).max_time_ms(10000))
    except PyMongoError as error:
        raise HTTPException(503, "MongoDB search unavailable. Check the service and text index.") from error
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
    if not re.fullmatch(r"(?:[0-9]{4}\.[0-9]{4,5}|[a-zA-Z-]+(?:\.[A-Z]{2})?/[0-9]{7})(?:v[0-9]+)?", arxiv_id):
        raise HTTPException(422, "Invalid arXiv identifier.")
    identifier = re.sub(r"v[0-9]+$", "", arxiv_id)
    try:
        doc = app.state.notices.find_one({"arxiv_id": identifier})
    except PyMongoError as error:
        raise HTTPException(503, "MongoDB notice service unavailable.") from error
    if doc is None:
        raise HTTPException(404, "Notice not found.")
    return public_notice(doc)
