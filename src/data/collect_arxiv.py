#!/usr/bin/env python3
"""
arXiv metadata collector — Sujet 08 (moteur de recherche arXiv).

Collects metadata (no PDFs) from the official arXiv API, one month at a time,
respecting the 3-second rule. Every API page is cached on disk, so:
  - a crash or Ctrl+C can be resumed by re-running the same command,
  - a re-run never re-downloads what is already cached (idempotent),
  - the final corpus is frozen in data/raw/ and the demo needs no network.

Only the Python standard library is used.

Usage (example: cs.CL, 2023-2024, cap at 50k records):
    python collect_arxiv.py --category cs.CL --start 2023-01 --end 2024-12 --limit 50000

Output:
    data/cache/<cat>/<YYYY-MM>_<offset>.xml   raw API pages (cache)
    data/raw/arxiv_<cat>_<start>_<end>.jsonl  one JSON record per line
    data/raw/MANIFEST.json                    query, date, counts, sha256 (provenance)

License: arXiv metadata is CC0. Respect the API terms: 1 request / 3 s.
"""
import argparse
import hashlib
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

API_URL = "http://export.arxiv.org/api/query"
PAGE_SIZE = 500          # arXiv allows up to 2000; 500 is faster and more reliable
SLEEP_S = 5.0            # >= 3 s required; 5 s avoids HTTP 429 throttling
MAX_RETRIES = 8
NS = {
    "atom": "http://www.w3.org/2005/Atom",
    "arxiv": "http://arxiv.org/schemas/atom",
    "opensearch": "http://a9.com/-/spec/opensearch/1.1/",
}

_last_call = 0.0


def months(start: str, end: str):
    """Yield (YYYY-MM, from_ts, to_ts) for every month between start and end."""
    y, m = map(int, start.split("-"))
    ey, em = map(int, end.split("-"))
    while (y, m) <= (ey, em):
        ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
        yield f"{y:04d}-{m:02d}", f"{y:04d}{m:02d}010000", f"{ny:04d}{nm:02d}010000"
        y, m = ny, nm


def fetch(url: str) -> bytes:
    """GET with the 3-second rule and exponential backoff."""
    global _last_call
    for attempt in range(1, MAX_RETRIES + 1):
        wait = SLEEP_S - (time.time() - _last_call)
        if wait > 0:
            time.sleep(wait)
        _last_call = time.time()
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "ISMAGI-BigData-Sujet08/1.0"})
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code in (429, 503):
                # Throttled: honour Retry-After if given, else wait minutes, not seconds
                ra = e.headers.get("Retry-After") if e.headers else None
                backoff = int(ra) if ra and ra.isdigit() else 60 * attempt
                print(f"  ! HTTP {e.code} (rate limited) — retry {attempt}/{MAX_RETRIES} in {backoff}s",
                      file=sys.stderr)
            else:
                backoff = SLEEP_S * 2 ** attempt
                print(f"  ! HTTP {e.code} — retry {attempt}/{MAX_RETRIES} in {backoff:.0f}s", file=sys.stderr)
            time.sleep(backoff)
        except (urllib.error.URLError, TimeoutError) as e:
            backoff = SLEEP_S * 2 ** attempt
            print(f"  ! {e} — retry {attempt}/{MAX_RETRIES} in {backoff:.0f}s", file=sys.stderr)
            time.sleep(backoff)
    raise RuntimeError(f"Failed after {MAX_RETRIES} retries: {url}")


def parse_page(xml_bytes: bytes):
    """Return (total_results, [records]) from one Atom page."""
    root = ET.fromstring(xml_bytes)
    total = int(root.findtext("opensearch:totalResults", "0", NS))
    records = []
    for e in root.findall("atom:entry", NS):
        full_id = e.findtext("atom:id", "", NS).rsplit("/abs/", 1)[-1]   # e.g. 2401.01234v2
        if not full_id or "v" not in full_id:
            continue
        arxiv_id, version = full_id.rsplit("v", 1)
        primary = e.find("arxiv:primary_category", NS)
        records.append({
            "arxiv_id": arxiv_id,
            "version": int(version) if version.isdigit() else None,
            "title": " ".join(e.findtext("atom:title", "", NS).split()),
            "abstract": " ".join(e.findtext("atom:summary", "", NS).split()),
            "authors": [a.findtext("atom:name", "", NS) for a in e.findall("atom:author", NS)],
            "primary_category": primary.get("term") if primary is not None else None,
            "categories": [c.get("term") for c in e.findall("atom:category", NS)],
            "published": e.findtext("atom:published", None, NS),
            "updated": e.findtext("atom:updated", None, NS),
            "doi": e.findtext("arxiv:doi", None, NS),
            "journal_ref": e.findtext("arxiv:journal_ref", None, NS),
            "comment": e.findtext("arxiv:comment", None, NS),
            "abs_url": f"https://arxiv.org/abs/{arxiv_id}",
        })
    return total, records


def collect(category: str, start: str, end: str, limit: int, out_dir: Path):
    cache_dir = out_dir / "cache" / category
    raw_dir = out_dir / "raw"
    cache_dir.mkdir(parents=True, exist_ok=True)
    raw_dir.mkdir(parents=True, exist_ok=True)

    collected, api_calls, cache_hits = 0, 0, 0
    pages = []  # ordered list of cached page files used for the corpus

    for ym, ts_from, ts_to in months(start, end):
        query = f"cat:{category} AND submittedDate:[{ts_from} TO {ts_to}]"
        offset, total = 0, None
        while total is None or offset < total:
            if collected >= limit:
                break
            page_file = cache_dir / f"{ym}_{offset:06d}.xml"
            if page_file.exists():
                data = page_file.read_bytes()
                cache_hits += 1
            else:
                params = urllib.parse.urlencode({
                    "search_query": query, "start": offset, "max_results": PAGE_SIZE,
                    "sortBy": "submittedDate", "sortOrder": "ascending",
                })
                data = fetch(f"{API_URL}?{params}")
                api_calls += 1
                t, recs = parse_page(data)
                # arXiv sometimes returns an empty page by mistake: retry once before caching
                if not recs and offset < t:
                    print(f"  ! empty page {ym} offset {offset}, retrying", file=sys.stderr)
                    data = fetch(f"{API_URL}?{params}")
                    api_calls += 1
                page_file.write_bytes(data)
            total, recs = parse_page(data)
            if not recs:
                break
            pages.append(page_file)
            collected += len(recs)
            print(f"{ym} offset {offset:>6} : +{len(recs):>4}  (month total {total}, overall {collected})")
            offset += PAGE_SIZE
        if collected >= limit:
            print(f"Limit {limit} reached.")
            break

    # Write the frozen raw corpus from the cache (raw = possible duplicates; Spark dedupes)
    out_file = raw_dir / f"arxiv_{category}_{start}_{end}.jsonl"
    n = 0
    with out_file.open("w", encoding="utf-8") as f:
        for p in pages:
            for r in parse_page(p.read_bytes())[1]:
                if n >= limit:
                    break
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
                n += 1

    sha = hashlib.sha256(out_file.read_bytes()).hexdigest()
    manifest = {
        "source": "arXiv API (http://export.arxiv.org/api/query)",
        "license": "CC0 1.0 (arXiv metadata)",
        "category": category, "period": [start, end], "limit": limit,
        "collected_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "records_written": n, "api_calls": api_calls, "cache_hits": cache_hits,
        "file": out_file.name, "sha256": sha,
    }
    (raw_dir / "MANIFEST.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"\nDone: {n} records -> {out_file}\nsha256 {sha}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Collect arXiv metadata (Sujet 08).")
    ap.add_argument("--category", default="cs.CL", help="arXiv category, e.g. cs.CL, cs.IR, cs.LG")
    ap.add_argument("--start", default="2023-01", help="first month YYYY-MM")
    ap.add_argument("--end", default="2024-12", help="last month YYYY-MM")
    ap.add_argument("--limit", type=int, default=50000, help="max records (subject: 20k-50k)")
    ap.add_argument("--out", default="data", help="output directory")
    a = ap.parse_args()
    collect(a.category, a.start, a.end, a.limit, Path(a.out))
