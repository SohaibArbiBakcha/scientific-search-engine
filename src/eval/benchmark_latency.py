"""
Benchmark de latence de l'API (tâche S2-07).

QUOI      : envoie des requêtes HTTP consécutives à l'API, pour chaque mode, et calcule
            p50, p95, p99 et le débit. Résultat écrit dans docs/latency.md.
POUR QUOI : chiffrer le temps de réponse perçu par l'utilisateur (p95 sur >= 100 requêtes).
POURQUOI  : le p95 montre les requêtes lentes que la moyenne cache. Un échauffement non mesuré
            évite de compter le premier chargement à froid.

Usage : uvicorn src.api.main:app --port 8000   (dans un autre terminal)
        python src/eval/benchmark_latency.py [--n 200]
"""
import argparse
import json
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WARMUP = 20


def percentile(values, p):
    """Percentile par rang le plus proche (valeur réellement observée)."""
    ordered = sorted(values)
    rank = max(1, -(-len(ordered) * p // 100))  # plafond de n*p/100
    return ordered[int(rank) - 1]


def call(base, query, mode):
    """Exécute une recherche et retourne la durée côté client en millisecondes."""
    url = f"{base}/search?{urllib.parse.urlencode({'q': query, 'mode': mode})}"
    start = time.perf_counter()
    with urllib.request.urlopen(url, timeout=30) as response:
        response.read()
    return (time.perf_counter() - start) * 1000


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:8000")
    parser.add_argument("--n", type=int, default=200, help="requêtes mesurées par mode (>= 100)")
    args = parser.parse_args()
    data = json.loads((ROOT / "src/eval/queries.json").read_text(encoding="utf-8"))
    queries = [q["q"] for q in data["queries"]]
    lines = ["# Latence de l'API (S2-07)", "",
             f"{args.n} requêtes consécutives par mode (les 20 requêtes d'évaluation en boucle), "
             f"après {WARMUP} requêtes d'échauffement. Un seul client, durée mesurée côté client, "
             "tout sur un seul ordinateur.", "",
             "| Mode | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) | Requêtes/s |",
             "|---|---:|---:|---:|---:|---:|"]
    for mode in ("text", "tfidf"):
        for i in range(WARMUP):
            call(args.base, queries[i % len(queries)], mode)
        start = time.perf_counter()
        times = [call(args.base, queries[i % len(queries)], mode) for i in range(args.n)]
        total = time.perf_counter() - start
        lines.append(f"| {mode} | {percentile(times, 50):.1f} | {percentile(times, 95):.1f} | "
                     f"{percentile(times, 99):.1f} | {max(times):.1f} | {args.n / total:.1f} |")
    (ROOT / "docs/latency.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
