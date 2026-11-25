# Latence de l'API (S2-07)

200 requêtes consécutives par mode (les 20 requêtes d'évaluation en boucle), après 20 requêtes d'échauffement. Un seul client, durée mesurée côté client, tout sur un seul ordinateur.

| Mode | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) | Requêtes/s |
|---|---:|---:|---:|---:|---:|
| text | 73.7 | 207.3 | 231.4 | 233.2 | 10.8 |
| tfidf | 30.4 | 122.3 | 159.2 | 167.0 | 21.7 |
