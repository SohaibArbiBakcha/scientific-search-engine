# Mesures NoSQL (S2-04)

Collection `scientific_papers.notices` : 46844 documents.

## explain("executionStats")

| Requête | Durée serveur (ms) | Docs examinés | Docs retournés | Plan | Médiane client x5 (ms) |
|---|---:|---:|---:|---|---:|
| Filtre année=2024 + catégorie=cs.CL, AVEC idx_year_cat | 11 | 14999 | 14999 | SHARD_MERGE | 198.8 |
| Même filtre, SANS index (scan complet) | 19 | 46844 | 14999 | SHARD_MERGE | 200.4 |
| Recherche texte 'attention mechanism' (idx_text_search) | 10 | 7135 | 7135 | SHARD_MERGE | 1.4 |

## Distribution des documents entre les shards

| Shard | Documents | Taille (Mo) |
|---|---:|---:|
| shard01rs | 23548 | 44.0 |
| shard02rs | 23296 | 43.5 |

## Taille des index

| Index | Taille (Mo) |
|---|---:|
| _id_ | 1.5 |
| arxiv_id_hashed | 1.7 |
| idx_text_search | 65.2 |
| idx_year_cat | 0.4 |
