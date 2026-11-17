# Architecture du moteur de recherche arXiv

Le corpus couvre la catégorie arXiv `cs.CL` de janvier 2023 à juin 2025. Le manifeste du projet déclare 46 844 notices. La collecte utilise les métadonnées de l’API officielle, avec pagination, cache XML local et au moins trois secondes entre deux appels. Le corpus JSONL est figé avec son empreinte SHA-256. La démonstration utilise ce corpus local.

## Calcul hors ligne et service des requêtes

```mermaid
flowchart LR
    A["API arXiv"] --> B["Collecteur et cache XML"]
    B --> C["JSONL figé et manifeste SHA-256"]
    C --> D["HDFS"]
    D --> E["PySpark : nettoyage et dédoublonnage"]
    E --> F["Parquet dans HDFS, partitionné par année"]
    E --> G["Spark MLlib : vocabulaire, IDF et vecteurs TF-IDF"]
    F --> H["MongoDB shardé : notices et index texte"]
    G --> I["MongoDB shardé : postings et poids IDF"]
    H --> J["FastAPI : recherche et détail"]
    I --> J
    J --> K["Interface web locale"]
```

- **Mode texte.** MongoDB classe les notices par score textuel sur le titre et le résumé. L’API applique les filtres demandés avant de sélectionner les cinq premiers résultats.
- **Mode TF-IDF.** Spark calcule les vecteurs des notices hors ligne. À la requête, l’API utilise la tokenisation compatible avec le modèle, les poids IDF exportés et les postings stockés dans MongoDB pour classer les notices admissibles. Spark et arXiv ne sont pas sollicités pendant la démonstration.
- **Affichage.** Chaque résultat fournit le titre, un extrait du résumé, la date de publication et le lien de provenance arXiv. Le détail s’ouvre localement par identifiant. Le lien externe est conservé pour consultation avec une connexion.

## Trois requêtes cibles

Les intentions sont formulées en français. Les chaînes de recherche illustrent une interrogation en anglais du corpus scientifique.

| Type | Intention | Saisie | Filtres | Comportement attendu |
|---|---|---|---|---|
| Précise | Trouver des articles qui appliquent LoRA à l’adaptation de grands modèles de langue. | `LoRA parameter efficient fine tuning language models` | Catégorie principale `cs.CL`, 2024–2025 | Comparer les cinq premiers résultats de chaque mode. Juger pertinent un article dont LoRA et l’adaptation de modèles de langue font partie de la contribution. |
| Reformulation | Retrouver des travaux sur le même sujet avec d’autres termes. | `adapting large language models by training low rank matrices` | Mêmes filtres | Appliquer le même critère de pertinence et comparer les rangs. Relever les articles retrouvés seulement avec l’une des formulations. |
| Hors sujet | Chercher des observations d’ondes gravitationnelles issues de fusions de trous noirs. | `gravitational wave observations binary black hole mergers` | Catégorie principale `cs.CL`, période du corpus | Accepter une liste vide ou courte. Si un moteur remonte des correspondances lexicales, juger chaque notice sur son sujet réel. |

Les deux modes renvoient jusqu’à cinq résultats. Les résultats ci-dessus décrivent des comportements à vérifier sur le corpus chargé. La requête précise sert aussi à ouvrir une notice par son identifiant et à contrôler la date et le lien de provenance.

## Index et accès MongoDB

| Collection | Index ou clé | Accès visé | État |
|---|---|---|---|
| `scientific_papers.notices` | Clé de sharding `{ primary_category: "hashed", arxiv_id: 1 }` | Routage via `mongos` selon les prédicats de la requête | Déclarée dans `src/nosql/init_sharding.js`. La distribution effective sur les deux shards reste à mesurer avec B. |
| `scientific_papers.notices` | Index texte `{ title: "text", abstract: "text" }`, poids titre 3 et résumé 1 | Recherche textuelle et classement par `textScore` | Spécifié dans le plan. Création et plan d’exécution à vérifier avec B. |
| `scientific_papers.notices` | Index composé `{ published_year: 1, primary_category: 1 }` | Filtres année et catégorie principale | Spécifié dans le plan. Vérifier l’accès sur une année et sur une plage avec `explain()`. |
| `scientific_papers.notices` | Index `_id` avec `_id = arxiv_id` selon le schéma prévu | Ouverture d’une notice par identifiant | Contrat à vérifier sur les données chargées. Une requête sur `_id` seul peut interroger plusieurs shards. |
| Export TF-IDF | Accès aux postings par terme du vocabulaire | Récupération des poids nécessaires au classement | Noms des collections, clés et format de l’export à confirmer avec B en S1-14. |

Références internes : [README](../README.md) · [Plan technique](implementation_plan.md) · [Initialisation MongoDB](../src/nosql/init_sharding.js) · [Manifeste](../data/raw/MANIFEST.json)
