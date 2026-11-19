# Architecture du moteur de recherche arXiv

Le corpus couvre la catégorie arXiv `cs.CL` de janvier 2023 à juin 2025. Le manifeste du projet déclare 46 844 notices. La collecte utilise les métadonnées de l’API officielle, avec pagination, cache XML local et au moins trois secondes entre deux appels. Le manifeste actuel décrit un corpus JSONL figé avec son empreinte SHA-256. Un fichier CSV a été annoncé par l’équipe et reste à inspecter pour confirmer son rôle et sa compatibilité. La démonstration utilise les données locales figées.

## Calcul hors ligne et service des requêtes

```mermaid
flowchart LR
    A["API arXiv"] --> B["Collecteur et cache XML"]
    B --> C["JSONL figé et manifeste SHA-256"]
    C -.-> L["Export CSV éventuel : rôle à confirmer"]
    L -.-> D["HDFS"]
    C --> D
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

## Formats de données et provenance

Le pipeline actuel lit le fichier JSONL depuis HDFS avec `spark.read.json`. Le CSV peut avoir deux usages, à confirmer après inspection du fichier.

| Usage du CSV | Conséquence sur la chaîne |
|---|---|
| Export du corpus pour comparer CSV et Parquet | Conserver le JSONL comme entrée de collecte. Comparer les deux formats sur les mêmes notices, les mêmes colonnes et la même opération Spark. |
| Remplacement de l’entrée JSONL | Adapter la lecture ETL après validation des colonnes et du schéma par A. Documenter le lien avec la collecte officielle arXiv et établir un manifeste propre au fichier CSV. |

L’empreinte SHA-256 du JSONL concerne ce fichier précis. Un CSV dérivé reçoit sa propre empreinte et conserve la référence au manifeste source, les règles d’export et les comptages avant et après conversion.

Avant ingestion d’un CSV, vérifier son encodage, son séparateur, les guillemets et les résumés sur plusieurs lignes. Contrôler les identifiants arXiv, les dates, les titres, les résumés, les catégories, les auteurs et les liens de provenance. Définir explicitement la représentation des listes d’auteurs et de catégories et le traitement des valeurs manquantes.

Les champs utilisés actuellement par l’ETL incluent `arxiv_id`, `published`, `title` et `abstract`. Le chargement MongoDB doit établir la correspondance avec le schéma de service, notamment `published_date`, `published_year` et `_id`.

## Intégration à vérifier

- Le tokenizer partagé et le pipeline Spark doivent générer les mêmes tokens pour un texte donné. Le script TF-IDF inspecté utilise encore les composants MLlib `Tokenizer` et `StopWordsRemover`.
- Le calcul Spark produit des vecteurs TF-IDF, mais la sélection finale sauvegardée conserve les mots-clés et omet les vecteurs. Le service de classement requiert l’export du vocabulaire, des IDF et des poids des notices ou des postings, avec la définition de la normalisation et du score.
- Les filtres catégorie et période doivent être appliqués dans les deux modes avant la sélection des cinq résultats. Le plan API décrit un paramètre `year` unique. Une plage d’années reste à convenir pour les exemples ci-dessous.
- Les requêtes d’évaluation sont préparées dans `src/eval/queries.json`, avec 12 requêtes de développement et 8 de test. Les jugements et mesures de pertinence seront produits après chargement et validation des deux moteurs.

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
