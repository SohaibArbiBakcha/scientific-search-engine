# Scénario de la vidéo de secours (S2-12) - 2 min 45

Enregistrement : barre de jeu Windows (`Win + Alt + R`) ou OBS, en 1080p. Exporter en MP4.

**Préparer avant d'enregistrer** : cluster démarré et chargé (`up.ps1`, `run_pipeline.ps1`), API lancée
(`uvicorn src.api.main:app --port 8000`), onglets ouverts sur http://127.0.0.1:8000, http://localhost:9870
et http://localhost:8080, un terminal dans le dossier du projet. Couper les notifications.

| Temps | À l'écran | À dire |
|---|---|---|
| 0:00-0:20 | README, schéma d'architecture | "46 844 articles arXiv. Spark calcule hors ligne, MongoDB shardé sert les requêtes." |
| 0:20-0:40 | UI HDFS (3 datanodes), UI Spark (2 workers) | "Trois datanodes et deux workers, lancés par un seul script." |
| 0:40-0:55 | Terminal : `scripts/check.ps1` | "Les deux shards MongoDB sont enregistrés." |
| 0:55-1:25 | UI web : "LoRA parameter efficient fine tuning", mode texte puis TF-IDF | "Les cinq premiers résultats, avec extrait, date et lien. Deux moteurs, mêmes filtres." |
| 1:25-1:40 | UI web : filtre année 2024 | "Les filtres sont appliqués avant le classement." |
| 1:40-2:25 | Terminal : `docker stop mongo-shard01`, relancer une recherche (erreur 503), puis `docker start mongo-shard01`, relancer | "Un shard tombe : la recherche échoue explicitement. Répartir n'est pas répliquer." |
| 2:25-2:45 | `docs/chaos_log.txt`, résumé | "Mesuré : 12 sur 12, puis 0 sur 12, puis 12 sur 12 après redémarrage." |

Après `docker start`, attendre environ 15 secondes avant de relancer la recherche (couper au montage).
Enregistrer le fichier sous `docs/demo_secours.mp4` (vérifier sa taille avant de le versionner : GitHub refuse
les fichiers de plus de 100 Mo).
