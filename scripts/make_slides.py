"""Génère docs/soutenance_slides.pptx (tâche S2-11 : 7 diapositives pour 8 minutes).

QUOI      : le texte et les chiffres des diapositives sont écrits ici, puis mis en page en PPTX.
POUR QUOI : régénérer le support après les jugements (cases "[à mesurer]").
POURQUOI  : python-pptx produit un fichier modifiable dans PowerPoint.
Usage     : pip install python-pptx ; python scripts/make_slides.py
"""
from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.util import Inches, Pt

INK, PAPER, ACCENT = RGBColor(0x16, 0x26, 0x3A), RGBColor(0xF7, 0xF8, 0xF6), RGBColor(0xA8, 0x46, 0x1B)
OUT = Path(__file__).resolve().parents[1] / "docs" / "soutenance_slides.pptx"

SLIDES = [
    {"title": "Architecture", "lead": "Le calcul lourd se fait hors ligne ; seul le service répond pendant une recherche.",
     "table": [["Brique", "Composition", "Rôle"],
               ["HDFS", "1 namenode, 3 datanodes, réplication 2", "Stockage distribué"],
               ["Spark", "1 master, 2 workers", "Nettoyage, TF-IDF, index"],
               ["MongoDB", "2 shards, config, mongos", "Notices et index"],
               ["API et web", "FastAPI et page HTML", "Recherche hors ligne"]],
     "notes": "Environ 1 minute. Suivre le trajet de la donnée. Onze conteneurs, un seul script."},
    {"title": "Données et pipeline Spark", "lead": "Corpus arXiv officiel (CC0), figé et vérifié par SHA-256.",
     "bullets": ["Nettoyage : doublons, formules LaTeX, espaces ; Parquet partitionné par année",
                 "Index inversé TF-IDF : 74 439 termes",
                 "Tokenizer partagé : 2 000 notices identiques sur 2 000 entre Spark et Python",
                 "Comptage 2024 : JSON 2,19 s, Parquet 1,09 s (médiane de 3 sur Parquet : 0,375 s)",
                 "Relance complète : 46 844 notices et 74 439 termes avant et après"],
     "notes": "Environ 1 minute 30. Les durées viennent d'un seul ordinateur."},
    {"title": "MongoDB shardé", "lead": "La clé prévue répartissait mal les données ; la mesure nous a fait la changer.",
     "table": [["Clé de sharding", "Plus grand shard", "Plus petit shard"],
               ["Catégorie hachée + identifiant", "93,4 %", "6,6 %"],
               ["Identifiant haché (retenue)", "50,25 %", "49,74 %"]],
     "bullets": ["Index année + catégorie : 14 999 documents examinés, contre 46 844 sans index",
                 "Index texte : titre poids 3, résumé poids 1", "Chargement par upsert : relançable sans doublons"],
     "notes": "Environ 1 minute 30. La plupart des notices sont en cs.CL : même valeur de hachage."},
    {"title": "Deux moteurs comparés", "lead": "200 requêtes par mode, un seul client, sur un seul ordinateur.",
     "table": [["Mesure", "Index texte MongoDB", "TF-IDF Spark"],
               ["Latence p50", "73,7 ms", "30,4 ms"], ["Latence p95", "207,3 ms", "122,3 ms"],
               ["Latence p99", "231,4 ms", "159,2 ms"], ["Requêtes par seconde", "10,8", "21,7"],
               ["Precision@5 (8 requêtes test)", "[à mesurer]", "[à mesurer]"]],
     "bullets": ["Les deux moteurs sont lexicaux : ils ignorent les synonymes"],
     "notes": "Environ 1 minute 30 avec la démonstration web. Remplir la Precision@5 après les jugements."},
    {"title": "Panne d'un shard", "lead": "Nous arrêtons un shard pendant que les requêtes continuent.",
     "table": [["Phase", "Recherches texte", "Lectures par clé"], ["Avant", "12 / 12", "40 / 40"],
               ["Pendant la panne", "0 / 12", "23 / 40"], ["Après redémarrage", "12 / 12", "40 / 40"]],
     "bullets": ["Répartir n'est pas répliquer : la haute disponibilité demande plusieurs membres par replica set"],
     "notes": "Environ 1 minute 30. docker stop mongo-shard01, une recherche, puis docker start mongo-shard01."},
    {"title": "Bilan et équipe", "lead": "Le V le plus contraignant est la variété : du texte scientifique libre.",
     "bullets": ["Fadil : HDFS, ETL, Parquet, TF-IDF, mesures Spark",
                 "Sohaib : cluster, sharding, index inversé, test de panne",
                 "Amine : API, requêtes d'évaluation, architecture",
                 "Suites : répliquer les shards, gérer les synonymes, chargement continu"],
     "notes": "Environ 30 secondes puis questions. Ajuster les contributions si besoin."},
]


def text_box(slide, top, height, lines, size, color=INK, bold=False):
    frame = slide.shapes.add_textbox(Inches(0.8), Inches(top), Inches(11.7), Inches(height)).text_frame
    frame.word_wrap = True
    for i, line in enumerate(lines):
        paragraph = frame.paragraphs[0] if i == 0 else frame.add_paragraph()
        paragraph.text = line
        paragraph.space_after = Pt(8)
        paragraph.font.size, paragraph.font.bold, paragraph.font.color.rgb = Pt(size), bold, color


def new_slide(deck, background):
    slide = deck.slides.add_slide(deck.slide_layouts[6])  # gabarit vide
    slide.background.fill.solid()
    slide.background.fill.fore_color.rgb = background
    return slide


def main():
    deck = Presentation()
    deck.slide_width, deck.slide_height = Inches(13.333), Inches(7.5)
    cover = new_slide(deck, INK)
    text_box(cover, 1.4, 0.5, ["Big Data et NoSQL · ISMAGI CI3 · Sujet 08"], 20, PAPER)
    text_box(cover, 2.1, 2.2, ["Un moteur de recherche d'articles scientifiques"], 48, PAPER, True)
    text_box(cover, 4.6, 1.2, ["46 844 articles arXiv (cs.CL), janvier 2023 à juin 2025",
                               "Fadil · Sohaib Arbi Bakcha · Amine Taji"], 22, PAPER)
    cover.notes_slide.notes_text_frame.text = "Environ 40 secondes : l'équipe et le besoin."
    for content in SLIDES:
        slide = new_slide(deck, PAPER)
        text_box(slide, 0.5, 0.9, [content["title"]], 36, INK, True)
        text_box(slide, 1.5, 0.6, [content["lead"]], 20, ACCENT)
        top = 2.4
        if "table" in content:
            rows = content["table"]
            table = slide.shapes.add_table(len(rows), len(rows[0]), Inches(0.8), Inches(top),
                                           Inches(11.7), Inches(0.45 * len(rows))).table
            for r, row in enumerate(rows):
                for c, value in enumerate(row):
                    table.cell(r, c).text = value
                    table.cell(r, c).text_frame.paragraphs[0].font.size = Pt(18)
            top += 0.45 * len(rows) + 0.35
        if "bullets" in content:
            text_box(slide, top, 7.0 - top, ["• " + b for b in content["bullets"]], 20)
        slide.notes_slide.notes_text_frame.text = content["notes"]
    deck.save(OUT)
    print(f"{len(deck.slides)} diapositives -> {OUT}")


if __name__ == "__main__":
    main()
