"""Graphiques de présentation du projet (README et portfolio).

Lit le jeu brut, le jeu gold et le rapport d'anomalies, puis écrit trois
images claires dans docs/img/ à la racine du dépôt.

Lancer depuis anidata-lab/ :  python notebooks/graphiques_readme.py
"""
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
LAB = os.path.abspath(os.path.join(HERE, ".."))
OUT = os.path.abspath(os.path.join(LAB, "..", "docs", "img"))
os.makedirs(OUT, exist_ok=True)

INK = "#24163A"
MUTED = "#6B5F7A"
PINK = "#E8457A"
SUN = "#FFB547"
BLUE = "#1E5BD8"
GRID = "#EDE6F2"

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 12,
    "axes.edgecolor": GRID,
    "axes.labelcolor": MUTED,
    "axes.titlesize": 16,
    "axes.titleweight": "bold",
    "axes.titlecolor": INK,
    "axes.titlelocation": "left",
    "axes.titlepad": 14,
    "xtick.color": MUTED,
    "ytick.color": INK,
    "figure.facecolor": "white",
    "axes.facecolor": "white",
    "savefig.dpi": 160,
    "savefig.bbox": "tight",
})


def clean_axes(ax):
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.grid(axis="x", color=GRID, linewidth=1)
    ax.set_axisbelow(True)


raw = pd.read_csv(os.path.join(LAB, "data", "raw", "anime.csv"))
gold = pd.read_csv(os.path.join(LAB, "output", "anime_gold.csv"))
with open(os.path.join(LAB, "output", "rapport_anomalies.json"), encoding="utf-8") as f:
    anomalies = json.load(f)

# --- 1. Les NaN déguisés trouvés par l'audit -------------------------------
nan_like = ["Unknown", "unknown", "UNKNOWN", "N/A", "n/a", "NA", "None", "none", "-", ".", "", " "]
counts = {}
for col in raw.columns:
    n = raw[col].astype(str).isin(nan_like).sum()
    if col == "Score":
        n += (pd.to_numeric(raw[col], errors="coerce") == 0).sum()
    if n:
        counts[col] = int(n)
top = pd.Series(counts).sort_values().tail(10)
total_hidden = int(sum(counts.values()))

fig, ax = plt.subplots(figsize=(9, 5.2))
ax.barh(top.index, top.values, color=SUN, height=0.62)
for y, v in enumerate(top.values):
    ax.text(v + top.max() * 0.01, y, f"{v:,}".replace(",", " "), va="center", color=INK, fontsize=11)
ax.set_title(f"{total_hidden:,} valeurs manquantes déguisées".replace(",", " "))
ax.set_xlabel("« Unknown », « N/A », score à 0… repérés par l'audit (10 colonnes les plus touchées)")
clean_axes(ax)
fig.savefig(os.path.join(OUT, "anidata-nan-deguises.png"))
plt.close(fig)

# --- 2. Ce que le jeu gold permet de lire ------------------------------------
# Les variables dérivées (decade, studio_tier...) servent directement l'analyse.
by_decade = gold[gold["decade"] >= 1960].groupby("decade")["score"].agg(["mean", "count"])
fig, ax = plt.subplots(figsize=(9, 4.6))
x = by_decade.index.astype(int)
ax.fill_between(x, by_decade["mean"], by_decade["mean"].min() - 0.15, color=PINK, alpha=0.12)
ax.plot(x, by_decade["mean"], color=PINK, linewidth=2.5, marker="o", markersize=7)
for xi, (m, n) in zip(x, by_decade.values):
    ax.text(xi, m + 0.05, f"{m:.2f}", ha="center", color=INK, fontsize=11)
    ax.text(xi, by_decade["mean"].min() - 0.11, f"{int(n):,} titres".replace(",", " "),
            ha="center", color=MUTED, fontsize=9)
ax.set_xticks(x)
ax.set_xticklabels([f"{d}s" for d in x])
ax.set_ylim(by_decade["mean"].min() - 0.15, by_decade["mean"].max() + 0.2)
ax.set_yticks([])
for side in ("top", "right", "left"):
    ax.spines[side].set_visible(False)
ax.set_title("Score moyen par décennie, sur le jeu nettoyé")
fig.savefig(os.path.join(OUT, "anidata-scores.png"))
plt.close(fig)

# --- 3. Les anomalies détectées par le DAG ----------------------------------
labels = {
    "MEMBRES_FANTOMES": "Membres « fantômes »",
    "SCORE_OUTLIER_STAT": "Score statistiquement extrême",
    "ENGAGEMENT_INCOHERENT": "Abandon et score qui se contredisent",
    "POPULARITE_SUSPECT": "Popularité suspecte",
    "ENGAGEMENT_EXCESSIF": "Engagement excessif",
    "SPAM_PROLIFIQUE": "Avis : compte trop prolifique",
    "SPAM_NOTE_UNIFORME": "Avis : toujours la même note",
    "SPAM_NOTES_EXTREMES": "Avis : notes extrêmes",
}
par_type = pd.Series(anomalies["resume"]["par_type"]).rename(index=labels).sort_values()
fig, ax = plt.subplots(figsize=(9, 4.8))
colors = [BLUE if v > 1000 else PINK if v > 10 else SUN for v in par_type.values]
ax.barh(par_type.index, par_type.values, color=colors, height=0.62)
ax.set_xscale("log")
ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:,.0f}".replace(",", " ")))
ax.xaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
for y, v in enumerate(par_type.values):
    ax.text(v * 1.12, y, f"{v:,}".replace(",", " "), va="center", color=INK, fontsize=11)
sev = anomalies["resume"]["par_severite"]
ax.set_title(f"{anomalies['resume']['total_anomalies']:,} anomalies signalées automatiquement".replace(",", " "))
ax.set_xlabel(f"Échelle logarithmique. Gravité : {sev.get('CRITIQUE', 0)} critique, "
              f"{sev.get('AVERTISSEMENT', 0)} avertissements, "
              + f"{sev.get('INFO', 0):,} informations".replace(",", " "))
clean_axes(ax)
fig.savefig(os.path.join(OUT, "anidata-anomalies.png"))
plt.close(fig)

print("Graphiques écrits dans", OUT)
