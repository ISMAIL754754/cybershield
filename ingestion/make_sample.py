"""Crée data/sample.csv : échantillon stratifié de CICIDS2017 pour CyberShield.

- BENIGN : plafonné à 100 000 lignes
- Chaque classe d'attaque : plafonnée à 30 000 lignes (les classes rares sont gardées en entier)
- Lignes mélangées (graine 42) pour que le flux ne soit pas trié par jour
"""
import pandas as pd

SRC = "data/combinenew.csv"
if not __import__("os").path.exists(SRC):
    SRC = "data_full/combinenew.csv"   # si le gros fichier a déjà été déplacé

CAP_BENIGN = 100_000
CAP_ATTACK = 30_000

df = pd.read_csv(SRC, encoding="latin1", low_memory=False)
df.columns = [c.strip() for c in df.columns]
lab = "Label"
df = df.dropna(subset=[lab])
df[lab] = df[lab].astype(str).str.strip()

print("=== Répartition d'origine ===")
print(df[lab].value_counts().to_string())

parts = []
for name, g in df.groupby(lab):
    cap = CAP_BENIGN if name == "BENIGN" else CAP_ATTACK
    parts.append(g.sample(min(len(g), cap), random_state=42))

out = pd.concat(parts).sample(frac=1, random_state=42)

print("\n=== Répartition de l'échantillon ===")
print(out[lab].value_counts().to_string())

out.to_csv("data/sample.csv", index=False)
print(f"\n{len(out)} lignes écrites dans data/sample.csv")