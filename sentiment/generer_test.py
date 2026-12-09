import json
import os
import time

import pandas as pd

df = pd.read_csv("sentiment140_10000.csv", encoding="latin-1", header=None,
                 names=["label", "id", "date", "query", "user", "text"])

os.makedirs("data_test", exist_ok=True)
TAILLE, PAUSE, TOTAL = 50, 5, 1000

for i in range(0, TOTAL, TAILLE):
    tmp = f"data_test/.tmp_{i}.json"
    with open(tmp, "w", encoding="utf-8") as f:
        for _, r in df.iloc[i:i + TAILLE].iterrows():
            f.write(json.dumps({"id": str(r.id), "timestamp": r.date, "user": r.user,
                                "text": r.text, "label": int(r.label)},
                               ensure_ascii=False) + "\n")
    os.replace(tmp, f"data_test/lot_{i:05d}.json")   # le fichier apparait d'un coup
    print(f"lot {i // TAILLE + 1} ecrit")
    time.sleep(PAUSE)