"""python -m uso.sinal: as features recuperam o sinal plantado? (medida 7; o sinal foi posto em docs/premissas.md)

Rótulo do projeto 15: cancelou nos 3 meses depois da foto. AUC de cada feature sozinha, pelo teste de Mann-Whitney.
"""
import json

import numpy as np
import pandas as pd

from uso.base import DADOS, RAIZ, vida

FEATURES = ["adesao_30", "tendencia", "dias_ativos_30", "usuarios_30", "eventos_30", "dias_sem_uso", "ia_30"]
# sentido em que a feature deveria apontar churn: menos uso -> mais risco (dias_sem_uso: mais -> mais risco)
SENTIDO = {f: -1 for f in FEATURES} | {"dias_sem_uso": 1}


def auc(x: np.ndarray, y: np.ndarray) -> float:
    ok = ~np.isnan(x)
    x, y = x[ok], y[ok]
    r = pd.Series(x).rank().to_numpy()
    n1, n0 = y.sum(), len(y) - y.sum()
    return float((r[y == 1].sum() - n1 * (n1 + 1) / 2) / (n1 * n0))


def rotular(f: pd.DataFrame) -> pd.DataFrame:
    v = vida().set_index("conta_id")["fim"]
    fim = f["conta_id"].map(v)
    foto = pd.to_datetime(f["foto"])
    return f.assign(cancelou=((fim > foto) & (fim <= foto + pd.offsets.MonthEnd(3))).astype(int))


def avaliar(f: pd.DataFrame) -> dict:
    f = rotular(f)
    y = f["cancelou"].to_numpy()
    linhas = {}
    for c in FEATURES:
        x = SENTIDO[c] * f[c].to_numpy(dtype=float)
        linhas[c] = {"auc": round(auc(x, y), 3), "mediana_cancelou": round(float(f.loc[y == 1, c].median()), 3),
                     "mediana_ficou": round(float(f.loc[y == 0, c].median()), 3), "nulos": int(f[c].isna().sum())}
    return {"linhas": len(f), "cancelamentos": int(y.sum()), "features": linhas}


if __name__ == "__main__":
    r = avaliar(pd.read_parquet(DADOS / "features_e1.parquet"))
    (RAIZ / "resultados" / "sinal.json").write_text(json.dumps(r, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(r, ensure_ascii=False))
