"""Tabelas pequenas, fotos e calendário: o que pandas e Spark usam igual."""
from pathlib import Path

import numpy as np
import pandas as pd

RAIZ = Path(__file__).resolve().parent.parent
ENTRADA = RAIZ / "entrada"
DADOS = Path("/dados") if Path("/dados").exists() else RAIZ / "dados"

# as mesmas fotos do projeto 15 (churn-prediction/churn/dados.py)
FOTOS = list(pd.date_range("2023-05-31", "2026-11-30", freq="3ME"))
JANELA = 90  # dias que a foto enxerga, contando o próprio dia
CURTA = 30
FIM = pd.Timestamp("2026-11-30")

TIPOS_BASE = ["login", "pipeline", "oportunidade", "relatorio", "painel", "exportacao"]
TIPOS_ADDON = {"PRD-000004": "analytics", "PRD-000005": "ia", "PRD-000006": "automacao", "PRD-000007": "api"}


def contas() -> pd.DataFrame:
    a = pd.read_csv(ENTRADA / "accounts.csv", usecols=["account_id", "employees"])
    a["licencas"] = np.maximum(2, np.round(a["employees"] * 0.25)).astype(int)
    return a.rename(columns={"account_id": "conta_id"})[["conta_id", "licencas"]]


def assinaturas() -> pd.DataFrame:
    s = pd.read_csv(ENTRADA / "subscriptions.csv", parse_dates=["start_date", "end_date"])
    return s.rename(columns={"account_id": "conta_id"})


def vida() -> pd.DataFrame:
    """Uma linha por conta cliente: começo e, se cancelou tudo, o fim (regra do projeto 15)."""
    s = assinaturas()
    g = s.groupby("conta_id")
    v = pd.DataFrame({"inicio": g["start_date"].min(), "fim": g["end_date"].max()})
    v.loc[g["end_date"].apply(lambda x: x.isna().any()), "fim"] = pd.NaT  # alguma ainda ativa
    return v.reset_index()


def ativos_na_foto() -> pd.DataFrame:
    """(foto, conta_id) de quem era cliente em cada foto: começou até o dia e não tinha terminado."""
    v = vida()
    linhas = [v.loc[(v["inicio"] <= d) & ~(v["fim"] <= d), ["conta_id"]].assign(foto=d) for d in FOTOS]
    return pd.concat(linhas, ignore_index=True)[["foto", "conta_id"]]


def calendario() -> pd.DataFrame:
    """Cada dia que cai na janela de alguma foto -> a foto. As janelas não se sobrepõem (90 dias, trimestres de 90 a 92)."""
    linhas = [pd.DataFrame({"dia": pd.date_range(d - pd.Timedelta(days=JANELA - 1), d), "foto": d}) for d in FOTOS]
    c = pd.concat(linhas, ignore_index=True)
    assert c["dia"].is_unique, "janelas de fotos se sobrepõem"
    return c
