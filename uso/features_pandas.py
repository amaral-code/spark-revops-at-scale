"""As mesmas features de features_spark.py, em pandas idiomático (sem laço em Python por linha)."""
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

from uso.base import CURTA, FOTOS, JANELA, ativos_na_foto, calendario, contas
from uso.features_spark import COLUNAS


def ler(caminho: Path) -> pd.DataFrame:
    ini, fim = (FOTOS[0] - pd.Timedelta(days=JANELA - 1)), FOTOS[-1] + pd.Timedelta(days=1)
    d = ds.dataset(caminho, format="parquet", partitioning="hive")
    f = (ds.field("ts") >= ini.to_datetime64()) & (ds.field("ts") < fim.to_datetime64())
    t = d.to_table(columns=["conta_id", "usuario", "ts", "tipo"], filter=f)
    return t.to_pandas(strings_to_categorical=True)  # conta e tipo viram categoria: 1 byte por linha, e não um objeto


def features(ev: pd.DataFrame, fotos: list | None = None) -> pd.DataFrame:
    cal = calendario()
    if fotos is not None:
        cal = cal[cal["foto"].isin(fotos)]
    ev = ev.assign(dia=ev["ts"].dt.normalize(), ia=(ev["tipo"] == "ia").astype("int32"))
    ev = ev.merge(cal, on="dia")  # só os dias de alguma janela ficam
    ud = (ev.groupby(["foto", "conta_id", "usuario", "dia"], observed=True)
            .agg(n=("ia", "size"), ia=("ia", "sum")).reset_index())
    ud["curto"] = ud["dia"] >= ud["foto"] - pd.Timedelta(days=CURTA - 1)
    chave = ["foto", "conta_id"]
    g = ud.groupby(chave, observed=True)
    out = pd.DataFrame({"eventos_90": g["n"].sum(), "usuarios_90": g["usuario"].nunique(), "ultimo_dia": g["dia"].max()})
    c = ud[ud["curto"]].groupby(chave, observed=True)
    out = out.join(pd.DataFrame({"eventos_30": c["n"].sum(), "dias_ativos_30": c["dia"].nunique(),
                                 "usuarios_30": c["usuario"].nunique(), "ia_30": c["ia"].sum()}))
    out = out.reset_index()
    out["conta_id"] = out["conta_id"].astype(str)
    ativos = ativos_na_foto() if fotos is None else ativos_na_foto().query("foto in @fotos")
    j = ativos.merge(out, on=chave, how="left").merge(contas(), on="conta_id")
    for col in ("eventos_30", "eventos_90", "dias_ativos_30", "usuarios_30", "usuarios_90", "ia_30"):
        j[col] = j[col].fillna(0).astype("int64")
    antes = j["eventos_90"] - j["eventos_30"]
    j["adesao_30"] = j["usuarios_30"] / j["licencas"]
    j["tendencia"] = np.where(antes > 0, j["eventos_30"] / (antes / 2).where(antes > 0, 1), np.nan)
    j["dias_sem_uso"] = (j["foto"] - j["ultimo_dia"]).dt.days.fillna(JANELA).astype("int64")
    return j[COLUNAS]


def features_em_blocos(caminho: Path) -> tuple[pd.DataFrame, int]:
    """O particionamento feito à mão: uma foto por vez, lendo só a janela dela. As janelas não se sobrepõem."""
    partes, linhas = [], 0
    for d in FOTOS:
        ini, fim = d - pd.Timedelta(days=JANELA - 1), d + pd.Timedelta(days=1)
        t = ds.dataset(caminho, format="parquet", partitioning="hive").to_table(
            columns=["conta_id", "usuario", "ts", "tipo"],
            filter=(ds.field("ts") >= ini.to_datetime64()) & (ds.field("ts") < fim.to_datetime64()))
        ev = t.to_pandas(strings_to_categorical=True)
        linhas += len(ev)
        partes.append(features(ev, fotos=[d]))
        del ev, t
    return pd.concat(partes, ignore_index=True), linhas
