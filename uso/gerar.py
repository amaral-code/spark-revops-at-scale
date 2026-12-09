"""python -m uso.gerar --escala 1: eventos de uso, conta por conta, em Parquet (docs/premissas.md).

Escala < 1 usa só uma fração das contas (sorteada uma vez); escala > 1 multiplica os eventos por usuário ativo.
"""
import argparse
import json
import time

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from uso.base import DADOS, FIM, TIPOS_ADDON, TIPOS_BASE, assinaturas, contas, vida

SEED = 28
ALVO_ESCALA_1 = 40_000_000
FIM_DE_SEMANA = 0.12
QUEDA_DIAS, QUEDA_PISO, FALSO_ALARME = 120, 0.35, 0.20
LINHAS_POR_ARQUIVO = 4_000_000
ESQUEMA = pa.schema([("evento_id", pa.int64()), ("conta_id", pa.string()), ("usuario", pa.int32()),
                     ("ts", pa.timestamp("us")), ("tipo", pa.string()), ("duracao_s", pa.int32())])


def planos(rng: np.random.Generator) -> pd.DataFrame:
    """Sorteios fixos por conta: adesão, queda de churn ou falso alarme. Não dependem da escala."""
    v = vida().merge(contas(), on="conta_id")
    v["adesao"] = rng.beta(4, 3, len(v))
    v["cancelou"] = v["fim"].notna()
    v["falso"] = ~v["cancelou"] & (rng.random(len(v)) < FALSO_ALARME)
    ultimo = v["fim"].fillna(FIM + pd.Timedelta(days=1))
    dias = (ultimo - v["inicio"]).dt.days.clip(lower=1)
    v["queda_em"] = v["inicio"] + pd.to_timedelta((rng.random(len(v)) * dias).astype(int), unit="D")
    v["ordem"] = rng.permutation(len(v))  # escala < 1 pega as primeiras desta ordem
    return v.sort_values("conta_id").reset_index(drop=True)


def fator_do_dia(dias: pd.DatetimeIndex, p) -> np.ndarray:
    f = np.where(dias.dayofweek >= 5, FIM_DE_SEMANA, 1.0)
    if p.cancelou:
        faltam = (p.fim - dias).days.to_numpy()
        f = f * np.where(faltam <= QUEDA_DIAS, QUEDA_PISO + (1 - QUEDA_PISO) * faltam / QUEDA_DIAS, 1.0)
    elif p.falso:
        dentro = (dias - p.queda_em).days.to_numpy()
        na_queda = (dentro >= 0) & (dentro < QUEDA_DIAS)
        f = f * np.where(na_queda, 1 - (1 - QUEDA_PISO) * dentro / QUEDA_DIAS, 1.0)
    return f


def dias_ativos(p) -> pd.DatetimeIndex:
    ate = p.fim - pd.Timedelta(days=1) if p.cancelou else FIM
    return pd.date_range(p.inicio, ate)


def media_por_usuario(pl: pd.DataFrame) -> float:
    """Média de eventos por usuário ativo que dá ALVO_ESCALA_1 eventos esperados com todas as contas."""
    esperado = sum(p.licencas * p.adesao * fator_do_dia(dias_ativos(p), p).sum() for p in pl.itertuples())
    return ALVO_ESCALA_1 / esperado


def addons(s: pd.DataFrame) -> dict[str, list[str]]:
    a = s[s["product_id"].isin(TIPOS_ADDON)]
    return a.groupby("conta_id")["product_id"].apply(lambda x: sorted({TIPOS_ADDON[i] for i in x})).to_dict()


def eventos_da_conta(p, lam: float, extras: list[str], rng: np.random.Generator) -> pd.DataFrame | None:
    dias = dias_ativos(p)
    if len(dias) == 0:
        return None
    pu = rng.beta(10 * p.adesao, 10 * (1 - p.adesao), p.licencas)  # cada usuário com a sua frequência
    ativo = rng.random((len(dias), p.licencas)) < np.clip(fator_do_dia(dias, p)[:, None] * pu[None, :], 0, 1)
    di, us = np.nonzero(ativo)
    n = rng.poisson(lam, len(di))
    di, us = np.repeat(di, n), np.repeat(us, n)
    if len(di) == 0:
        return None
    tipos = np.array(TIPOS_BASE + extras)
    pesos = np.r_[np.array([3, 4, 2, 2, 2, 1], float), np.full(len(extras), 1.5)]
    segundos = (8 * 3600 + rng.gamma(4, 2.5 * 3600 / 4, len(di))).clip(0, 86399).astype("int64")
    ts = dias.values.astype("datetime64[us]")[di] + segundos.astype("timedelta64[s]")
    ordem = np.argsort(ts, kind="stable")
    return pd.DataFrame({"conta_id": p.conta_id, "usuario": us.astype("int32")[ordem], "ts": ts[ordem],
                         "tipo": tipos[rng.choice(len(tipos), len(di), p=pesos / pesos.sum())][ordem],
                         "duracao_s": rng.lognormal(3.5, 1.0, len(di)).astype("int32")[ordem]})


def gerar(escala: float) -> dict:
    inicio = time.perf_counter()
    rng = np.random.default_rng(SEED)
    pl = planos(rng)
    lam = media_por_usuario(pl) * max(escala, 1.0)
    if escala < 1:
        pl = pl[pl["ordem"] < round(len(pl) * escala)]
    extras = addons(assinaturas())
    destino = DADOS / f"bruto_e{escala:g}"
    destino.mkdir(parents=True, exist_ok=True)
    for f in destino.glob("*.parquet"):
        f.unlink()
    buffer, linhas, arquivos, proximo_id = [], 0, 0, 0
    contas_rng = np.random.default_rng([SEED, 1])

    def descarregar():
        nonlocal buffer, linhas, arquivos, proximo_id
        df = pd.concat(buffer, ignore_index=True)
        df.insert(0, "evento_id", np.arange(proximo_id, proximo_id + len(df), dtype="int64"))
        pq.write_table(pa.Table.from_pandas(df, schema=ESQUEMA, preserve_index=False), destino / f"parte-{arquivos:04d}.parquet",
                       row_group_size=1_000_000)
        proximo_id += len(df)
        buffer, linhas, arquivos = [], 0, arquivos + 1

    for p in pl.itertuples():
        df = eventos_da_conta(p, lam, extras.get(p.conta_id, []), contas_rng)
        if df is not None:
            buffer.append(df)
            linhas += len(df)
        if linhas >= LINHAS_POR_ARQUIVO:
            descarregar()
    if buffer:
        descarregar()
    r = {"escala": escala, "contas": len(pl), "eventos": proximo_id, "arquivos": arquivos, "media_por_usuario": round(lam, 3),
         "bytes": sum(f.stat().st_size for f in destino.glob("*.parquet")), "segundos": round(time.perf_counter() - inicio, 1)}
    (destino / "_resumo.json").write_text(json.dumps(r))
    return r


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--escala", type=float, default=1.0)
    print(json.dumps(gerar(a.parse_args().escala)))
