"""pandas e Spark têm de dar a mesma tabela (ADR 8). Roda sobre eventos pequenos, gerados aqui."""
import numpy as np
import pandas as pd
import pytest

from uso import features_pandas as fp
from uso.base import FOTOS, ativos_na_foto


@pytest.fixture(scope="module")
def eventos():
    rng = np.random.default_rng(1)
    contas = ativos_na_foto()["conta_id"].drop_duplicates().sample(30, random_state=1).tolist()
    n = 60_000
    ts = pd.Timestamp("2023-01-01") + pd.to_timedelta(rng.integers(0, 1430 * 86400, n), unit="s")
    return pd.DataFrame({"conta_id": rng.choice(contas, n), "usuario": rng.integers(0, 15, n).astype("int32"),
                         "ts": ts.astype("datetime64[us]"), "tipo": rng.choice(["login", "ia", "painel"], n)})


@pytest.fixture(scope="module")
def spark():
    from uso.features_spark import sessao
    s = sessao(nucleos=2, memoria="1g")
    yield s
    s.stop()


def _ordenar(d):
    d = d.copy()
    d["foto"] = pd.to_datetime(d["foto"])
    return d.sort_values(["foto", "conta_id"]).reset_index(drop=True)


@pytest.mark.parametrize("preagregar", [True, False])
def test_pandas_e_spark_dao_a_mesma_tabela(eventos, spark, preagregar):
    from uso import features_spark as fs
    esperado = _ordenar(fp.features(eventos.astype({"conta_id": "category", "tipo": "category"})))
    obtido = _ordenar(fs.features(spark.createDataFrame(eventos), spark, preagregar=preagregar).toPandas())
    pd.testing.assert_frame_equal(esperado, obtido, check_dtype=False, check_exact=False, rtol=1e-12)
    assert len(esperado) == len(ativos_na_foto())


def test_evento_depois_da_foto_nao_entra(eventos):
    d = FOTOS[5]
    um = pd.DataFrame({"conta_id": ["X"], "usuario": [1], "ts": [d + pd.Timedelta(days=1, hours=1)], "tipo": ["login"]})
    base = fp.features(eventos.astype({"conta_id": "category", "tipo": "category"}))
    com = fp.features(pd.concat([eventos, um]).astype({"conta_id": "category", "tipo": "category"}))
    pd.testing.assert_frame_equal(base, com)


def test_pandas_em_blocos_da_o_mesmo_que_tudo_de_uma_vez(eventos, tmp_path):
    eventos.to_parquet(tmp_path / "ev.parquet", index=False)
    junto = fp.features(eventos.astype({"conta_id": "category", "tipo": "category"}))
    blocos, _ = fp.features_em_blocos(tmp_path)
    pd.testing.assert_frame_equal(_ordenar(junto), _ordenar(blocos))
