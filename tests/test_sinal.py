import numpy as np
import pandas as pd

from uso.sinal import auc, rotular


def test_auc_perfeita_e_sorteio():
    y = np.array([0, 0, 1, 1])
    assert auc(np.array([1.0, 2, 3, 4]), y) == 1.0
    assert auc(np.array([1.0, 1, 1, 1]), y) == 0.5


def test_rotulo_e_o_do_projeto_15():
    # ACC que cancelou: rótulo 1 só na foto cujos 3 meses seguintes contêm o fim
    from uso.base import vida
    v = vida().dropna(subset=["fim"]).iloc[0]
    fotos = pd.to_datetime(["2023-05-31", "2023-08-31", "2023-11-30", "2024-02-29", "2024-05-31", "2024-08-31", "2024-11-30",
                            "2025-02-28", "2025-05-31", "2025-08-31", "2025-11-30", "2026-02-28", "2026-05-31", "2026-08-31"])
    f = rotular(pd.DataFrame({"foto": fotos, "conta_id": v["conta_id"]}))
    assert f["cancelou"].sum() == 1
    d = f.loc[f["cancelou"] == 1, "foto"].iloc[0]
    assert d < v["fim"] <= d + pd.offsets.MonthEnd(3)
