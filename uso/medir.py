"""python -m uso.medir [grupo...]: roda cada medida 3 vezes, num processo novo, e grava a mediana em resultados/.

Memória: pico do RSS do processo e dos filhos (a JVM do Spark incluída), lido a cada 0,2 s.
"""
import json
import statistics
import subprocess
import sys
import time

import psutil

from uso.base import RAIZ

RESULTADOS = RAIZ / "resultados"
REPETICOES = 3

GRUPOS = {
    "motores": [{"motor": m, "escala": e, "layout": "bruto"} for e in (0.025, 0.25, 1, 3) for m in ("pandas", "spark")],
    "pandas_blocos": [{"motor": "pandas_blocos", "escala": e, "layout": "bruto"} for e in (0.25, 1, 3)],
    "layout": [{"motor": "spark", "escala": 3, "layout": la} for la in ("bruto", "mes", "dia")],
    # o trabalho de produção: só a foto nova (2026-11-30), lendo o mínimo
    "incremental": [{"motor": "spark", "escala": 3, "layout": la, "podar": po, "fotos": ["2026-11-30"]}
                    for la, po in (("bruto", False), ("mes", False), ("mes", True), ("dia", True))],
    "juncao": [{"motor": "spark", "escala": 3, "layout": "mes", "broadcast": b,
                "conf": {} if b else {"spark_sql_autoBroadcastJoinThreshold": "-1"}} for b in (True, False)],
    "preagregar": [{"motor": "spark", "escala": 3, "layout": "mes", "preagregar": p,
                    "conf": {"spark_sql_adaptive_enabled": str(a).lower()}} for p in (True, False) for a in (True, False)],
    "particoes": [{"motor": "spark", "escala": 3, "layout": "mes",
                   "conf": {"spark_sql_shuffle_partitions": str(n), "spark_sql_adaptive_enabled": "false"}} for n in (200, 64, 16, 8)],
}


def uma(config: dict) -> dict:
    proc = psutil.Popen([sys.executable, "-m", "uso.rodar", json.dumps(config)], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    pico = 0
    while proc.poll() is None:
        try:
            pico = max(pico, sum(p.memory_info().rss for p in [proc, *proc.children(recursive=True)]))
        except psutil.NoSuchProcess:
            pass
        time.sleep(0.2)
    linhas = [x for x in proc.stdout.read().splitlines() if x.startswith("RESULTADO ")]
    if proc.returncode != 0 or not linhas:
        return {"falhou": True, "codigo": proc.returncode, "pico_gb": round(pico / 1024**3, 2)}
    return json.loads(linhas[0][10:]) | {"pico_gb": round(pico / 1024**3, 2)}


def mediana(rodadas: list[dict]) -> dict:
    ok = [r for r in rodadas if not r.get("falhou")]
    if not ok:
        return {"falhou": True, "rodadas": rodadas}
    m = {k: statistics.median(r[k] for r in ok) for k in ok[0] if isinstance(ok[0][k], int | float)}
    m["tempos"] = [r["segundos"] for r in ok]
    m["falhas"] = len(rodadas) - len(ok)
    return m


def medir(grupo: str) -> list[dict]:
    saida = []
    for c in GRUPOS[grupo]:
        rodadas = []
        for _ in range(REPETICOES):
            rodadas.append(uma(c))
            print(grupo, json.dumps(c), json.dumps(rodadas[-1]), flush=True)
            if rodadas[-1].get("falhou"):
                break  # sem memória não melhora na segunda vez
        saida.append({"config": c, **mediana(rodadas)})
        RESULTADOS.mkdir(exist_ok=True)
        (RESULTADOS / f"{grupo}.json").write_text(json.dumps(saida, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return saida


if __name__ == "__main__":
    for g in sys.argv[1:] or GRUPOS:
        medir(g)
