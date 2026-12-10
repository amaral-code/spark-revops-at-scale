"""Uma medida, num processo novo: python -m uso.rodar '{"motor": "spark", "escala": 1, ...}'. Imprime uma linha JSON."""
import json
import sys
import time
import urllib.request

from uso.base import DADOS


def _api(caminho: str):
    with urllib.request.urlopen(f"http://localhost:4040/api/v1/{caminho}", timeout=30) as r:
        return json.load(r)


def metricas_spark() -> dict:
    app = _api("applications")[0]["id"]
    estagios = _api(f"applications/{app}/stages")
    pesado = max(estagios, key=lambda s: s["executorRunTime"])
    q = _api(f"applications/{app}/stages/{pesado['stageId']}/{pesado['attemptId']}/taskSummary?quantiles=0.5,1.0")
    arquivos = bytes_lidos = 0
    for consulta in _api(f"applications/{app}/sql?details=true&planDescription=false"):
        for no in consulta.get("nodes", []):
            if no["nodeName"].startswith("Scan parquet"):
                m = {x["name"]: x["value"] for x in no["metrics"]}
                arquivos += int(m.get("number of files read", "0").replace(",", ""))
                bytes_lidos += _bytes(m.get("size of files read", "0"))
    return {"arquivos_lidos": arquivos, "bytes_lidos": bytes_lidos,
            "shuffle_bytes": sum(s["shuffleWriteBytes"] for s in estagios), "estagios": len(estagios),
            "estagio_pesado_tarefas": pesado["numTasks"], "tarefa_mediana_s": q["executorRunTime"][0] / 1000,
            "tarefa_max_s": q["executorRunTime"][1] / 1000}


def _bytes(texto: str) -> int:
    texto = texto.split("\n")[0].replace(",", "")
    if "total" in texto:
        texto = texto.split("(")[1].split(",")[0].replace("total", "").strip() if "(" in texto else texto
    num, *unid = texto.split()
    mult = {"B": 1, "KiB": 1024, "MiB": 1024**2, "GiB": 1024**3, "TiB": 1024**4}
    return int(float(num) * mult.get(unid[0] if unid else "B", 1))


def rodar(c: dict) -> dict:
    entrada = DADOS / f"{c.get('layout', 'bruto')}_e{c['escala']:g}"
    inicio = time.perf_counter()
    if c["motor"] == "pandas_blocos":
        from uso import features_pandas as fp
        out, n = fp.features_em_blocos(entrada)
        r = {"linhas_entrada": n}
    elif c["motor"] == "pandas":
        from uso import features_pandas as fp
        ev = fp.ler(entrada)
        lido = time.perf_counter()
        out = fp.features(ev)
        r = {"linhas_entrada": len(ev), "segundos_leitura": round(lido - inicio, 2)}
    else:
        from uso import features_spark as fs
        conf = c.get("conf", {})
        spark = fs.sessao(**conf)
        sessao_s = time.perf_counter() - inicio
        ev = spark.read.parquet(str(entrada))
        out = fs.features(ev, spark, preagregar=c.get("preagregar", True), broadcast=c.get("broadcast", True),
                          fotos=c.get("fotos"), podar=c.get("podar", False))
        out = out.toPandas()
        r = metricas_spark() | {"segundos_sessao": round(sessao_s, 2)}
    r |= {"segundos": round(time.perf_counter() - inicio, 2), "linhas_saida": len(out)}
    if c.get("salvar"):
        out.to_parquet(DADOS / c["salvar"], index=False)
    return r


if __name__ == "__main__":
    print("RESULTADO " + json.dumps(rodar(json.loads(sys.argv[1]))), flush=True)
