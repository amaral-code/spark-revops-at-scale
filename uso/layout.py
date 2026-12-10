"""python -m uso.layout --escala 3: regrava os eventos brutos particionados por mês e por dia (ADR 4)."""
import argparse
import json
import shutil
import time

from pyspark.sql import functions as F

from uso.base import DADOS
from uso.features_spark import sessao


def contar(pasta):
    arqs = list(pasta.rglob("*.parquet"))
    return {"arquivos": len(arqs), "bytes": sum(a.stat().st_size for a in arqs),
            "pastas": len({a.parent for a in arqs})}


def regravar(escala: float) -> dict:
    spark = sessao()
    bruto = DADOS / f"bruto_e{escala:g}"
    ev = spark.read.parquet(str(bruto))
    r = {"bruto": contar(bruto)}
    for nome, coluna in (("mes", F.date_format("ts", "yyyy-MM")), ("dia", F.to_date("ts"))):
        destino = DADOS / f"{nome}_e{escala:g}"
        shutil.rmtree(destino, ignore_errors=True)
        inicio = time.perf_counter()
        # um arquivo por partição: sem isso, cada tarefa grava um pedaço de cada mês/dia que tocar
        (ev.withColumn(nome, coluna).repartition(nome).sortWithinPartitions("conta_id", "ts")
           .write.partitionBy(nome).parquet(str(destino)))
        r[nome] = contar(destino) | {"segundos": round(time.perf_counter() - inicio, 1)}
    spark.stop()
    return r


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--escala", type=float, default=3)
    print(json.dumps(regravar(a.parse_args().escala)))
