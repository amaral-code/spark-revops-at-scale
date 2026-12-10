"""Features de uso por (foto, conta) em PySpark. Mesma saída de features_pandas.py (testado)."""
import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from uso.base import CURTA, FOTOS, JANELA, ativos_na_foto, calendario, contas

COLUNAS = ["foto", "conta_id", "licencas", "eventos_30", "eventos_90", "dias_ativos_30", "usuarios_30", "usuarios_90",
           "adesao_30", "tendencia", "dias_sem_uso", "ia_30"]


def sessao(nucleos: int = 8, memoria: str = "5g", **conf) -> SparkSession:
    b = (SparkSession.builder.master(f"local[{nucleos}]").appName("novatech-uso")
         .config("spark.driver.memory", memoria).config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false").config("spark.sql.shuffle.partitions", "200"))
    for k, v in conf.items():
        b = b.config(k.replace("_", "."), v)
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    return s


def pequenas(spark: SparkSession) -> tuple[DataFrame, DataFrame, DataFrame]:
    cal = spark.createDataFrame(calendario().assign(dia=lambda d: d["dia"].dt.date, foto=lambda d: d["foto"].dt.date))
    ativ = spark.createDataFrame(ativos_na_foto().assign(foto=lambda d: d["foto"].dt.date))
    return cal, ativ, spark.createDataFrame(contas())


def eventos_nas_janelas(ev: DataFrame, cal: DataFrame, broadcast: bool = True, fotos: list | None = None,
                        podar: bool = False) -> DataFrame:
    """Cada evento ganha a foto cuja janela o contém; o que não cai em janela nenhuma sai aqui.

    podar: filtra também a coluna de partição (mes ou dia). Filtrar só `ts` não faz o Spark pular pastas.
    """
    fotos = fotos or FOTOS
    ini, fim = (min(fotos) - pd.Timedelta(days=JANELA - 1)), max(fotos) + pd.Timedelta(days=1)
    if podar and "mes" in ev.columns:
        ev = ev.where(F.col("mes").between(ini.strftime("%Y-%m"), max(fotos).strftime("%Y-%m")))
    if podar and "dia" in ev.columns:
        ev = ev.where(F.col("dia").between(F.lit(ini.date()), F.lit(max(fotos).date())))
    ev = ev.where((F.col("ts") >= F.lit(ini)) & (F.col("ts") < F.lit(fim))).withColumn("dia", F.to_date("ts"))
    return ev.join(F.broadcast(cal) if broadcast else cal, "dia")


def features(ev: DataFrame, spark: SparkSession, preagregar: bool = True, broadcast: bool = True, fotos: list | None = None,
             podar: bool = False) -> DataFrame:
    cal, ativ, cts = pequenas(spark)
    if fotos is not None:
        datas = [pd.Timestamp(d).date() for d in fotos]
        cal, ativ = cal.where(F.col("foto").isin(datas)), ativ.where(F.col("foto").isin(datas))
    particao = [c for c in ("mes", "dia") if c in ev.columns]
    e = eventos_nas_janelas(ev.select("conta_id", "usuario", "ts", "tipo", *particao), cal, broadcast,
                            [pd.Timestamp(d) for d in fotos] if fotos else None, podar).drop("mes")
    curto = F.col("dia") >= F.date_sub("foto", CURTA - 1)
    if preagregar:  # ADR 5: evento -> (foto, conta, usuário, dia), depois a foto
        e = e.groupBy("foto", "conta_id", "usuario", "dia").agg(F.count("*").alias("n"),
                                                                 F.sum((F.col("tipo") == "ia").cast("int")).alias("ia"))
        n, ia = F.col("n"), F.col("ia")
    else:
        n, ia = F.lit(1), (F.col("tipo") == "ia").cast("int")
    g = e.groupBy("foto", "conta_id").agg(
        F.sum(n).alias("eventos_90"),
        F.sum(F.when(curto, n).otherwise(0)).alias("eventos_30"),
        F.countDistinct(F.when(curto, F.col("dia"))).alias("dias_ativos_30"),
        F.countDistinct(F.when(curto, F.col("usuario"))).alias("usuarios_30"),
        F.countDistinct("usuario").alias("usuarios_90"),
        F.sum(F.when(curto, ia).otherwise(0)).alias("ia_30"),
        F.max("dia").alias("ultimo_dia"))
    j = ativ.join(g, ["foto", "conta_id"], "left")
    j = j.join(F.broadcast(cts) if broadcast else cts, "conta_id")
    for c in ("eventos_30", "eventos_90", "dias_ativos_30", "usuarios_30", "usuarios_90", "ia_30"):
        j = j.withColumn(c, F.coalesce(F.col(c), F.lit(0)).cast("long"))
    antes = F.col("eventos_90") - F.col("eventos_30")
    return (j.withColumn("adesao_30", F.col("usuarios_30") / F.col("licencas"))
             .withColumn("tendencia", F.when(antes > 0, F.col("eventos_30") / (antes / 2)))
             .withColumn("dias_sem_uso", F.coalesce(F.datediff("foto", "ultimo_dia"), F.lit(JANELA)))
             .select(*COLUNAS))
