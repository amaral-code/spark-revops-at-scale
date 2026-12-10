# spark-revops-at-scale

[![CI](https://github.com/amaral-code/spark-revops-at-scale/actions/workflows/ci.yml/badge.svg)](https://github.com/amaral-code/spark-revops-at-scale/actions/workflows/ci.yml)

**PT** · [EN](#english)

Os eventos de uso do produto da NovaTech, gerados de 0,8 a 120 milhões, viram features de churn com PySpark. O mesmo cálculo foi feito em pandas para responder com números: **quando o Spark vale a pena, e o que particionamento, broadcast e partições de shuffle mudam de verdade.** Os dados são sintéticos, a partir do [gerador](https://github.com/amaral-code/novatech-data-generator) (projeto 01).

## Problema

O [modelo de churn](https://github.com/amaral-code/churn-prediction) (projeto 15) terminou com uma recomendação: **coletar uso do produto**. Chamado, atraso e nota são sinais tardios e raros. Uso do produto, porém, é outra ordem de grandeza: dezenas de milhões de eventos para 562 clientes. Isso levanta duas perguntas:

- dá para calcular as features no pandas que o time já usa?
- se não, como montar o job em Spark sem desperdiçar máquina?

## Solução

```mermaid
flowchart LR
    G[gerador numpy<br/>0,8M a 120M eventos] --> B[Parquet bruto]
    B --> L[regravado por mês<br/>45 partições]
    L --> S[PySpark local 8 núcleos<br/>broadcast + 16 partições]
    S --> F[9 features por cliente e foto<br/>só o que se sabia no dia]
    B --> P[pandas: tudo junto<br/>ou uma foto por vez]
    P --> F
```

- **Features**, uma linha por cliente ativo em cada uma das 15 fotos trimestrais do projeto 15:
  - eventos, dias ativos e usuários em 30 e 90 dias;
  - adesão;
  - tendência (30 dias contra a média dos 60 anteriores);
  - dias sem uso;
  - uso de IA.

  [Código Spark](uso/features_spark.py) · [código pandas](uso/features_pandas.py).
- **pandas e Spark dão a mesma tabela,** e isso é teste: 4 testes no CI.
- **Mesmo ambiente para os dois:** um [container](Dockerfile) com Python 3.11, Java 17 e PySpark 4.0.1, com 8 núcleos e 7,7 GB. Os dados ficam num volume do Docker, e não na pasta do Windows.
- **Cada medida roda 3 vezes, num processo novo, e vale a mediana** ([`uso/medir.py`](uso/medir.py)). O medidor guarda o pico de memória (a JVM incluída) e lê da API do próprio Spark os arquivos e bytes lidos, o shuffle e a tarefa mais lenta.

As 8 decisões e os 8 desvios estão em [docs/decisoes.md](docs/decisoes.md). Duas hipóteses minhas foram refutadas e estão lá. O que fazer quando o job falha está no [runbook](docs/runbook.md).

## Resultado

### 1. pandas resolve até dezenas de milhões; depois, Spark

![Tempo por motor](imagens/motores.png)

| Eventos | pandas, tudo junto | pandas, uma foto por vez | Spark |
| ---: | ---: | ---: | ---: |
| 0,79M | **0,8 s** | | 29,6 s |
| 15,5M | **11,6 s** | 13,6 s | 41,1 s |
| 39,9M | sem memória (6,7 GB) | **38,1 s** · 4,3 GB | 58,0 s · 4,7 GB |
| 120M | sem memória (7,0 GB) | 99,2 s · 5,4 GB | **81,1 s** · 4,8 GB |

- **Sessão do Spark:** de 7 a 13 s só para subir.
- **Abaixo de 16M eventos,** o Spark é de 3 a 36 vezes mais lento.
- **O pandas com tudo na memória morre perto de 40M.**
- **pandas uma foto por vez** é o particionamento feito à mão. Ele vence até cerca de 40M, mas a memória dele cresce com o tamanho da maior janela, e com 120M já usa 5,4 GB dos 7,7 GB.
- **O Spark é o único que cresce sem chegar perto do teto.**

### 2. O que cada ajuste mudou no Spark (120M eventos)

| Ajuste | Antes | Depois |
| --- | ---: | ---: |
| **Broadcast** de contas e fotos (contra sort-merge) | 114,4 s · shuffle 1.263 MB | **70,6 s** · 207 MB |
| **16 partições de shuffle** (contra 200, AQE desligado) | 75,7 s | **61,6 s** |
| AQE ligado | 77,0 s | 69,9 s |
| **Só a foto nova, partição por mês filtrada por `mes`** (contra sem partição) | 41,7 s · 22 arquivos · 1,59 GB | **30,8 s** · 3 arquivos · 190 MB |
| Partição por mês, mas filtrando só `ts` | 41,7 s | 41,2 s: **nenhum ganho** |
| Partição por dia, filtrada por `dia` | 41,7 s | 39,5 s: 90 arquivos pequenos comem o ganho |
| Pré-agregar por usuário e dia antes de juntar | 69,6 s | 69,9 s: **nenhum ganho** |

**Particionamento, em uma frase:** só ajuda quando a consulta filtra pela coluna de partição e precisa de uma fração pequena dos dados. Para recalcular as 15 fotos, que cobrem cerca de 96% dos dias, os três layouts ficaram empatados (76 a 81 s). Para a foto nova de cada trimestre, a partição por mês leu 8 vezes menos.

### 3. O sinal plantado volta

A queda de uso antes do cancelamento foi **posta por mim** ([premissas](docs/premissas.md), escritas antes de gerar). Por isso o número abaixo prova que o pipeline funciona, e não que uso prevê churn na vida real.

- **A `tendencia` separa quem cancelou com AUC de 0,759.**
- Os 153 cancelamentos em 2.862 linhas são os mesmos 97 + 56 do projeto 15, o que confirma que o rótulo segue a mesma regra.

## Como rodar

```bash
docker build -t novatech-spark:28 .
docker volume create novatech-dados
D="docker run --rm -v $PWD:/app -v novatech-dados:/dados novatech-spark:28"
$D python -m uso.gerar --escala 1          # 39,9M eventos, 0,56 GB, 40 s
$D python -m uso.layout --escala 1         # regrava por mês e por dia
$D python -m uso.medir motores             # ou: layout incremental juncao preagregar particoes pandas_blocos
$D pytest -q                               # 6 testes
```

## Limites

- **Uma máquina, não um cluster.** Spark em `local[8]`, porque o EMR pede a conta AWS ativada (exige cartão) e o Databricks Community não se automatiza.
  - O shuffle aqui não atravessa a rede. Num cluster, o broadcast e o número de partições pesam mais, não menos.
  - O número ideal de partições (16) vale para 8 núcleos; num cluster é outro.
- **A partir de 40M eventos, o pandas tudo-na-memória morreu por falta de memória.** Com mais RAM ele iria mais longe. A conclusão é sobre 7,7 GB.
- **Não comparei DuckDB nem Polars,** que numa máquina só provavelmente venceriam os dois. A pergunta do projeto era pandas contra Spark.
- **Os dados são sintéticos,** e o efeito do uso no churn foi plantado.
- **`adesao_30` saiu mal desenhada:** satura em 1,0 para quase todos. Está nos Desvios.
- **Tempos com a cache de disco quente:** 3 rodadas seguidas no mesmo volume. A primeira leitura a frio seria mais lenta para todos.

---

## English

NovaTech's product-usage events, generated from 0.8 to 120 million, become churn features with PySpark. The same logic was also built in pandas to answer with numbers: **when Spark is worth it, and what partitioning, broadcast joins and shuffle partitions actually change.** The data is synthetic.

**Problem.** The [churn model](https://github.com/amaral-code/churn-prediction) (project 15) ended by recommending product-usage data. That data comes to tens of millions of events for 562 customers.

**Solution.**
- PySpark `local[8]` and pandas run in the same container: Python 3.11, Java 17, 8 cores, 7.7 GB.
- Both compute 9 point-in-time features per customer for each of the 15 quarterly snapshots, and 4 tests assert the two outputs are identical.
- Every measurement is the median of 3 fresh-process runs. It records peak memory (JVM included) and reads files, bytes, shuffle and task times from Spark's own REST API.
- There are 8 ADRs and 8 deviations, two of them refuted hypotheses, plus a runbook.

**Results.**

| Events | pandas, all in memory | pandas, one snapshot at a time | Spark |
| ---: | ---: | ---: | ---: |
| 0.79M | **0.8 s** | | 29.6 s |
| 15.5M | **11.6 s** | 13.6 s | 41.1 s |
| 39.9M | out of memory | **38.1 s** | 58.0 s |
| 120M | out of memory | 99.2 s (5.4 GB) | **81.1 s** (4.8 GB) |

At 120M events:
- **Broadcast join:** 114 s → 71 s, with shuffle cut from 1.26 GB to 207 MB.
- **Shuffle partitions:** 200 → 16 took it from 75.7 s to 61.6 s.
- **New-snapshot job, month partitions filtered on `mes`:** it reads 3 of 45 files (190 MB instead of 1.59 GB), 41.7 s → 30.8 s.
- **Month partitions filtered only on `ts`:** no gain.
- **Recomputing all 15 snapshots:** no layout helped.
- **Pre-aggregation:** no gain, because Spark's partial aggregation already does it.

The planted churn signal comes back: `tendencia` reaches AUC 0.759 on the same 153 churns as project 15.

**Limits.**
- Single machine, not a cluster: EMR needs a card, and Databricks CE can't be automated.
- pandas OOM is relative to 7.7 GB.
- DuckDB and Polars were not compared.
- The data is synthetic, with a planted effect.
- One feature (`adesao_30`) saturates.
- Times were measured with a warm disk cache.
