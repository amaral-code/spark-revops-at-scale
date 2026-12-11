# Spark em escala para RevOps · NovaTech

[![CI](https://github.com/amaral-code/spark-revops-at-scale/actions/workflows/ci.yml/badge.svg)](https://github.com/amaral-code/spark-revops-at-scale/actions/workflows/ci.yml) [![Release](https://img.shields.io/github/v/release/amaral-code/spark-revops-at-scale)](https://github.com/amaral-code/spark-revops-at-scale/releases)

[English](README.en.md)

Os eventos de uso do produto da NovaTech, gerados de 0,8 a 120 milhões, viram features de churn com PySpark. O mesmo cálculo foi feito em pandas para responder com números: **quando o Spark vale a pena, e o que particionamento, broadcast e partições de shuffle mudam de verdade.** Os dados são sintéticos, a partir do [gerador](https://github.com/amaral-code/novatech-data-generator) (projeto 01). É o projeto 28 da série.

## Como explicar em 1 minuto

1. **Problema:** o churn (projeto 15) pediu uso do produto, e isso são dezenas de milhões de eventos para 562 clientes. Dá para fazer no pandas? Se não, como montar o Spark sem desperdiçar máquina?
2. **Decisão:** o mesmo cálculo em pandas e em PySpark, no mesmo container, medido de 0,8 a 120 milhões de eventos; cada ajuste do Spark medido isolado. 8 decisões e 8 desvios em [docs/decisoes.md](docs/decisoes.md).
3. **Engenharia:** testes que exigem a mesma tabela dos dois motores; 3 rodadas em processo novo por medida, com a mediana; pico de memória com a JVM e bytes, arquivos e shuffle lidos da API do Spark.
4. **Prova:** o pandas com tudo na memória morre perto de 40 milhões; com 120 milhões o Spark leva 81 s e 4,8 GB; broadcast tira o tempo de 114 s para 71 s; a partição por mês lê 190 MB em vez de 1,59 GB na foto nova.
5. **O que deu errado:** duas hipóteses minhas foram refutadas. Pré-agregar não ganhou nada, e particionar por mês não ajuda quem filtra só pela data do evento. E a feature `adesao_30` saiu saturada.

## Onde ele entra

```mermaid
flowchart LR
    P15["15 churn<br/>pede uso do produto"] --> G["gerador de uso<br/>0,8M a 120M eventos"]
    G --> L["Parquet por mês"]
    L --> S["PySpark"]
    L --> P["pandas"]
    S --> F["9 features por cliente e foto"]
    P --> F
    F -.-> P15
```

## O que rodou e onde

| Peça | Ferramenta | Onde roda | Por quê |
| --- | --- | --- | --- |
| Motor grande | PySpark 4.0.1 `local[8]`, Java 17 | container Docker, 8 núcleos e 7,7 GB | o EMR pede a conta AWS ativada |
| Motor pequeno | pandas | o mesmo container | comparar na mesma máquina |
| Dados | Parquet, num volume do Docker | local | não na pasta do Windows, que distorce o tempo |
| Medição | `uso/medir.py` e a API REST do Spark | local | tempo, memória, arquivos, bytes e shuffle |
| CI | pytest com Java, e a imagem com os dois motores na menor escala | GitHub Actions | a imagem e os testes não quebram |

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

## Falhas e achados

| O que aconteceu | Como apareceu | O que mudou |
| --- | --- | --- |
| pandas tudo na memória morreu com 40M eventos (6,7 GB) | medida de motores | pandas uma foto por vez vai até 120M, com 5,4 GB |
| Pré-agregar por usuário e dia não ganhou nada | hipótese medida: 69,6 s contra 69,9 s | a agregação parcial do Spark já faz isso |
| Partição por mês sem filtrar `mes` não ganhou nada | 41,7 s contra 41,2 s | o job da foto nova filtra pela coluna de partição |
| Partição por dia ficou pior que por mês | 90 arquivos pequenos | partição por mês |
| `adesao_30` satura em 1,0 para quase todos | sinal por feature | registrada nos desvios |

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

## CI/CD

| Workflow | Quando | O que faz |
| --- | --- | --- |
| ci | push e pull request | ruff, 6 testes com Java, e a imagem rodando os dois motores na menor escala |
| release | tag `v*` | refaz tudo e publica os resultados medidos, as imagens e o código |
| Dependabot | todo mês | actions, pip e a imagem base do Docker |

## Licença

MIT
