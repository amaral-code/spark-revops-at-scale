# Runbook do job de features de uso

O job roda uma vez por trimestre, no fim do mês da foto. Ele calcula as features de uso só da foto nova e grava uma linha por cliente ativo.

## Rodar

```bash
docker build -t novatech-spark:28 .
docker run --rm -v "$PWD:/app" -v novatech-dados:/dados novatech-spark:28 \
  python -m uso.rodar '{"motor": "spark", "escala": 1, "layout": "mes", "podar": true, "fotos": ["2026-11-30"], "salvar": "features_2026-11-30.parquet"}'
```

**Conferir:** o número de linhas tem de ser igual ao de clientes ativos na foto (`uso.base.ativos_na_foto`). Uma linha a menos é cliente sem feature; o modelo não pode receber isso calado.

## Sintomas e o que fazer

### O processo morre com código -9 (sem memória)

- **No pandas:** a tabela inteira não cabe. Com 39,9M eventos, o pandas passou de 6,6 GB num limite de 7,7 GB. Rode uma foto por vez (`pandas_blocos`) ou use o Spark.
- **No Spark:** o driver não deveria juntar dados grandes. O único `toPandas()` é da saída, de cerca de 3 mil linhas. Se o driver morrer, procure um `collect`/`toPandas` novo no código antes de aumentar `spark.driver.memory`.

### Ficou lento de uma hora para outra

1. **Veja se a junção com contas ou fotos deixou de ser broadcast.** Na UI do Spark (porta 4040), procure `SortMergeJoin` no plano. Sem broadcast, o tempo subiu de 71 para 114 s e o shuffle de 207 MB para 1,26 GB. O broadcast cai sozinho se a tabela pequena crescer além de `spark.sql.autoBroadcastJoinThreshold` (10 MB).
2. **Veja se a leitura está podando as partições.** O filtro precisa ser na coluna `mes`, não só em `ts`. Na UI, compare "number of files read" com o total de pastas.
3. **Veja as partições de shuffle.** Num nó só, 200 partições são tarefas demais: 16 foi o melhor valor medido aqui. Num cluster, recalcule. A conta usual é de 2 a 3 tarefas por núcleo, com cerca de 128 MB por partição.

### Milhares de arquivos pequenos na saída ou na entrada

Gravar com `partitionBy` sem antes `repartition` pela mesma coluna faz cada tarefa gravar um pedaço de cada partição que tocar. Particionado por dia, foram 1.367 pastas para 1,2 GB, com média de 0,9 MB por arquivo. Corrija com `repartition("mes")` antes do `write.partitionBy("mes")`.

### O número de linhas não bate com os clientes ativos

- **Faltam linhas:** a junção com `contas` perdeu alguém (conta nova sem licenças). Confira a tabela de contas.
- **Sobram linhas:** alguma conta aparece duas vezes em `ativos_na_foto`. Isso é bug na regra de vida da conta.
