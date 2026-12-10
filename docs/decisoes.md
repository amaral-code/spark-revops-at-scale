# Decisões do projeto 28

Escritas antes do código. O que mudar no caminho vai para **Desvios**, no fim.

## Contexto

O [projeto 15](https://github.com/amaral-code/churn-prediction) terminou com a recomendação: **coletar uso do produto**. Chamado, atraso e nota são sinais tardios e raros (54% das linhas sem nota de chamado). A NovaTech não tem esse dado. Este projeto:

1. gera os eventos de uso do produto que faltavam, na escala de dezenas de milhões;
2. calcula com PySpark as features de uso por cliente e por foto trimestral, com a mesma regra do 15 (só o que se sabia no dia da foto);
3. mede quando Spark vale a pena contra pandas e o que o particionamento muda.

## ADR 1. Spark local num container, e não Databricks nem EMR

- **Descartado:** EMR Serverless precisa da conta AWS ativada, e ela não foi (exige cartão). Databricks Community Edition roda num cluster de 1 nó de 15 GB, gratuito, mas com sessão manual, sem API para automatizar, e o tempo medido lá não é reproduzível por quem clona o repositório.
- **Escolhido:** `pyspark` em modo `local[8]` dentro de um container (Python 3.11 + Java 17). Os mesmos 8 núcleos e o mesmo limite de memória valem para o pandas, então a comparação é justa.
- **O que isso não mostra:** rede entre máquinas. Num cluster, o shuffle atravessa a rede e custa mais do que aqui. As conclusões sobre shuffle valem em direção, não em valor.

## ADR 2. Os dados ficam num volume do Docker, e não na pasta do Windows

Ler e gravar na pasta do Windows montada no container passa por uma camada de compartilhamento de arquivos muito mais lenta que o disco do próprio Linux. Isso mediria o compartilhamento, e não o Spark. Os eventos ficam no volume `novatech-dados`; só os resultados (JSON, CSV, gráficos) voltam para o repositório.

## ADR 3. Gerar os eventos com numpy em blocos, e não com Spark

- A geração é determinística (seed fixa) e feita conta a conta em blocos, gravando Parquet com pyarrow. Assim nunca há mais que um bloco na memória.
- Gerar com Spark misturaria o custo da geração com o do processamento, e a semente por partição complica a reprodutibilidade.

## ADR 4. Layout: Parquet particionado por mês, e não por dia

- **Por dia** daria cerca de 1.400 pastas, com arquivos pequenos nas contas pequenas. O custo de abrir e planejar milhares de arquivos passa o ganho de ler menos.
- **Por mês** dá cerca de 46 pastas. A janela de 90 dias de uma foto lê 3 ou 4 delas.
- **Sem partição**, cada foto lê tudo.
- Os três layouts vão ser medidos. Esta é a hipótese, não o resultado.

## ADR 5. Pré-agregar por usuário e dia antes de juntar com as fotos

- O evento bruto não é o grão da feature. "Usuários ativos em 30 dias" precisa do usuário, mas não de cada clique.
- O primeiro passo reduz evento → (conta, usuário, dia), com contagem e módulos.
- Só esse resultado, muito menor, entra na junção por intervalo com as 15 fotos (`dia` entre `foto − 90` e `foto − 1`).
- A junção por intervalo é feita com um balde por trimestre, e não com produto cartesiano.

## ADR 6. Junções: broadcast para o que é pequeno

Contas (1.653) e assinaturas (1.289) cabem em qualquer executor. Vão por broadcast, sem shuffle do lado grande. Vai ser medido contra o sort-merge forçado.

## ADR 7. Desbalanceamento: o maior cliente é o caso de teste

- O número de licenças sai do número de funcionários, e o maior cliente tem 7.812. Uma conta vai concentrar muito mais eventos que a mediana.
- Agrupar por conta põe tudo dela numa tarefa só. O AQE do Spark (divisão de partições desbalanceadas) vai ser medido ligado e desligado, com a duração da tarefa mais lenta contra a mediana.

## ADR 8. A mesma lógica em pandas, e o resultado tem de ser igual

- As features são calculadas também em pandas, idiomático (sem laço em Python).
- Nas escalas em que os dois rodam, as tabelas são comparadas linha a linha. Diferença é bug, não "diferença de ferramenta".
- Isso é teste no CI, numa amostra pequena.

## Medidas

1. **Tempo e memória de pico, pandas contra Spark,** para 4 escalas: cerca de 1M, 10M, 40M e 120M eventos. Mesma lógica, mesmo container. Se o pandas não couber na memória, isso é o resultado.
2. **Layout:** sem partição × por mês × por dia. Mede-se o tempo das features das 15 fotos e os arquivos e bytes lidos (métricas do próprio Spark).
3. **Junção:** broadcast × sort-merge. Mede-se o tempo e os bytes de shuffle.
4. **Desbalanceamento:** AQE ligado × desligado. Mede-se a tarefa mais lenta, a mediana e o tempo total.
5. **Partições de shuffle:** 200 (padrão) × 16. Mede-se o tempo.
6. **Igualdade:** pandas e Spark, mesma saída.
7. **O sinal plantado é recuperado:** as features separam quem cancelou de quem ficou. Isso é teste de que o pipeline funciona, **não** descoberta, porque o sinal foi posto por mim ([premissas](premissas.md)).

Cada medida roda 3 vezes e reporta a mediana, com o container recém-iniciado.

## Resultados (`resultados/`)

| Medida | Resultado |
| --- | --- |
| pandas × Spark, 15 fotos | 0,79M: 0,8 s × 29,6 s · 15,5M: 11,6 s × 41,1 s · 39,9M: **pandas sem memória** (morto com 6,7 GB) × 58,0 s · 120M: sem memória (7,0 GB) × 81,1 s |
| pandas uma foto por vez | 15,5M: 13,6 s · 39,9M: **38,1 s** (4,3 GB) · 120M: 99,2 s (5,4 GB) |
| Partida do Spark | 7 a 13 s de cada execução só para subir a sessão |
| Layout, 15 fotos (120M) | sem partição 76,1 s · por mês 78,2 s · por dia 81,5 s: **nenhum ganho** |
| Layout, só a foto nova (120M) | sem partição 41,7 s (1,59 GB) · mês filtrando `ts` 41,2 s (1,54 GB) · **mês filtrando `mes` 30,8 s (3 arquivos, 190 MB)** · dia filtrando `dia` 39,5 s (90 arquivos, 142 MB) |
| Junção | broadcast **70,6 s** e 207 MB de shuffle × sort-merge 114,4 s e 1.263 MB |
| Partições de shuffle (AQE desligado) | 200: 75,7 s · 64: 68,0 s · **16: 61,6 s** · 8: 63,3 s |
| AQE | ligado 69,9 s × desligado 77,0 s (com pré-agregação) |
| Pré-agregar por usuário e dia | 69,9 s × 69,6 s direto: **sem ganho** |
| Desbalanceamento | a tarefa mais lenta do estágio mais pesado leva de 1,3 a 1,9 vez a mediana; o estágio pesado é a leitura, não a junção por conta |
| Igualdade pandas = Spark | 4 testes: completo, direto, em blocos e sem vazamento |
| Sinal plantado | `tendencia` separa quem cancelou com AUC 0,759; 153 cancelamentos em 2.862 linhas, os mesmos 97 + 56 do projeto 15 |

## Desvios

- **ADR 4 errado no que importa.** Particionar não ajuda o cálculo das 15 fotos, porque as janelas cobrem cerca de 96% dos dias e o filtro era em `ts`. O Spark só pula pastas com filtro na coluna de partição. Acrescentei a medida "só a foto nova", que é o trabalho real de cada trimestre, e a opção `podar`, que filtra também `mes` ou `dia`.
- **ADR 5 refutado.** Pré-agregar não ganhou nada. O Spark já agrega por partição antes do shuffle (agregação parcial), e no modo direto o shuffle foi menor (22 MB contra 207 MB). A pré-agregação continua no código porque deixa a lógica mais clara, mas não por desempenho.
- **ADR 7 não se confirmou.** O maior cliente não desbalanceou o trabalho, porque a agregação parcial já reduz o volume dele antes do shuffle.
- **pandas em blocos** não estava no plano. Entrou porque comparar Spark só com o pandas que estoura a memória seria injusto: quem usa pandas faria o particionamento à mão.
- **`adesao_30` satura em 1,0.** Em 30 dias quase toda licença aparece ao menos uma vez, e a mediana deu 1,0 em quem cancelou e em quem ficou. A medida útil seria a média de usuários ativos por dia sobre as licenças. Não refiz, para não invalidar os tempos medidos com a lógica atual.
- **Rodadas contaminadas.** A 1ª rodada do Spark com 120M, no grupo `motores`, dividiu a CPU com os testes num segundo container. As outras duas ficaram dentro de 2%, e a mediana não muda.
- **O Docker Desktop reiniciou** durante o pandas em blocos com 120M. A medida foi refeita do zero, 3 vezes.
- **O grupo `layout` mudou de código no meio:** as rodadas por dia já usaram a versão com `podar`. Sem `fotos` e sem `podar`, a consulta é a mesma.
