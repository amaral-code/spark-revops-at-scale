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
