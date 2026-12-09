# Premissas do uso gerado

Fixadas antes de gerar os dados. **O efeito do uso no churn é posto aqui, e por isso nenhum resultado deste projeto diz que "uso prevê churn" na vida real.** O que os dados permitem medir é se o pipeline recupera um sinal conhecido e quanto custa calculá-lo em escala.

| Premissa | Valor |
| --- | --- |
| Quem gera evento | conta com assinatura ativa no dia (`start_date ≤ dia < end_date`) |
| Licenças | `employees × 0,25`, arredondado, mínimo 2 |
| Adesão da conta | sorteada uma vez por conta, Beta(4, 3): média de 57% das licenças ativas num dia útil |
| Fim de semana | 12% da atividade de um dia útil |
| Eventos por usuário ativo no dia | Poisson, média calibrada para dar cerca de 40 milhões de eventos na escala 1 |
| Tipos de evento | login, pipeline, oportunidade, relatório, painel, exportação e, só para quem tem o add-on: analytics, IA, automação, API |
| **Sinal de churn** | nos 120 dias antes do cancelamento, a adesão cai em linha reta até 35% do normal |
| **Falso alarme** | 20% das contas que não cancelam têm uma queda igual, de 120 dias, num momento sorteado, e depois voltam ao normal |
| Escalas | 0,025 · 0,25 · 1 · 3 (multiplica a média de eventos por usuário; a 0,025 e a 0,25 usam só uma parte das contas) |
| Seed | 28 |
