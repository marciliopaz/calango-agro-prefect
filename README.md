# Calango Agro | Atividade 03 - Prefect

<<<<<<< Updated upstream
Projeto-base para a disciplina de Orquestração de Workflows, **Prefect 3.7.6**, Postgres, pool Process e workers distribuídos em containers.
=======
Projeto acadêmico de orquestração de workflows, utilizando Prefect 3.7.6, Docker, PostgreSQL, Open-Meteo e OpenWeatherMap.

## Conteúdo para entrega
>>>>>>> Stashed changes

- `flows/core.py`, `flows/coleta.py`, `flows/indenizacao.py`: regras, coleta e decisões.
- `Dockerfile.worker`, `docker-compose.scheduler.yml`, `docker-compose.worker.yml`: infraestrutura.
- `deploy.py`: deployments e agendamento.
- `carteira.csv`: carteira acadêmica utilizada nas execuções, com **6 apólices em 5 municípios**. Confirmar a procedência do CSV com o material fornecido pelo professor antes de declarar que é a carteira oficial.
- `tests/test_regras.py`: testes unitários.
- `demo_alerta.py` (se incluído no repositório): demonstração isolada de classificação com dados simulados.
- `evidencias.pdf`: capturas e explicações da execução. Não contém credenciais em texto aberto.

## Arquitetura e fluxo

1. **Prefect Server** disponibiliza UI/API na porta 4200 e agenda a coleta diária.
2. **PostgreSQL persistente** mantém o estado do Prefect e as tabelas de auditoria `coleta` e `decisao`.
3. **Work Pool `calango-pool` (Process)** recebe deployments; **3 workers em contêineres** consultam o pool e executam *flow runs*.
4. **Flow `coleta-calango` / deployment `coleta-diaria`** lê a carteira, deduplica municípios e submete uma task por município com `.submit()`, permitindo concorrência dentro de uma execução.
5. **Open-Meteo** fornece precipitação histórica, previsão e temperatura; **OpenWeatherMap** fornece segunda temperatura para verificação de divergência.
6. **Automation** na interface: quando `coleta-calango` entra em `Completed`, executar deployment `indenizacao-por-automation` do flow `indenizacao-calango`. Não há chamada direta entre os flows nem agendamento independente da indenização.
7. O flow de indenização lê a coleta bem-sucedida mais recente persistida e grava uma decisão por apólice.

**Limitação de correlação:** a Automation configurada somente por estado `Completed` não encaminha o `run_id` da coleta. A escolha da coleta mais recente é adequada à demonstração sequencial, mas não garante correspondência sob concorrência ou atraso. Para produção, propagar o identificador do lote por evento/parâmetro ou usar fila transacional. Os workers distribuem *flow runs*, não necessariamente tasks individuais de uma mesma execução.

## Pré-requisitos

- Docker Desktop e Docker Compose em funcionamento.
- Porta local `4200` livre.
- Chave válida do OpenWeatherMap, armazenada exclusivamente no Prefect **Secret Block** `api-key-clima`.
- Executar os comandos PowerShell na raiz do projeto. Não publicar chaves, tokens ou arquivos `.env`.

## Como subir e executar (PowerShell)

```powershell
# 1. Server, banco e inicialização
 docker compose -f docker-compose.scheduler.yml up -d
 docker compose -f docker-compose.scheduler.yml ps -a
```

Acesse `http://localhost:4200`. Em **Blocks**, crie o bloco **Secret** `api-key-clima` com a chave do OpenWeatherMap; confira que o valor aparece mascarado. Em **Work Pools**, confira `calango-pool`.

```powershell
# 2. Construção e publicação dos deployments
 docker compose -f docker-compose.worker.yml build
 docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py

# 3. Subir três workers
 docker compose -f docker-compose.worker.yml up -d --scale prefect-worker=3
 docker compose -f docker-compose.worker.yml ps
 docker ps
```

Em **Work Pools > calango-pool > Workers**, verifique três workers `Online`. Em **Deployments**, confira `coleta-diaria`, cron `0 6 * * *`, timezone `America/Sao_Paulo`, schedule ativo. O deployment de indenização fica sem schedule.

### Configurar a Automation

Em **Automations > Add Automation**:

- Trigger: **Flow run state**, flow `coleta-calango`, estado de entrada **Completed** (não “All run states”).
- Action: **Run a deployment**, `indenizacao-por-automation`.
- Nome sugerido: `Coleta concluida - indenizacao`.

Em **Deployments > coleta-diaria**, clique **Run > Quick Run**. Acompanhe as cinco capturas concorrentes em **Runs** e a execução de indenização criada pela Automation.

### Conferir o timezone pela API (caso a UI mostre apenas UTC-03:00)

```powershell
$deployments = Invoke-RestMethod -Uri 'http://localhost:4200/api/deployments/filter' -Method Post -ContentType 'application/json' -Body '{}'
$deployment = $deployments | Where-Object { $_.name -eq 'coleta-diaria' }
$deployment | Select-Object -ExpandProperty schedules | ConvertTo-Json -Depth 10
```

Conferir `cron: 0 6 * * *`, `timezone: America/Sao_Paulo` e `active: true`.

## Regras de negócio

- Coleta sem resultado, ou `status != ok`: `conferencia_manual`, indenização R$ 0,00.
- Divergência de temperaturas **maior que 3 °C**: `conferencia_manual`, prioridade sobre qualquer indenização ou alerta.
- Chuva acumulada dos 30 dias **menor** que o limite: `indenizacao = valor_segurado × fator`, com duas casas decimais.
- Chuva entre **100% e 120% do limite**, inclusive, **e** previsão de 7 dias **menor que 5 mm**: `alerta`.
- Demais situações: `sem_acao`.
- Task de captura com até **2 retries**; falhas locais são registradas. Se **mais de 20%** dos municípios falharem, a coleta termina em `Failed` após registrar a auditoria. A Automation só dispara em `Completed`.

A API Open-Meteo usa `past_days=30`, `forecast_days=7`, `daily=precipitation_sum`, `current=temperature_2m` e timezone `America/Sao_Paulo`; o código seleciona D-30 a D-1 e D a D+6, verificando 30 e 7 datas. A API de previsão atual não reconstitui previsões históricas para execuções retroativas.

## Situação-problema: decisão e justificativa

| Problema | Decisão implementada | Por quê |
|---|---|---|
| Lentidão com muitos municípios (cenário de 400) | Uma task `.submit()` por município único | Paraleliza consultas de rede, evita repetição para apólices do mesmo município. |
| Falha pontual interrompe o processamento | `retries=2`, isolamento por município e limiar estritamente superior a 20% | Tolera indisponibilidade local, mas sinaliza falha sistêmica. |
| Dependência do notebook do analista | Server e workers em Docker, agendamento às 06h | Execução independe da sessão do analista, desde que o host e o Docker permaneçam ligados. |
| Medição meteorológica possivelmente inconsistente | Comparação entre duas temperaturas; divergência >3 °C exige conferência manual | Reduz risco de decisões automáticas suspeitas; **não valida independentemente a precipitação**. |
| Falta de rastreabilidade | PostgreSQL com `run_id`, data, dados de coleta e decisões | Permite reconstruir os insumos e resultados por execução. |
| Chave de API exposta | Prefect Secret Block e cuidado com logs | Evita versionar a credencial e exibi-la nos parâmetros do flow. |

<<<<<<< Updated upstream
## Evidências 

O PDF **`evidencias.pdf` precisa ser capturado no seu ambiente real**. Cole prints em um editor (Word, LibreOffice, etc.) e exporte para PDF:

- Server, Postgres, workers rodando; Work Pool com worker(s) Online.
- Secret Block mascarado.
- Coleta agendada às 06:00 com timezone America/Sao_Paulo.
- Uma run de coleta, tasks paralelas, logs de suspeitos/falhas; se nenhum ocorrer de forma natural, descrever e executar teste controlado claramente identificado (não adulterar evidência).
- Automation ativa, run de indenização disparada por ela, logs de indenizações e alertas (quando os dados reais satisfizerem as regras).
- Teste com chave inválida: coleta Failed e sem nova indenização.
- Consultas SQL do Postgres com data, run_id, JSON de coleta e decisões persistidas.

## Testes de regras
=======
## Auditoria PostgreSQL
>>>>>>> Stashed changes

```powershell
docker exec -it calango-postgres psql -U prefect -d prefect -c "SELECT run_id, data_referencia, status, total, falhas FROM coleta ORDER BY criado_em DESC;"
docker exec -it calango-postgres psql -U prefect -d prefect -c "SELECT LEFT(run_id, 8) AS execucao, data_referencia, apolice_id, municipio, classe, indenizacao FROM decisao ORDER BY run_id, apolice_id;"
```

Na validação registrada, houve **4 coletas** (3 `sucesso`, 1 `falha_geral`) e **18 decisões** (6 por coleta bem-sucedida). A apólice EX-004 foi classificada com indenização de R$ 10.000,00 em cada uma dessas execuções. São **decisões**, não prova de pagamentos. O banco conserva histórico por execução.

## Testes e evidências de alerta

Foram aprovados **3 testes unitários** em `tests/test_regras.py`: `test_indenizacao`, `test_limite_e_alerta` e `test_manual_prioritaria`.

Se a pasta `tests` não estiver na imagem, execute-a montada a partir da raiz do projeto:

```powershell
docker compose -f docker-compose.worker.yml run --rm --no-deps -v "${PWD}/tests:/opt/prefect/tests:ro" prefect-worker sh -c "python -m pip install pytest && python -m pytest -v /opt/prefect/tests"
```

A execução real produziu indenização e conferência manual, mas **zero alertas**. Para demonstrar os limites de `alerta`, foi executado o flow independente `demonstracao-alerta-calango` com **dados simulados e identificados como teste**, validando quatro cenários: 100/4,99 → alerta; 120/4 → alerta; 120,01/4 → sem ação; 110/5 → sem ação (chuva/previsão em mm). Esse teste **não substitui um alerta do pipeline real** e não altera a carteira nem a auditoria operacional.

Se o arquivo `demo_alerta.py` estiver em `tests`, execute:

```powershell
docker compose -f docker-compose.worker.yml run --rm --no-deps -v "${PWD}/tests/demo_alerta.py:/opt/prefect/demo_alerta.py:ro" prefect-worker python /opt/prefect/demo_alerta.py
```

## Teste de falha e segurança

Foi testada uma chave inválida no Secret Block, resultando em HTTP 401, retries esgotados, cinco tasks com falha e flow `Failed`. A coleta foi persistida como `falha_geral`; a consulta de decisões vinculadas ao `run_id` retornou zero registros. A configuração da Automation exige `Completed`, e o histórico de Runs é consistente com ausência de acionamento pela coleta com falha. **A ausência de decisões, isoladamente, não prova ausência de disparo.** Restaurar a chave válida após o teste.

## Evidências para entrega

Consulte **`evidencias.pdf`** para capturas do Docker, Work Pool, Secret Block mascarado, Automation, coleta concorrente, indenizações, falha, auditoria e testes. Onde não houver captura original incorporada, a limitação é indicada no relatório; não confundir resultados descritos com prints da interface.

## Atualização e desligamento

Após modificar flows ou `carteira.csv`, reconstrua a imagem e reinicie os workers; execute novamente `deploy.py` se houver alteração de deployment.

```powershell
docker compose -f docker-compose.worker.yml build
docker compose -f docker-compose.worker.yml up -d --scale prefect-worker=3
docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py

# Encerrar preservando volumes
docker compose -f docker-compose.worker.yml down
docker compose -f docker-compose.scheduler.yml down
```

## Limitações e boas práticas

- Credenciais do PostgreSQL no Compose são apenas para laboratório local; em produção usar secrets, TLS, backups, isolamento de rede e controle de acesso.
- A regra de divergência de temperatura não garante confiabilidade da chuva; seria necessária validação adicional da precipitação.
- Para produção, incluir correlação inequívoca de lote, idempotência de pagamentos, retenção/imutabilidade de auditoria, controle de cotas e rate limiting.
- Dados operacionais ficam no PostgreSQL, não em Prefect Variables.

## Referências

<<<<<<< Updated upstream
- Material da disciplina: *Atividade 03 - Prefect*
- [Prefect: deployments](https://www.prefect.io/docs/v3/concepts/deployments)
- [Prefect: schedules](https://www.prefect.io/docs/v3/concepts/schedules)
=======
- [Prefect: deployments](https://docs.prefect.io/v3/concepts/deployments)
- [Prefect: schedules](https://docs.prefect.io/v3/concepts/schedules)
>>>>>>> Stashed changes
- [Open-Meteo Forecast API](https://open-meteo.com/en/docs)
- [OpenWeatherMap Current Weather](https://openweathermap.org/current)
