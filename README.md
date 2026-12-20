# Calango Agro | Atividade 03 - Prefect

Projeto acadêmico da disciplina de Orquestração de Workflows, utiliza Prefect 3.7.6, Docker, PostgreSQL, Open-Meteo e OpenWeatherMap.

## Estrutura do repositório

- `flows/core.py`: leitura da carteira, classificação e persistência.
- `flows/coleta.py`: coleta meteorológica concorrente por município único.
- `flows/indenizacao.py`: decisões por apólice a partir da coleta persistida.
- `deploy.py`: criação dos deployments, work pool e schedule.
- `Dockerfile.worker`, `docker-compose.scheduler.yml`, `docker-compose.worker.yml`: infraestrutura distribuída.
- `carteira.csv`: **carteira do professor adaptada para o cabeçalho `apolice_id`**, com 40 apólices (`AGR-0001` a `AGR-0040`) e 20 municípios de Minas Gerais. O arquivo original do professor usa a coluna `apolice`; os demais campos são `municipio,uf,latitude,longitude,cultura,limite_chuva_mm,valor_segurado,fator`.
- `tests/test_regras.py`: testes unitários das regras.
- `evidencias.pdf`: relatório de execução com capturas reais e resultados de auditoria.
- `tests/demo_alerta.py` (se mantido no projeto): demonstração controlada de alerta com dados simulados, complementar ao alerta real da carteira oficial.

## Arquitetura da solução

1. **Prefect Server** fornece UI e API na porta 4200; **PostgreSQL** mantém o estado do Prefect e as tabelas operacionais `coleta` e `decisao`.
2. O **Work Pool `calango-pool`**, do tipo **Process**, recebe as execuções dos deployments. Três **workers** rodam em contêineres Docker e consultam o pool.
3. O deployment **`coleta-diaria`** do flow **`coleta-calango`** é agendado às **06h**, cron `0 6 * * *`, timezone **`America/Sao_Paulo`**. A carteira é deduplicada por município, gerando uma task de captura por município com `.submit()`; a concorrência ocorre dentro da flow run.
4. **Open-Meteo** fornece chuva histórica, previsão de chuva e temperatura; **OpenWeatherMap** fornece uma segunda temperatura para verificação de divergência.
5. Uma **Automation** dispara o deployment **`indenizacao-por-automation`** do flow **`indenizacao-calango`** somente quando a coleta entra em **`Completed`**. A indenização não possui schedule próprio e consulta os resultados persistidos no PostgreSQL.
6. Cada decisão fica associada à data e ao `run_id` da coleta, permitindo rastreabilidade por apólice.

**Limitação técnica:** a Automation configurada somente por estado `Completed` não transmite diretamente o `run_id` ao flow seguinte. O processamento utiliza a coleta bem-sucedida mais recente; isso funcionou nas execuções sequenciais, mas pode associar o lote errado em execuções concorrentes. Em produção, passar explicitamente o identificador do lote por evento/parâmetro ou fila transacional. Os workers distribuem *flow runs*, não necessariamente tasks individuais de uma mesma run.

## Pré-requisitos

- Docker Desktop e Docker Compose; porta 4200 disponível.
- Chave válida do OpenWeatherMap armazenada no Prefect **Secret Block** `api-key-clima`.
- PowerShell aberto na raiz do projeto. Não versionar chaves, tokens, `.env` ou credenciais.

## Subir e executar (PowerShell)

```powershell
docker compose -f docker-compose.scheduler.yml up -d
docker compose -f docker-compose.scheduler.yml ps -a
```

Acesse `http://localhost:4200`. Em **Blocks**, crie o **Secret** `api-key-clima` e confirme que o valor está mascarado. Confira o Work Pool `calango-pool`.

**Antes do build**, confirme que `carteira.csv` contém a carteira oficial adaptada com a coluna `apolice_id` (não `apolice`) e 40 linhas de dados. Preserve o arquivo original separadamente, sem modificá-lo.

```powershell
docker compose -f docker-compose.worker.yml build
docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py
docker compose -f docker-compose.worker.yml up -d --scale prefect-worker=3
docker compose -f docker-compose.worker.yml ps
docker ps
```

Em **Work Pools > calango-pool > Workers**, confirme três workers **Online**. Em **Deployments**, confira `coleta-diaria` ativo, cron `0 6 * * *` e timezone `America/Sao_Paulo`.

### Configurar a Automation

Em **Automations > Add Automation**:
- Trigger: **Flow run state**, flow `coleta-calango`, estado de entrada **Completed** (não “All run states”).
- Action: **Run a deployment**, deployment `indenizacao-por-automation`.
- Nome: `Coleta concluida - indenizacao`.

Em **Deployments > coleta-diaria > Run > Quick Run**, inicie a coleta. Acompanhe as **20 tasks** em **Runs** e a indenização automática das **40 apólices**.

### Confirmar o timezone pela API

```powershell
$deployments = Invoke-RestMethod -Uri 'http://localhost:4200/api/deployments/filter' -Method Post -ContentType 'application/json' -Body '{}'
$deployment = $deployments | Where-Object { $_.name -eq 'coleta-diaria' }
$deployment | Select-Object -ExpandProperty schedules | ConvertTo-Json -Depth 10
```

Verifique `cron: 0 6 * * *`, `timezone: America/Sao_Paulo` e `active: true`.

## Regras de negócio

- Coleta ausente ou com `status != ok`: `conferencia_manual`, indenização R$ 0,00.
- Divergência entre temperaturas **maior que 3 °C**: `conferencia_manual`, com prioridade sobre indenização e alerta.
- Chuva acumulada de 30 dias **menor** que o limite: `indenizacao = valor_segurado × fator`, arredondada para duas casas decimais.
- Chuva acumulada entre **100% e 120% do limite**, inclusive, **e** previsão de 7 dias **menor que 5 mm**: `alerta`.
- Demais casos: `sem_acao`.
- Capturas com `retries=2`. Falhas individuais são registradas; se **mais de 20%** dos municípios falharem, a coleta termina em `Failed` após gravar auditoria. Na carteira oficial de 20 municípios, **5 falhas** ultrapassam o limite; 4 não.

A coleta usa `past_days=30`, `forecast_days=7`, `daily=precipitation_sum`, `current=temperature_2m`, timezone `America/Sao_Paulo`; filtra D-30 a D-1 para histórico e D a D+6 para previsão. Execuções retroativas exigiriam fonte histórica adequada para reconstruir previsões antigas.

## Situação-problema: decisões e justificativas

| Problema | Decisão | Justificativa |
|---|---|---|
| Lentidão com centenas de municípios | Uma task `.submit()` por município único | Paraleliza I/O e evita consultas duplicadas para múltiplas apólices no mesmo município. |
| Falhas pontuais interrompem tudo | `retries=2`, tratamento individual e falha geral apenas acima de 20% | Tolera erros locais sem ignorar falha sistêmica. |
| Dependência do notebook | Server e três workers em Docker, schedule diário | Execução não depende da sessão do analista, desde que host e Docker estejam ligados. |
| Estação com possível medição incorreta | Comparação de duas temperaturas e conferência manual quando divergentes | Reduz risco de automatizar decisões suspeitas, mas não valida independentemente a precipitação. |
| Falta de trilha de auditoria | Persistência de coletas e decisões por data e `run_id` no PostgreSQL | Permite consultar entradas e decisões por execução. |
| Exposição de chave meteorológica | Prefect Secret Block e cuidado com logs | Evita armazenar credencial em código ou no Git. |

## Resultado observado com a carteira oficial

Na execução de **19/12/2026**, a coleta **`hissing-goose`** (`run_id` `0fa26357-08da-4d3a-8383-9b68cd4e09b5`) terminou **Completed** com **20 tasks concorrentes** e **0 falhas**. A Automation iniciou a indenização **`tourmaline-slug`** (`run_id` `f9c36544-ef4a-4254-a75d-9c1aa0431914`), também **Completed**.

Resultados persistidos para as **40 apólices**:

| Classe | Quantidade |
|---|---:|
| `indenizacao` | 12 |
| `alerta` | 1 |
| `conferencia_manual` | 4 |
| `sem_acao` | 23 |
| **Total** | **40** |

A apólice **AGR-0020 (Governador Valadares)** foi classificada como **`alerta` no flow real**. Valores gravados representam **decisões calculadas, não pagamentos realizados**.

## Consultas para auditoria

```powershell
docker exec -it calango-postgres psql -U prefect -d prefect -c "SELECT run_id, data_referencia, status, total, falhas FROM coleta ORDER BY criado_em DESC LIMIT 5;"
docker exec -e PAGER=cat -it calango-postgres psql -P pager=off -U prefect -d prefect -c "SELECT apolice_id, municipio, classe, indenizacao FROM decisao WHERE run_id = '0fa26357-08da-4d3a-8383-9b68cd4e09b5' ORDER BY apolice_id;"
docker exec -it calango-postgres psql -U prefect -d prefect -c "SELECT classe, COUNT(*) FROM decisao WHERE run_id = '0fa26357-08da-4d3a-8383-9b68cd4e09b5' GROUP BY classe ORDER BY classe;"
```

Não excluir coletas antigas: o `run_id` diferencia a carteira de demonstração anterior da carteira oficial.

## Testes e falha controlada

Os testes unitários `test_indenizacao`, `test_limite_e_alerta` e `test_manual_prioritaria` passaram (**3 passed**). Para executar a pasta local `tests` na imagem do worker:

```powershell
docker compose -f docker-compose.worker.yml run --rm --no-deps -v "${PWD}/tests:/opt/prefect/tests:ro" prefect-worker sh -c "python -m pip install pytest && python -m pytest -v /opt/prefect/tests"
```

Também foi executado o flow independente `demonstracao-alerta-calango` com dados simulados para testar os limites da regra: 100/4,99 e 120/4 produziram `alerta`; 120,01/4 e 110/5 produziram `sem_acao`. **O flow real com a carteira oficial também produziu um alerta**, conforme logs e auditoria.

Um teste anterior com chave inválida gerou HTTP 401, retries esgotados e coleta `Failed` (cinco municípios da carteira demonstrativa). O PostgreSQL não registrou decisões associadas à coleta com falha. A Automation está configurada para disparar somente em `Completed`. O teste de falha foi feito com a carteira de demonstração e está identificado como tal nas evidências; não deve ser apresentado como falha da carteira oficial.

## Evidências e publicação

O arquivo **`evidencias.pdf`** reúne infraestrutura, Secret Block mascarado, agendamento e timezone, Automation, coleta concorrente oficial, indenização e alerta real, testes e auditoria. As capturas de falha anterior são identificadas como teste com a carteira demonstrativa.

Antes de publicar no GitHub, confirme que `carteira.csv` é a versão oficial adaptada, que o PDF e este README estão na raiz e que nenhuma chave ou senha real foi versionada. Poste no Canvas o **link do repositório Git**.

## Atualizar ou desligar

Após modificar flows ou CSV, reconstrua a imagem e reinicie os workers; execute novamente `deploy.py` se modificar deployments:

```powershell
docker compose -f docker-compose.worker.yml build
docker compose -f docker-compose.worker.yml up -d --scale prefect-worker=3
docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py

# Encerrar sem remover volumes
docker compose -f docker-compose.worker.yml down
docker compose -f docker-compose.scheduler.yml down
```

## Limitações e segurança

Credenciais de PostgreSQL presentes no Compose são somente para laboratório local; não expor servidor na internet. Em produção, adotar secrets externos, TLS, backups, controle de acesso, rate limiting, retenção/imutabilidade da auditoria e idempotência de pagamentos. A comparação de temperaturas não verifica independentemente a chuva. Dados operacionais são mantidos no PostgreSQL, não em Prefect Variables.

## Referências

- [Prefect: deployments](https://docs.prefect.io/v3/concepts/deployments)
- [Prefect: schedules](https://docs.prefect.io/v3/concepts/schedules)
- [Open-Meteo Forecast API](https://open-meteo.com/en/docs)
- [OpenWeatherMap Current Weather](https://openweathermap.org/current)
