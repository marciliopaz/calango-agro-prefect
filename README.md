# Calango Agro | Atividade 03 - Prefect

Projeto-base para a disciplina de Orquestração de Workflows, inspirado na **Parte 2 (distribuído)** do Laboratório Encontro 05. Código dos flows dentro da imagem dos workers, **Prefect 3.7.6**, Postgres, pool Process e workers distribuídos em containers.

> **IMPORTANTE:** o `carteira.csv` aqui é **DIDÁTICO/ILUSTRATIVO**. O enunciado menciona um arquivo fornecido, mas ele não acompanhou o conteúdo disponível. **Substitua o CSV pela carteira oficial do professor antes da entrega.** Os exemplos de coordenadas, limites e valores não representam apólices reais. Adapte só a estrutura de colunas caso o arquivo do professor use cabeçalhos diferentes.

## Arquitetura

- `prefect-server` (UI e API) + `postgres` persistente + `prefect-init` (cria `calango-pool`).
- Três containers `prefect-worker` idênticos, imagem própria `Dockerfile.worker` com **código embutido**.
- Deployment `coleta-calango/coleta-diaria`: agenda 06:00 `America/Sao_Paulo`, uma task `.submit()` **por município único** e retries=2.
- Coleta chama Open-Meteo (chuva passada + prevista e temperatura atual) e OpenWeatherMap (temperatura atual), marca suspeitos se diferença >3 graus Celsius, continua sobre falhas locais, **falha o flow se >20%** dos municípios falharem.
- Registros de coleta e decisão são persistidos em **tabelas Postgres** (`coleta`, `decisao`), indexados por data e run_id, contendo snapshot da carteira, chuva diária e decisão. Qualquer container conectado ao Postgres pode acessá-los.
- **Automation pela UI**, Flow run state `coleta-calango` -> Completed, Run deployment `indenizacao-calango/indenizacao-por-automation`. Nenhuma chamada direta entre flows. A indenização utiliza a coleta de sucesso mais recente armazenada no banco. Sem agendamento no deployment de indenização.

### Limitação relevante de correlação

A Automation baseada somente em estado Completed **não transmite run_id**. O flow downstream escolhe a coleta bem-sucedida mais recente. Isso atende à demonstração executada sequencialmente; caso haja coletas simultâneas ou processamento atrasado, a automação pode escolher outro lote. Para produção, implementar evento customizado com run_id na payload e parâmetros na Action, ou uma fila transacional por lote. Não executar manualmente indenização sem a coleta correspondente.

### Semântica de datas da API

A coleta usa `past_days=30`, `forecast_days=7`, `daily=precipitation_sum`, `current=temperature_2m`, `timezone=America/Sao_Paulo`. Filtra **exatamente D-30 até D-1** para histórico e **D até D+6** na previsão, verificando cardinalidades 30 e 7. A execução é projetada para a data corrente. Como o endpoint `/v1/forecast` serve previsão atual, uma execução retroativa precisaria acessar uma fonte histórica apropriada e não deve ser tratada como recuperação genuína de uma previsão antiga.

## Pré-requisitos

- Docker Desktop com Docker Compose.
- Chave ativa do OpenWeatherMap. **Nunca adicionar a chave ao repositório ou aos logs.**
- Portas 4200 livres; parte local do laboratório deve estar desligada.
- Terminal PowerShell ou equivalente; comandos abaixo partem da raiz deste projeto.

## Como executar (PowerShell)

1. Subir a API com Postgres e o inicializador:

   ```powershell
   docker compose -f docker-compose.scheduler.yml up -d
   docker compose -f docker-compose.scheduler.yml ps -a
   ```

2. Abrir [http://localhost:4200](http://localhost:4200). Em **Blocks > Add Block > Secret**, criar **`api-key-clima`** com sua API key de OpenWeatherMap. Verificar que o valor aparece mascarado. Não colocar em `.env` ou no shell. Em **Work Pools**, conferir `calango-pool`.

3. Substituir `carteira.csv` pelos dados oficiais. Manter uma coluna `apolice_id` única e os cabeçalhos do exemplo ou adaptar `flows/core.py` para os cabeçalhos oficiais. Salvar **antes** do build.

4. Construir, implantar e subir três workers:

   ```powershell
   docker compose -f docker-compose.worker.yml build
   docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py
   docker compose -f docker-compose.worker.yml up -d --scale prefect-worker=3
   docker compose -f docker-compose.worker.yml ps
   ```

5. Em **Work Pools > calango-pool > Workers**, verificar os três `Online`. Conferir em **Deployments** `coleta-diaria` com `0 6 * * *` e `America/Sao_Paulo`; o deployment `indenizacao-por-automation` não deve ter schedule.

6. Criar a **Automation** na UI (sem mexer no código):
   - **Automations > Add Automation**.
   - Trigger Template: **Flow run state**; Flows = `coleta-calango`; Enters = **Completed** (e **não** All run states).
   - Action: **Run a deployment**; selecionar `indenizacao-calango / indenizacao-por-automation`.
   - Nome: `Coleta concluida -> indenizacao`. Salvar e verificar ativa.

7. Em **Deployments > coleta-diaria > Run > Quick run**, executar apenas a coleta. Conferir na UI o fan-out de tasks, as falhas/suspeitas no log e uma segunda flow run disparada pela Automation. O arquivo de carteira didático pode produzir tanto indenizações quanto nenhum alerta conforme clima real do dia; **não inventar evidências**.

8. Consultar os dados de auditoria:

   ```powershell
   docker exec -it calango-postgres psql -U prefect -d prefect -c "SELECT run_id,data_referencia,status,total,falhas FROM coleta ORDER BY criado_em DESC LIMIT 5;"
   docker exec -it calango-postgres psql -U prefect -d prefect -c "SELECT data_referencia,apolice_id,municipio,classe,indenizacao FROM decisao ORDER BY data_referencia DESC,apolice_id LIMIT 30;"
   ```

9. Demonstrar a falha geral para a evidência: **temporariamente** trocar o valor do mesmo `Secret Block` por uma chave inválida (apenas pela UI), disparar outra coleta, observar retries, flow Failed e ausência de nova run de indenização associada. Restaurar depois a chave verdadeira. **Não mostrar nem fotografar a chave em texto aberto.** Com muitos municípios, atenção à cota da API e aos retries.

10. Se alterar qualquer flow ou o CSV, reconstruir **imagem + workers + deploy**:

    ```powershell
    docker compose -f docker-compose.worker.yml build
    docker compose -f docker-compose.worker.yml up -d --scale prefect-worker=3
    docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py
    ```

11. Desligar sem remover volumes:

    ```powershell
    docker compose -f docker-compose.worker.yml down
    docker compose -f docker-compose.scheduler.yml down
    ```

## Regras de negócio

Para cada apólice, após validar o município:

1. Falha na coleta ou `abs(temp_open_meteo - temp_openweathermap) > 3`: `conferencia_manual` com R$ 0,00, **sem indenização nem alerta**.
2. `chuva_30d < limite`: `indenizacao = valor_segurado * fator`, 2 casas decimais.
3. `limite <= chuva_30d <= 1.2*limite` **e** `previsao_7d < 5`: `alerta`.
4. Senão: `sem_acao`.

Um município é consultado só uma vez mesmo com múltiplas apólices. Erro individual após retries não bloqueia os demais; resultado é salvo, mas se o número de municípios com falha é **estritamente maior** que 20% do total, o flow lança erro após gravar a auditoria. A Automation só dispara se a run terminou `Completed`.

## Situação problema -> decisão -> justificativa

| Problema | Decisão | Por quê |
|---|---|---|
| Lentidão com 400 municípios | `.submit()` do Prefect, uma task por município | Concorrência de chamadas I/O por run; workers distribuem **flow runs**, não necessariamente tarefas individuais de uma mesma run. |
| Erro isola toda a execução | `retries=2`, tratamento individual e limiar >20% | Evita interrupção por falha pontual, mas sinaliza falha sistêmica. |
| Notebook desligado | Server e workers em Docker, schedule 06:00 | Execução não depende de sessão do analista (desde que Docker/host estejam ligados). |
| Estação com 0 mm | Duas temperaturas e conferência manual da divergência | Reduz risco, **não comprova integridade da chuva**: seriam necessárias validações adicionais ou segunda medição de precipitação para produção. |
| Sem prova de decisão | Snapshot e resultados por run_id/data no Postgres persistente | Reconstitui entradas observadas e classificação; para larga escala, considerar retenção e imutabilidade. |
| Chave exposta | Prefect Secret Block + exceções sanitizadas | Chave não fica no Git nem nos parâmetros das tasks e não é mostrada na URL dos erros. |

## Evidências exigidas para Canvas

O PDF **`evidencias.pdf` precisa ser capturado no seu ambiente real**. Cole prints em um editor (Word, LibreOffice, etc.) e exporte para PDF:

- Server, Postgres, workers rodando; Work Pool com worker(s) Online.
- Secret Block mascarado.
- Coleta agendada às 06:00 com timezone America/Sao_Paulo.
- Uma run de coleta, tasks paralelas, logs de suspeitos/falhas; se nenhum ocorrer de forma natural, descrever e executar teste controlado claramente identificado (não adulterar evidência).
- Automation ativa, run de indenização disparada por ela, logs de indenizações e alertas (quando os dados reais satisfizerem as regras).
- Teste com chave inválida: coleta Failed e sem nova indenização.
- Consultas SQL do Postgres com data, run_id, JSON de coleta e decisões persistidas.

## Testes de regras

```powershell
# se tiver Python local e dependencias instaladas
pip install -r requirements-dev.txt
python -m pytest -q
```

Ainda **não foram executados testes integrados reais** contra suas APIs, seu Docker ou seu Secret Block. Os testes unitários são para os limiares e a prioridade da conferência manual.

## Observações de segurança e produção

A credencial de Postgres neste Compose é **somente para laboratório local**; não publicar o servidor na internet. Para implantação real, configurar senha forte por secret externo, acesso reduzido, backups, TLS, quotas e rate-limiting. Uma API com chave inválida gera várias tentativas; evitar volume excessivo. O limite de 5.000 caracteres de Prefect Variables é respeitado porque os dados operacionais ficam no Postgres, não em Variables.

## Referências

- Material da disciplina: *Atividade 03 - Prefect*, *Laboratório Encontro 05 - Prefect*, *Encontro 05 - Orquestração de Workflow*.
- [Prefect: deployments](https://www.prefect.io/docs/v3/concepts/deployments)
- [Prefect: schedules](https://www.prefect.io/docs/v3/concepts/schedules)
- [Open-Meteo Forecast API](https://open-meteo.com/en/docs)
- [OpenWeatherMap Current Weather](https://openweathermap.org/current)
