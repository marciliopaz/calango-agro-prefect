from prefect import flow
from prefect.client.schemas.schedules import CronSchedule

POOL = 'calango-pool'

if __name__ == '__main__':
    flow.from_source(source='/opt/prefect', entrypoint='flows/coleta.py:coleta_climatica').deploy(
        name='coleta-diaria', work_pool_name=POOL,
        schedules=[CronSchedule(cron='0 6 * * *', timezone='America/Sao_Paulo')])
    flow.from_source(source='/opt/prefect', entrypoint='flows/indenizacao.py:processar_indenizacoes').deploy(
        name='indenizacao-por-automation', work_pool_name=POOL)
    print('Deployments registrados. Configure a Automation na UI conforme README.')
