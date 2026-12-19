from prefect import flow, get_run_logger
from flows.core import classificar, salvar_decisoes, ultima_coleta_sucesso


@flow(name='indenizacao-calango', log_prints=False)
def processar_indenizacoes():
    log = get_run_logger()
    run_id, dia, dados, carteira = ultima_coleta_sucesso()
    por_municipio = {r['municipio']: r for r in dados}
    decisoes = [classificar(a, por_municipio.get(a['municipio'])) for a in carteira]
    salvar_decisoes(run_id, dia, decisoes)
    for d in decisoes:
        if d['classe'] in ('indenizacao', 'alerta', 'conferencia_manual'):
            log.info('%s | apolice=%s municipio=%s indenizacao=R$ %s',
                     d['classe'].upper(), d['apolice_id'], d['municipio'], d['indenizacao'])
    totais = {classe: sum(d['classe'] == classe for d in decisoes) for classe in
              ('indenizacao', 'alerta', 'conferencia_manual', 'sem_acao')}
    log.info('Data=%s coleta_run_id=%s totais=%s', dia, run_id, totais)
    return {'data_referencia': dia, 'coleta_run_id': run_id, 'totais': totais}
