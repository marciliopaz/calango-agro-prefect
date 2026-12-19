from datetime import date, timedelta
from uuid import uuid4

import requests
from prefect import flow, task, get_run_logger
from prefect.blocks.system import Secret
from prefect.runtime import flow_run

from flows.core import hoje, ler_carteira, salvar_coleta


@task(retries=2, retry_delay_seconds=5, name='capturar-municipio')
def capturar_municipio(municipio, dia):
    """Uma task por municipio, com retries do Prefect e sem URLs sensiveis nos erros."""
    lat, lon = municipio['latitude'], municipio['longitude']
    api_key = Secret.load('api-key-clima').get()
    try:
        # API Forecast retorna datas locais com past_days=30 e forecast_days=7.
        rsp = requests.get('https://api.open-meteo.com/v1/forecast', params={
            'latitude': lat, 'longitude': lon, 'past_days': 30, 'forecast_days': 7,
            'daily': 'precipitation_sum', 'current': 'temperature_2m',
            'timezone': 'America/Sao_Paulo'}, timeout=25)
        if rsp.status_code != 200:
            raise RuntimeError(f'Open-Meteo HTTP {rsp.status_code}')
        payload = rsp.json()
        datas = payload['daily']['time']
        chuvas = payload['daily']['precipitation_sum']
        if len(datas) != len(chuvas) or any(x is None for x in chuvas):
            raise ValueError('Serie de chuva Open-Meteo incompleta')
        inicio = (date.fromisoformat(dia) - timedelta(days=30)).isoformat()
        fim = (date.fromisoformat(dia) - timedelta(days=1)).isoformat()
        fim_previsao = (date.fromisoformat(dia) + timedelta(days=6)).isoformat()
        hist = [float(v) for d, v in zip(datas, chuvas) if inicio <= d <= fim]
        prev = [float(v) for d, v in zip(datas, chuvas) if dia <= d <= fim_previsao]
        if len(hist) != 30 or len(prev) != 7 or any(v < 0 for v in hist + prev):
            raise ValueError('Janela de precipitacao incompleta/invalida')
        # NUNCA usar raise_for_status(), nem registrar response.request.url.
        rsp2 = requests.get('https://api.openweathermap.org/data/2.5/weather', params={
            'lat': lat, 'lon': lon, 'units': 'metric', 'appid': api_key}, timeout=25)
        if rsp2.status_code != 200:
            raise RuntimeError(f'OpenWeatherMap HTTP {rsp2.status_code}')
        temperatura_a = float(payload['current']['temperature_2m'])
        temperatura_b = float(rsp2.json()['main']['temp'])
        if not (-100 < temperatura_a < 70 and -100 < temperatura_b < 70):
            raise ValueError('Temperatura inesperada')
        return {'municipio': municipio['municipio'], 'status': 'ok',
                'chuva_30d_mm': round(sum(hist), 3), 'previsao_7d_mm': round(sum(prev), 3),
                'temp_open_meteo_c': temperatura_a, 'temp_openweathermap_c': temperatura_b,
                'diferenca_c': round(abs(temperatura_a - temperatura_b), 3),
                'suspeito': abs(temperatura_a - temperatura_b) > 3,
                'historico_diario': [{'data': d, 'mm': v} for d, v in zip(datas, chuvas) if inicio <= d <= fim],
                'previsao_diaria': [{'data': d, 'mm': v} for d, v in zip(datas, chuvas) if dia <= d <= fim_previsao]}
    except requests.RequestException:
        # Excecoes requests podem carregar URL com appid. Nao repassar detalhes.
        raise RuntimeError('Erro de comunicacao com API meteorologica') from None
    except (KeyError, ValueError, TypeError, IndexError):
        raise RuntimeError('Resposta meteorologica invalida/incompleta') from None


@flow(name='coleta-calango', log_prints=False)
def coleta_climatica():
    log = get_run_logger()
    dia = hoje()
    carteira, municipios, hash_carteira = ler_carteira()
    # O Secret e carregado dentro de cada task para NUNCA virar parametro persistido pelo Prefect.
    futures = [capturar_municipio.submit(m, dia) for m in municipios]
    resultados = []
    falhas = 0
    for m, f in zip(municipios, futures):
        try:
            r = f.result()
            resultados.append(r)
            if r['suspeito']:
                log.warning('MUNICIPIO SUSPEITO: %s | diferenca %.2f C', m['municipio'], r['diferenca_c'])
        except Exception:
            falhas += 1
            resultados.append({'municipio': m['municipio'], 'status': 'falha', 'suspeito': False})
            log.error('FALHA de coleta: %s (sem detalhes sensiveis)', m['municipio'])
    total = len(municipios)
    status = 'falha_geral' if falhas / total > 0.20 else 'sucesso'
    run_id = str(flow_run.id or uuid4())
    salvar_coleta(run_id, dia, hash_carteira, resultados, carteira, falhas, status)
    log.info('Coleta %s | total=%d falhas=%d (%.1f%%) | auditoria run_id=%s',
             status, total, falhas, 100 * falhas / total, run_id)
    if status != 'sucesso':
        raise RuntimeError('Falha geral: mais de 20% dos municipios nao foram coletados')
    return {'data_referencia': dia, 'run_id': run_id}
