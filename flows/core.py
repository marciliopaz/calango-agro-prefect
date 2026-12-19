import csv
import hashlib
import json
import math
import os
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import Json

TZ = ZoneInfo('America/Sao_Paulo')
CARTEIRA = Path('/opt/prefect/carteira.csv')


def hoje():
    return datetime.now(TZ).date().isoformat()


def conexao():
    return psycopg2.connect(os.environ['AUDIT_DATABASE_URL'])


def ler_carteira():
    obrigatorios = {'apolice_id', 'municipio', 'latitude', 'longitude', 'cultura', 'limite_chuva_mm', 'valor_segurado', 'fator'}
    with CARTEIRA.open(encoding='utf-8-sig', newline='') as arq:
        leitor = csv.DictReader(arq)
        if not leitor.fieldnames or not obrigatorios.issubset(leitor.fieldnames):
            raise ValueError('Cabecalho de carteira.csv incompativel; confira README.')
        linhas = list(leitor)
    if not linhas:
        raise ValueError('carteira.csv vazia')
    ids = set()
    municipios = {}
    for r in linhas:
        pid = r['apolice_id'].strip()
        nome = r['municipio'].strip()
        if not pid or pid in ids or not nome:
            raise ValueError('ID de apolice duplicado/vazio ou municipio vazio')
        ids.add(pid)
        try:
            lat, lon = float(r['latitude']), float(r['longitude'])
            limite = Decimal(r['limite_chuva_mm'])
            valor, fator = Decimal(r['valor_segurado']), Decimal(r['fator'])
        except Exception as exc:
            raise ValueError(f'Dados numericos invalidos na apolice {pid}') from None
        if not (-90 <= lat <= 90 and -180 <= lon <= 180 and limite > 0 and valor >= 0 and fator >= 0):
            raise ValueError(f'Valores fora dos limites na apolice {pid}')
        ponto = (lat, lon)
        if nome in municipios and municipios[nome] != ponto:
            raise ValueError(f'Coordenadas divergentes para municipio {nome}')
        municipios[nome] = ponto
        r.update(apolice_id=pid, municipio=nome, latitude=lat, longitude=lon,
                 limite_chuva_mm=str(limite), valor_segurado=str(valor), fator=str(fator))
    digest = hashlib.sha256(CARTEIRA.read_bytes()).hexdigest()
    return linhas, [{'municipio': k, 'latitude': v[0], 'longitude': v[1]}
                    for k, v in municipios.items()], digest


def inicializar():
    with conexao() as conn, conn.cursor() as cur:
        cur.execute('''CREATE TABLE IF NOT EXISTS coleta (
            run_id TEXT PRIMARY KEY, data_referencia DATE NOT NULL,
            criado_em TIMESTAMPTZ NOT NULL DEFAULT now(),
            carteira_sha256 TEXT NOT NULL, status TEXT NOT NULL,
            total INT NOT NULL, falhas INT NOT NULL, dados JSONB NOT NULL,
            carteira JSONB NOT NULL)''')
        cur.execute('''CREATE TABLE IF NOT EXISTS decisao (
            run_id TEXT NOT NULL, apolice_id TEXT NOT NULL,
            data_referencia DATE NOT NULL, municipio TEXT NOT NULL,
            classe TEXT NOT NULL, indenizacao NUMERIC(16,2) NOT NULL,
            detalhes JSONB NOT NULL, PRIMARY KEY(run_id, apolice_id))''')


def salvar_coleta(run_id, dia, hash_carteira, resultado, carteira, falhas, status):
    inicializar()
    with conexao() as conn, conn.cursor() as cur:
        cur.execute('''INSERT INTO coleta
            (run_id,data_referencia,carteira_sha256,status,total,falhas,dados,carteira)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s)''',
            (run_id, dia, hash_carteira, status, len(resultado), falhas, Json(resultado), Json(carteira)))


def ultima_coleta_sucesso():
    inicializar()
    with conexao() as conn, conn.cursor() as cur:
        cur.execute('''SELECT run_id, data_referencia::text, dados, carteira
                       FROM coleta WHERE status='sucesso'
                       ORDER BY criado_em DESC, run_id DESC LIMIT 1''')
        r = cur.fetchone()
    if not r:
        raise RuntimeError('Nenhuma coleta com sucesso disponivel')
    return r


def salvar_decisoes(run_id, dia, decisoes):
    with conexao() as conn, conn.cursor() as cur:
        for d in decisoes:
            cur.execute('''INSERT INTO decisao
                (run_id,apolice_id,data_referencia,municipio,classe,indenizacao,detalhes)
                VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (run_id,apolice_id)
                DO UPDATE SET classe=EXCLUDED.classe, indenizacao=EXCLUDED.indenizacao,
                              detalhes=EXCLUDED.detalhes''',
                (run_id, d['apolice_id'], dia, d['municipio'], d['classe'],
                 d['indenizacao'], Json(d)))


def classificar(apolice, clima):
    base = {'apolice_id': apolice['apolice_id'], 'municipio': apolice['municipio']}
    if not clima or clima['status'] != 'ok':
        return {**base, 'classe': 'conferencia_manual', 'indenizacao': '0.00', 'motivo': 'falha na coleta'}
    if clima['suspeito']:
        return {**base, 'classe': 'conferencia_manual', 'indenizacao': '0.00', 'motivo': 'temperaturas divergentes'}
    chuva = Decimal(str(clima['chuva_30d_mm']))
    previsao = Decimal(str(clima['previsao_7d_mm']))
    limite = Decimal(apolice['limite_chuva_mm'])
    base.update(chuva_30d_mm=str(chuva), previsao_7d_mm=str(previsao), limite_mm=str(limite))
    if chuva < limite:
        valor = (Decimal(apolice['valor_segurado']) * Decimal(apolice['fator'])).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)
        return {**base, 'classe': 'indenizacao', 'indenizacao': str(valor)}
    if limite <= chuva <= limite * Decimal('1.2') and previsao < 5:
        return {**base, 'classe': 'alerta', 'indenizacao': '0.00'}
    return {**base, 'classe': 'sem_acao', 'indenizacao': '0.00'}
