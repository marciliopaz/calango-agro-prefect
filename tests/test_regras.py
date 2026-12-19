import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from flows.core import classificar

BASE = dict(apolice_id='A', municipio='X', limite_chuva_mm='100', valor_segurado='1000', fator='0.3')

def clima(chuva=100, previsao=0, suspeito=False):
    return dict(status='ok', chuva_30d_mm=chuva, previsao_7d_mm=previsao, suspeito=suspeito)

def test_indenizacao():
    r = classificar(BASE, clima(99))
    assert (r['classe'], r['indenizacao']) == ('indenizacao', '300.00')

def test_limite_e_alerta():
    assert classificar(BASE, clima(100, 4.99))['classe'] == 'alerta'
    assert classificar(BASE, clima(120, 4))['classe'] == 'alerta'
    assert classificar(BASE, clima(120.01, 4))['classe'] == 'sem_acao'
    assert classificar(BASE, clima(110, 5))['classe'] == 'sem_acao'

def test_manual_prioritaria():
    assert classificar(BASE, clima(1, 0, True))['classe'] == 'conferencia_manual'
    assert classificar(BASE, {'status': 'falha'})['classe'] == 'conferencia_manual'
