from prefect import flow, get_run_logger
from flows.core import classificar


@flow(name="demonstracao-alerta-calango", log_prints=True)
def demonstracao_alerta():

    logger = get_run_logger()

    apolice = {
        "apolice_id": "TESTE-ALERTA-001",
        "municipio": "Municipio Demonstracao",
        "limite_chuva_mm": "100",
        "valor_segurado": "1000",
        "fator": "0.3"
    }

    cenarios = [
        ("Alerta no limite inferior", 100, 4.99, "alerta"),
        ("Alerta no limite superior", 120, 4, "alerta"),
        ("Acima do limite superior", 120.01, 4, "sem_acao"),
        ("Previsao igual a 5 mm", 110, 5, "sem_acao"),
    ]

    logger.info("INICIO - TESTE CONTROLADO DA REGRA DE ALERTA")
    logger.info("Dados meteorologicos simulados para validacao academica")

    for nome, chuva, previsao, esperado in cenarios:

        clima = {
            "status": "ok",
            "suspeito": False,
            "chuva_30d_mm": chuva,
            "previsao_7d_mm": previsao
        }

        resultado = classificar(apolice, clima)

        logger.info(
            "CENARIO=%s | CHUVA=%s mm | PREVISAO=%s mm | "
            "CLASSIFICACAO=%s | ESPERADO=%s",
            nome,
            chuva,
            previsao,
            resultado["classe"],
            esperado
        )

        assert resultado["classe"] == esperado, (
            f"Falha no cenario: {nome}"
        )

    logger.info("SUCESSO - TODOS OS CENARIOS VALIDADOS")


if __name__ == "__main__":
    demonstracao_alerta()