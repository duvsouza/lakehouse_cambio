"""Testes da extração (sem rede e sem Spark): retry, validação, hash e snapshots imutáveis."""

from datetime import date, datetime, timezone

import pytest

from cambio import extracao as ex


class Resp:
    def __init__(self, status, text=""):
        self.status_code = status
        self.text = text


def sequencia(*status):
    it = iter(status)
    chamadas = []

    def get(url, timeout):
        chamadas.append(url)
        return Resp(next(it))

    return get, chamadas


def boletim(data_hora, tipo="Fechamento", venda=5.0):
    return {"dataHoraCotacao": data_hora, "tipoBoletim": tipo, "cotacaoCompra": venda - 0.0006, "cotacaoVenda": venda}


# ---- retry -----------------------------------------------------------------------------------------------

def test_retry_em_429_e_5xx_ate_sucesso():
    get, chamadas = sequencia(429, 503, 200)
    esperas = []
    r = ex.chamar(get, "u", espera_base=1, dormir=esperas.append)
    assert r.status_code == 200
    assert len(chamadas) == 3
    assert esperas == [1, 2]  # backoff exponencial


def test_4xx_falha_na_hora_sem_retry():
    get, chamadas = sequencia(400)
    with pytest.raises(ex.ErroDePedido):
        ex.chamar(get, "u", dormir=lambda s: None)
    assert len(chamadas) == 1


def test_desiste_depois_de_n_tentativas():
    get, _ = sequencia(500, 500, 500)
    with pytest.raises(RuntimeError, match="3 tentativas"):
        ex.chamar(get, "u", tentativas=3, dormir=lambda s: None)


# ---- janelas ---------------------------------------------------------------------------------------------

def test_janela_nao_passa_de_hoje():
    assert ex.janela_do_mes(2025, 2, hoje=date(2026, 1, 1)) == (date(2025, 2, 1), date(2025, 2, 28))
    assert ex.janela_do_mes(2026, 12, hoje=date(2026, 12, 10)) == (date(2026, 12, 1), date(2026, 12, 10))


def test_meses_do_ano():
    assert ex.meses_do_ano(2025, hoje=date(2026, 12, 10)) == list(range(1, 13))
    assert ex.meses_do_ano(2026, hoje=date(2026, 3, 5)) == [1, 2, 3]
    assert ex.meses_do_ano(2027, hoje=date(2026, 3, 5)) == []


def test_url_tem_moeda_datas_e_limite():
    url = ex.montar_url("EUR", date(2025, 1, 1), date(2025, 1, 31))
    assert "@moeda='EUR'" in url and "'01-01-2025'" in url and "'01-31-2025'" in url and "$top=1000" in url


# ---- validação -------------------------------------------------------------------------------------------

def test_validacao_aceita_mes_correto():
    ex.validar_resposta([boletim("2025-04-23 13:06:30.443")], 2025, 4)


def test_validacao_recusa_resposta_no_limite():
    with pytest.raises(ValueError, match="paginar"):
        ex.validar_resposta([boletim("2025-04-23 10:00:00")] * 3, 2025, 4, limite=3)


def test_validacao_recusa_data_fora_do_mes():
    with pytest.raises(ValueError, match="fora da janela"):
        ex.validar_resposta([boletim("2025-05-02 10:00:00")], 2025, 4)


# ---- hash e snapshots imutáveis --------------------------------------------------------------------------

def test_hash_ignora_ordem_e_detecta_mudanca():
    a, b = boletim("2025-04-23 10:00:00", "Abertura"), boletim("2025-04-23 13:00:00")
    assert ex.hash_conteudo([a, b]) == ex.hash_conteudo([b, a])
    corrigido = dict(b, cotacaoVenda=5.01)  # revisão com o MESMO horário
    assert ex.hash_conteudo([a, b]) != ex.hash_conteudo([a, corrigido])


def test_nome_snapshot_ordena_pelo_horario():
    h = "ab" * 32
    n1 = ex.nome_snapshot(datetime(2026, 12, 10, 9, 0, tzinfo=timezone.utc), h)
    n2 = ex.nome_snapshot(datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc), "cd" * 32)
    assert n1 == "20261210T090000Z_abababababab.json"
    assert ex.ultimo_snapshot([n2, n1, "_schema"]) == n2


def test_reexecucao_sem_mudanca_nao_grava():
    h = ex.hash_conteudo([boletim("2025-04-23 13:00:00")])
    ultimo = ex.nome_snapshot(datetime(2026, 12, 10, tzinfo=timezone.utc), h)
    assert ex.precisa_gravar(h, ultimo) is False


def test_revisao_grava_snapshot_novo():
    antigo = ex.hash_conteudo([boletim("2025-04-23 13:00:00", venda=5.0)])
    novo = ex.hash_conteudo([boletim("2025-04-23 13:00:00", venda=5.01)])
    ultimo = ex.nome_snapshot(datetime(2026, 12, 10, tzinfo=timezone.utc), antigo)
    assert ex.precisa_gravar(novo, ultimo) is True
    assert ex.precisa_gravar(novo, None) is True
