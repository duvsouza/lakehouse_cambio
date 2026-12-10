"""Extração da API PTAX (Olinda/BCB): chamada com retry, validação e snapshots imutáveis.

Sem dependência de Spark, para ser testado com pytest fora do Databricks.
"""

from __future__ import annotations

import calendar
import hashlib
import json
import time
from datetime import date, datetime, timezone

URL_PTAX = (
    "https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/"
    "CotacaoMoedaPeriodo(moeda=@moeda,dataInicial=@dataInicial,dataFinalCotacao=@dataFinalCotacao)"
)
LIMITE = 1000  # um mês tem ~110 boletins; chegar no limite indica resposta cortada


class ErroDePedido(RuntimeError):
    """4xx diferente de 429: o pedido está errado, não adianta tentar de novo."""


def chamar(get, url: str, tentativas: int = 5, espera_base: float = 1.0, dormir=time.sleep):
    """GET com retry. 200 devolve a resposta; 429 e 5xx esperam espera_base * 2**i e tentam de novo;
    outros códigos falham na hora. `get` é injetado (requests.get) para poder testar sem rede."""
    ultimo = None
    for i in range(tentativas):
        r = get(url, timeout=60)
        if r.status_code == 200:
            return r
        if r.status_code == 429 or r.status_code >= 500:
            ultimo = r.status_code
            dormir(espera_base * 2**i)
            continue
        raise ErroDePedido(f"HTTP {r.status_code}: {r.text[:300]}")
    raise RuntimeError(f"Sem sucesso após {tentativas} tentativas (último HTTP {ultimo})")


def janela_do_mes(ano: int, mes: int, hoje: date | None = None) -> tuple[date, date]:
    """Primeiro e último dia do mês, sem passar de hoje."""
    hoje = hoje or date.today()
    inicio = date(ano, mes, 1)
    fim = min(date(ano, mes, calendar.monthrange(ano, mes)[1]), hoje)
    return inicio, fim


def meses_do_ano(ano: int, hoje: date | None = None) -> list[int]:
    hoje = hoje or date.today()
    if ano > hoje.year:
        return []
    return list(range(1, (12 if ano < hoje.year else hoje.month) + 1))


def montar_url(moeda: str, inicio: date, fim: date, limite: int = LIMITE) -> str:
    return (
        f"{URL_PTAX}?@moeda='{moeda}'&@dataInicial='{inicio:%m-%d-%Y}'"
        f"&@dataFinalCotacao='{fim:%m-%d-%Y}'&$top={limite}&$format=json"
    )


def validar_resposta(valores: list[dict], ano: int, mes: int, limite: int = LIMITE) -> None:
    """Conferências antes de gravar: não chegou no limite (resposta cortada) e todas as datas estão no mês."""
    if len(valores) >= limite:
        raise ValueError(f"{ano}-{mes:02d}: vieram {len(valores)} boletins (= limite {limite}); seria preciso paginar")
    prefixo = f"{ano}-{mes:02d}"
    fora = [v.get("dataHoraCotacao") for v in valores if not str(v.get("dataHoraCotacao", "")).startswith(prefixo)]
    if fora:
        raise ValueError(f"{prefixo}: {len(fora)} boletins fora da janela pedida, ex.: {fora[:3]}")


def hash_conteudo(valores: list[dict]) -> str:
    """SHA-256 dos boletins em forma canônica (ordem das chaves e dos registros não importa)."""
    canonico = sorted(json.dumps(v, sort_keys=True, ensure_ascii=False) for v in valores)
    return hashlib.sha256("\n".join(canonico).encode("utf-8")).hexdigest()


def nome_snapshot(extraido_em: datetime, hash_hex: str) -> str:
    """Nome imutável do arquivo: o horário (UTC) ordena os snapshots e o hash identifica o conteúdo."""
    return f"{extraido_em.astimezone(timezone.utc):%Y%m%dT%H%M%SZ}_{hash_hex[:12]}.json"


def ultimo_snapshot(nomes: list[str]) -> str | None:
    """O snapshot mais recente de uma pasta (os nomes começam pelo horário, então a ordem é alfabética)."""
    snapshots = sorted(n for n in nomes if n.endswith(".json"))
    return snapshots[-1] if snapshots else None


def precisa_gravar(hash_novo: str, nome_ultimo: str | None) -> bool:
    """Grava um snapshot novo só se o conteúdo mudou desde o último. Reexecutar sem mudança não cria arquivo."""
    return nome_ultimo is None or not nome_ultimo.removesuffix(".json").endswith(hash_novo[:12])
