"""
Grava em sinal_historico os sinais do dia da Sinais do Dia (v1.3 "Aparece desde").

Usa a MESMA montagem da tela (sinais_dia.sinais_hoje_para_historico ->
sinais_da_loja_hoje): a regra dos sinais é escrita uma vez só. Grava os sinais
ANTES do Ciente, com upsert pela chave (data + marketplace + loja + regra +
objeto): rodar de novo no mesmo dia só atualiza.

Roda:
  - todo dia às 12h de Brasília no GitHub Actions do repo Sistema-nala
    (.github/workflows/sinais_historico.yml); não grava antes das 10h de
    Brasília (as coletas do dia podem não ter rodado);
  - RODADA ATRASADA (13/12/2026): o GitHub soltava a agenda das 12h só na
    madrugada seguinte (22h a 04h); antes das 10h ela saía sem gravar e o dia
    ficava vazio (07/12 e 09 a 12/12). Agora, antes das 10h, ela grava ONTEM no
    marketplace que ficou sem nenhum sinal (mesmas ressalvas do backfill); o
    marketplace que já tem sinal de ontem não é mexido;
  - backfill pelo GitHub (Actions > "Sinais do Dia - historico diario" > Run
    workflow, campos desde/ate em AAAA-MM-DD), que roda o mesmo que:
        python jobs/historico_sinais.py --desde 2026-09-06 --ate 2026-10-06
    Ressalvas do backfill: usa a venda como está hoje (já sem os cancelamentos
    posteriores) e a ligação anúncio × estoque atual; foto de estoque, ads,
    config e saúde são as do dia. "Carga pendente" e "upload atrasado" saem
    das datas de HOJE (SQL_FRESCOR: última gravação/último upload), não das
    do dia do backfill — efeito pequeno: no passado a carga já tinha entrado,
    e a Litstore só é comparada até o último upload, que é posterior.

Conexão: SINAIS_HIST_DB_URL (usuário sinais_historico, permissão mínima).

REPO PÚBLICO: os logs do Actions são públicos. Este script só imprime datas e
CONTAGENS ("gravou N sinais em M lojas"). Nada de SKU, produto, R$, nome de
loja, mensagem de erro do banco (pode trazer dado) nem stack: em falha imprime
só o TIPO do erro e sai com código 1.
"""

import argparse
import os
import sys
from datetime import date, datetime, timedelta

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, RAIZ)

import sinais_dia as sd  # noqa: E402

HORA_MINIMA = 10                 # antes das 10h de Brasília não grava (coletas pendentes)
MARKETPLACES = (sd.MARKETPLACE, sd.SHOPEE)


class _Engine:
    """O mínimo que sinais_dia usa de um engine: raw_connection()."""

    def __init__(self, url):
        self._url = url

    def raw_connection(self):
        import psycopg2
        return psycopg2.connect(self._url, connect_timeout=20)


def _data(texto):
    return datetime.strptime(texto, '%Y-%m-%d').date()


def dias_para_gravar(agora, desde=None, ate=None, ontem_gravado=True):
    """[datas]. Sem --desde: o dia de hoje (Brasília); antes das HORA_MINIMA,
    ontem se ontem não foi gravado (rodada atrasada), senão []. Com --desde: de
    desde até `ate` (padrão: ontem)."""
    hoje = agora.date()
    if desde is None:
        if agora.hour >= HORA_MINIMA:
            return [hoje]
        return [] if ontem_gravado else [hoje - timedelta(days=1)]
    fim = ate or (hoje - timedelta(days=1))
    if fim >= hoje:
        fim = hoje - timedelta(days=1)
    n = (fim - desde).days
    return [desde + timedelta(days=i) for i in range(n + 1)] if n >= 0 else []


def mkts_gravados(engine, dia):
    """Marketplaces que já têm algum sinal do dia em sinal_historico."""
    conn = engine.raw_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT DISTINCT marketplace FROM sinal_historico WHERE data = %s", (dia,))
        return {r[0] for r in cur.fetchall()}
    finally:
        conn.close()


def gravar_dia(engine, dia, mkt):
    """(sinais gravados, lojas lidas, sem_projecao) de um dia num marketplace."""
    sinais, n_lojas, sem_projecao = sd.sinais_hoje_para_historico(engine, dia, mkt)
    conn = engine.raw_connection()
    try:
        n = sd.gravar_historico(conn, sinais, dia, mkt)
    finally:
        conn.close()
    return n, n_lojas, sem_projecao


def main(argv=None, agora=None, engine=None, saida=print):
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[1])
    ap.add_argument('--desde', type=_data, help='backfill: primeiro dia (AAAA-MM-DD)')
    ap.add_argument('--ate', type=_data, help='backfill: último dia (padrão: ontem)')
    args = ap.parse_args(argv)

    agora = agora or datetime.now(sd.BRT)
    cedo = args.desde is None and agora.hour < HORA_MINIMA
    if engine is None and (cedo or dias_para_gravar(agora, args.desde, args.ate)):
        url = os.environ.get('SINAIS_HIST_DB_URL')
        if not url:
            saida("Falta a variável SINAIS_HIST_DB_URL.")
            return 2
        engine = _Engine(url)
    mkts = MARKETPLACES
    if cedo:
        try:
            ja = mkts_gravados(engine, agora.date() - timedelta(days=1))
        except Exception as e:  # noqa: BLE001 — só o TIPO: repo público
            saida(f"Não consegui ver se ontem foi gravado ({type(e).__name__}).")
            return 1
        mkts = tuple(m for m in MARKETPLACES if m not in ja)
    dias = dias_para_gravar(agora, args.desde, args.ate, ontem_gravado=not mkts)
    if not dias:
        saida(f"Nada a gravar ({agora:%d/%m %H:%M} de Brasília; o job grava a partir das "
              f"{HORA_MINIMA}h" + (", e ontem já está gravado)." if cedo else ")."))
        return 0
    if cedo:
        saida(f"Rodada atrasada: ontem ({dias[0]:%d/%m}) estava sem sinais em {len(mkts)} "
              f"marketplace(s), gravando ontem.")

    total = 0
    for dia in dias:
        for mkt in mkts:
            try:
                n, n_lojas, sem_projecao = gravar_dia(engine, dia, mkt)
            except Exception as e:  # noqa: BLE001 — só o TIPO: repo público
                saida(f"{dia:%d/%m/%Y} {sd.MARKETPLACES[mkt]['aba']}: falhou "
                      f"({type(e).__name__}). Nada gravado deste dia/marketplace.")
                return 1
            total += n
            saida(f"{dia:%d/%m/%Y} {sd.MARKETPLACES[mkt]['aba']}: gravou {n} sinais em "
                  f"{n_lojas} lojas."
                  + (" Sem a projeção do Performance: amarelo fora." if sem_projecao else ""))
    saida(f"Pronto: {total} sinais em {len(dias)} dia(s).")
    return 0


if __name__ == '__main__':
    sys.exit(main())
