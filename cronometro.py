"""
CRONÔMETRO DO APP — onde o Streamlit demora (Mestre, 01/12/2026).

Pedido do Thiago: as gestoras acham o sistema lento; antes de trocar de
hospedagem, medir ONDE está a demora. Cada vez que uma tela é desenhada
(um "rerun" do Streamlit), grava UMA linha em app_tempo:
  - tempo total da tela e quanto disso foi esperando o banco;
  - quantas consultas foram ao banco e a mais lenta (texto cortado);
  - se foi a primeira tela da sessão (abertura do app, "acordar").

Regras:
  - NUNCA derruba nem atrasa o app de forma visível: tudo em try/except,
    e a gravação é uma linha só, no fim da tela.
  - A consulta do próprio cronômetro não entra na conta.
  - Sem a tabela (sql/app_tempo.sql ainda não rodado), não faz nada.
  - Não grava texto de parâmetro nem dado de cliente: só os primeiros 160
    caracteres do SQL (o "molde" da consulta, sem os valores).
"""
import threading
import time

from sqlalchemy import event, text

_local = threading.local()
_INSTALADO = '_nala_cronometro'

SQL_GRAVAR = text("""
    INSERT INTO app_tempo (ambiente, modulo, usuario, primeira_da_sessao,
                           segundos_total, segundos_banco, consultas,
                           mais_lenta_seg, mais_lenta_sql)
    VALUES (:ambiente, :modulo, :usuario, :primeira, :total, :banco,
            :consultas, :lenta_seg, :lenta_sql)
""")


def _antes(conn, cursor, statement, parameters, context, executemany):
    if getattr(_local, 'ativo', False):
        conn.info.setdefault('_crono_inicio', []).append(time.perf_counter())


def _depois(conn, cursor, statement, parameters, context, executemany):
    if not getattr(_local, 'ativo', False):
        return
    pilha = conn.info.get('_crono_inicio')
    if not pilha:
        return
    dur = time.perf_counter() - pilha.pop()
    _local.banco += dur
    _local.consultas += 1
    if dur > _local.lenta_seg:
        _local.lenta_seg = dur
        _local.lenta_sql = ' '.join(str(statement).split())[:160]


def instalar(engine):
    """Liga os ouvintes uma vez por engine (o engine é cacheado)."""
    try:
        if not getattr(engine, _INSTALADO, False):
            event.listen(engine, 'before_cursor_execute', _antes)
            event.listen(engine, 'after_cursor_execute', _depois)
            setattr(engine, _INSTALADO, True)
    except Exception:
        pass


def comecar(primeira_da_sessao=False):
    _local.ativo = True
    _local.t0 = time.perf_counter()
    _local.banco = 0.0
    _local.consultas = 0
    _local.lenta_seg = 0.0
    _local.lenta_sql = None
    _local.modulo = None
    _local.primeira = bool(primeira_da_sessao)


def marcar_modulo(modulo):
    _local.modulo = modulo


def terminar(engine, ambiente, usuario):
    """Grava a linha da tela. Chamado num finally: não pode levantar."""
    if not getattr(_local, 'ativo', False):
        return
    _local.ativo = False  # a gravação abaixo não entra na conta
    try:
        total = time.perf_counter() - _local.t0
        with engine.begin() as conn:
            conn.execute(SQL_GRAVAR, {
                'ambiente': ambiente, 'modulo': _local.modulo or 'login',
                'usuario': usuario, 'primeira': _local.primeira,
                'total': round(total, 3), 'banco': round(_local.banco, 3),
                'consultas': _local.consultas,
                'lenta_seg': round(_local.lenta_seg, 3),
                'lenta_sql': _local.lenta_sql,
            })
    except Exception:
        pass
