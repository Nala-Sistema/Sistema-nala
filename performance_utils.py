"""
PERFORMANCE UTILS - Sistema Nala
Versão: 1.4 (19/04/2026)

Funções auxiliares para o módulo Performance:
- Modelos de projeção (Linear, Início Forte, Meio Forte, Final Fraco)
- Queries de vendas, metas, tags, histórico
- Cálculos de projeção, performance, margem

C60 (22/12/2026):
  - Meta herdada: mês sem meta usa a do último mês com meta (loja e
    anúncio), na leitura; auto_copiar_metas_mes_anterior virou
    materializar_metas_herdadas (só ao salvar, não ao abrir a tela)

VERSÃO 1.4 (19/04/2026):
  - FIX: Nomes de produtos faltando — reordenação da construção do set
    de anúncios: real → histórico → metas (antes: real → metas → histórico).
    Metas com SKU vazio não bloqueiam mais o SKU do histórico.
  - FIX: buscar_nomes_produtos sem filtro de status + TRIM no SKU
  - FIX: COALESCE(codigo_anuncio, sku) para marketplaces sem código
    de anúncio (Magalu, etc.)
  - FIX: buscar_resumo_geral sem filtro de codigo_anuncio
  - NOVO: buscar_skus_config_marketplace genérico (todos marketplaces)

VERSÃO 1.3 (16/04/2026):
  - auto_copiar_metas_mes_anterior, preco_medio_manual

VERSÃO 1.2 (14/04/2026):
  - buscar_ultimo_dia_vendas, get_dias_vendas com data_ref

VERSÃO 1.1 (06/04/2026):
  - Regra dos 3 Meses
"""

import pandas as pd
from datetime import datetime, date, timedelta
from calendar import monthrange
from database_utils import get_engine

# ============================================================
# MODELOS DE PROJEÇÃO
# ============================================================

MODELOS_PROJECAO = {
    'Linear':        {'sem1': 0.25, 'sem2': 0.25, 'sem3': 0.25, 'sem4': 0.25,
                      'desc': 'Vendas distribuídas igualmente ao longo do mês'},
    'Início Forte':  {'sem1': 0.30, 'sem2': 0.28, 'sem3': 0.24, 'sem4': 0.18,
                      'desc': '~60% das vendas nos primeiros 15 dias (padrão salário BR)'},
    'Meio Forte':    {'sem1': 0.22, 'sem2': 0.30, 'sem3': 0.28, 'sem4': 0.20,
                      'desc': 'Pico entre dia 5-20, queda nas pontas'},
    'Final Fraco':   {'sem1': 0.28, 'sem2': 0.27, 'sem3': 0.25, 'sem4': 0.20,
                      'desc': 'Últimos 10 dias = ~20% das vendas'},
}

def pct_esperado_ate_dia(dia_atual, dias_mes, modelo='Linear'):
    if dia_atual <= 0:
        return 0.0
    if dia_atual >= dias_mes:
        return 1.0
    if modelo == 'Linear' or modelo not in MODELOS_PROJECAO:
        return dia_atual / dias_mes

    pesos = MODELOS_PROJECAO[modelo]
    q1 = dias_mes * 0.25
    q2 = dias_mes * 0.50
    q3 = dias_mes * 0.75

    if dia_atual <= q1:
        return pesos['sem1'] * (dia_atual / q1)
    elif dia_atual <= q2:
        return pesos['sem1'] + pesos['sem2'] * ((dia_atual - q1) / (q2 - q1))
    elif dia_atual <= q3:
        return pesos['sem1'] + pesos['sem2'] + pesos['sem3'] * ((dia_atual - q2) / (q3 - q2))
    else:
        return (pesos['sem1'] + pesos['sem2'] + pesos['sem3'] +
                pesos['sem4'] * ((dia_atual - q3) / (dias_mes - q3)))


def calcular_projecao(realizado, dia_atual, dias_mes, modelo='Linear'):
    pct = pct_esperado_ate_dia(dia_atual, dias_mes, modelo)
    if pct <= 0:
        return 0.0
    return realizado / pct


def calcular_performance(projecao, meta):
    if not meta or meta <= 0:
        return None
    return (projecao / meta) * 100


# ============================================================
# HELPERS DE DATA
# ============================================================

def get_ano_mes(dt=None):
    if dt is None:
        dt = date.today()
    return dt.strftime('%Y-%m')


def get_primeiro_ultimo_dia(ano_mes_str):
    ano, mes = int(ano_mes_str[:4]), int(ano_mes_str[5:7])
    primeiro = date(ano, mes, 1)
    _, ultimo_dia = monthrange(ano, mes)
    ultimo = date(ano, mes, ultimo_dia)
    return primeiro, ultimo


def get_mes_anterior(ano_mes_str, meses=1):
    ano, mes = int(ano_mes_str[:4]), int(ano_mes_str[5:7])
    for _ in range(meses):
        mes -= 1
        if mes < 1:
            mes = 12
            ano -= 1
    return f"{ano:04d}-{mes:02d}"


def get_dias_vendas(ano_mes_str, data_ref=None):
    primeiro, ultimo = get_primeiro_ultimo_dia(ano_mes_str)
    dias_mes = ultimo.day
    ref = data_ref or date.today()
    if isinstance(ref, datetime):
        ref = ref.date()
    if ref >= primeiro and ref <= ultimo:
        dias_vendas = (ref - primeiro).days + 1
    elif ref > ultimo:
        dias_vendas = dias_mes
    else:
        dias_vendas = 0
    return dias_vendas, dias_mes


def _raw_query(engine, sql, params=None):
    try:
        conn = engine.raw_connection()
        cursor = conn.cursor()
        cursor.execute(sql, params or ())
        if cursor.description:
            cols = [d[0] for d in cursor.description]
            rows = cursor.fetchall()
            cursor.close()
            conn.close()
            return pd.DataFrame(rows, columns=cols)
        cursor.close()
        conn.close()
        return pd.DataFrame()
    except Exception as e:
        try:
            conn.close()
        except:
            pass
        return pd.DataFrame()


def _raw_execute(engine, sql, params=None):
    try:
        conn = engine.raw_connection()
        cursor = conn.cursor()
        cursor.execute(sql, params or ())
        affected = cursor.rowcount
        conn.commit()
        cursor.close()
        conn.close()
        return affected
    except Exception as e:
        try:
            conn.rollback()
            conn.close()
        except:
            pass
        return -1


# ============================================================
# QUERIES — LOJAS
# ============================================================

def buscar_lojas_por_marketplace(engine, marketplace):
    df = _raw_query(engine,
        "SELECT loja FROM dim_lojas WHERE marketplace = %s ORDER BY loja",
        (marketplace,))
    return df['loja'].tolist() if not df.empty else []


def buscar_todas_lojas(engine):
    return _raw_query(engine,
        "SELECT loja, marketplace FROM dim_lojas ORDER BY marketplace, loja")


# ============================================================
# QUERIES — ÚLTIMO DIA DE VENDAS LANÇADAS
# ============================================================

def buscar_ultimo_dia_vendas(engine, loja, ano_mes):
    primeiro, ultimo = get_primeiro_ultimo_dia(ano_mes)
    df = _raw_query(engine,
        """SELECT MAX(data_venda) as ultima_data
           FROM fact_vendas_snapshot
           WHERE loja_origem = %s AND data_venda >= %s AND data_venda <= %s""",
        (loja, primeiro, ultimo))
    if df.empty or df.iloc[0]['ultima_data'] is None:
        return None
    val = df.iloc[0]['ultima_data']
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    return None


# ============================================================
# QUERIES — METAS DE LOJA
# ============================================================

def buscar_meta_loja(engine, loja, ano_mes):
    df = _raw_query(engine,
        "SELECT * FROM dim_metas_loja WHERE loja_origem = %s AND ano_mes = %s",
        (loja, ano_mes))
    if df.empty:
        return None
    return df.iloc[0].to_dict()


def salvar_meta_loja(engine, loja, marketplace, ano_mes, meta_receita, modelo='Linear', usuario=None):
    sql = """
        INSERT INTO dim_metas_loja (loja_origem, marketplace, ano_mes, meta_receita, modelo_projecao, usuario_definiu, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, NOW())
        ON CONFLICT (loja_origem, ano_mes)
        DO UPDATE SET meta_receita = EXCLUDED.meta_receita,
                      modelo_projecao = EXCLUDED.modelo_projecao,
                      usuario_definiu = EXCLUDED.usuario_definiu,
                      updated_at = NOW()
    """
    return _raw_execute(engine, sql, (loja, marketplace, ano_mes, meta_receita, modelo, usuario))


# ============================================================
# META HERDADA (C60)
# ============================================================
# Regra única: a meta do mês é a cadastrada no mês; se o mês não tem meta,
# vale a do ÚLTIMO mês anterior que tiver meta (não só o mês imediatamente
# anterior). A herança é feita na LEITURA: nada é copiado no banco. "Ter meta"
# = meta_receita > 0 (loja) ou algum anúncio com meta_quantidade > 0 (anúncio).
# Toda tela que lê meta usa estas funções (ou a mesma regra em SQL, em
# sinais_dia.SQL_METAS) e mostra de qual mês a meta veio.

_MESES_ABREV = ('jan', 'fev', 'mar', 'abr', 'mai', 'jun',
                'jul', 'ago', 'set', 'out', 'nov', 'dez')


def mes_meta_vigente(ano_mes, meses_com_meta):
    """Mês cuja meta vale para ano_mes: o próprio, se tiver meta; senão o último
    mês ANTERIOR com meta; None se não houver nenhum. Meses depois de ano_mes
    são ignorados (meta de janeiro não vale para dezembro)."""
    validos = [m for m in meses_com_meta if m and str(m) <= ano_mes]
    return max(validos) if validos else None


def rotulo_mes(ano_mes):
    """'2026-11' -> 'nov/2026'."""
    try:
        return f"{_MESES_ABREV[int(ano_mes[5:7]) - 1]}/{ano_mes[:4]}"
    except (ValueError, IndexError, TypeError):
        return str(ano_mes)


def rotulo_meta_herdada(mes_origem, ano_mes):
    """'meta de nov/2026, herdada' quando a meta veio de outro mês; '' se é a do
    próprio mês ou se não há meta."""
    if not mes_origem or mes_origem == ano_mes:
        return ''
    return f"meta de {rotulo_mes(mes_origem)}, herdada"


SQL_METAS_LOJA_VIGENTES = """
    SELECT DISTINCT ON (loja_origem)
           loja_origem, marketplace, meta_receita, modelo_projecao, ano_mes AS mes_origem
      FROM dim_metas_loja
     WHERE ano_mes <= %s AND meta_receita > 0
     ORDER BY loja_origem, ano_mes DESC
"""


def buscar_meta_loja_vigente(engine, loja, ano_mes):
    """Meta da loja que vale para ano_mes (cadastrada ou herdada), como dict da
    linha de dim_metas_loja + 'mes_origem' e 'herdada'. None se a loja nunca
    teve meta até ano_mes."""
    df = _raw_query(engine,
        """SELECT * FROM dim_metas_loja
            WHERE loja_origem = %s AND ano_mes <= %s AND meta_receita > 0
            ORDER BY ano_mes DESC LIMIT 1""",
        (loja, ano_mes))
    if df.empty:
        return None
    d = df.iloc[0].to_dict()
    d['mes_origem'] = d['ano_mes']
    d['herdada'] = d['ano_mes'] != ano_mes
    return d


def buscar_metas_lojas_vigentes(engine, ano_mes):
    """Metas de todas as lojas que valem para ano_mes (uma linha por loja:
    loja_origem, marketplace, meta_receita, modelo_projecao, mes_origem)."""
    return _raw_query(engine, SQL_METAS_LOJA_VIGENTES, (ano_mes,))


# ============================================================
# QUERIES — METAS DE ANÚNCIO
# ============================================================

def buscar_metas_anuncio(engine, loja, ano_mes):
    """Só as metas CADASTRADAS no mês (sem herança). Para ler a meta que vale
    no mês, use buscar_metas_anuncio_vigentes."""
    return _raw_query(engine,
        "SELECT * FROM dim_metas_anuncio WHERE loja_origem = %s AND ano_mes = %s",
        (loja, ano_mes))


def herdar_metas_anuncio(df, ano_mes):
    """Ajusta as linhas de metas de outro mês para valerem em ano_mes: fica só
    quem tem meta > 0 e o preço médio manual não passa (é do mês de origem; o
    preço volta a ser o calculado), como fazia a antiga cópia do mês anterior."""
    if df is None or df.empty:
        return df
    out = df[pd.to_numeric(df['meta_quantidade'], errors='coerce').fillna(0) > 0].copy()
    if 'preco_medio_manual' in out.columns:
        out['preco_medio_manual'] = None
    out['ano_mes'] = ano_mes
    return out.reset_index(drop=True)


def buscar_metas_anuncio_vigentes(engine, loja, ano_mes):
    """(df, mes_origem): metas por anúncio que valem para ano_mes. Se o mês tem
    algum anúncio com meta > 0, são as dele (todas as linhas, como antes); senão
    as do último mês anterior com meta, via herdar_metas_anuncio. Sem meta
    nenhuma até ano_mes: (DataFrame vazio, None)."""
    df = _raw_query(engine,
        """SELECT * FROM dim_metas_anuncio
            WHERE loja_origem = %s
              AND ano_mes = (SELECT MAX(ano_mes) FROM dim_metas_anuncio
                              WHERE loja_origem = %s AND ano_mes <= %s
                                AND meta_quantidade > 0)""",
        (loja, loja, ano_mes))
    if df.empty:
        return pd.DataFrame(), None
    mes_origem = str(df.iloc[0]['ano_mes'])
    if mes_origem != ano_mes:
        df = herdar_metas_anuncio(df, ano_mes)
    return df, mes_origem


def salvar_metas_anuncio_lote(engine, metas_list):
    sql = """
        INSERT INTO dim_metas_anuncio
            (loja_origem, marketplace, codigo_anuncio, logistica, ano_mes,
             meta_quantidade, observacao, preco_medio_manual, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW())
        ON CONFLICT (loja_origem, codigo_anuncio, COALESCE(logistica, ''), ano_mes)
        DO UPDATE SET meta_quantidade = EXCLUDED.meta_quantidade,
                      observacao = EXCLUDED.observacao,
                      preco_medio_manual = EXCLUDED.preco_medio_manual,
                      updated_at = NOW()
    """
    try:
        conn = engine.raw_connection()
        cursor = conn.cursor()
        for m in metas_list:
            preco_manual = m.get('preco_medio_manual')
            if preco_manual is not None:
                try:
                    preco_manual = float(preco_manual)
                    if preco_manual <= 0:
                        preco_manual = None
                except (ValueError, TypeError):
                    preco_manual = None

            cursor.execute(sql, (
                m['loja_origem'], m['marketplace'], m['codigo_anuncio'],
                m.get('logistica') or None, m['ano_mes'],
                int(m.get('meta_quantidade', 0)),
                m.get('observacao') or None,
                preco_manual,
            ))
        conn.commit()
        cursor.close()
        conn.close()
        return len(metas_list)
    except Exception as e:
        try:
            conn.rollback()
            conn.close()
        except:
            pass
        return -1


# ============================================================
# GRAVAR AS METAS HERDADAS (só quando o usuário salva)
# ============================================================

def materializar_metas_herdadas(engine, loja, marketplace, ano_mes):
    """Chamada SÓ antes de o usuário salvar metas de anúncio de um mês que está
    herdando (C60). Grava no mês as metas herdadas, para que salvar/subir só
    parte dos anúncios não apague a herança dos outros. Abrir a tela não grava
    nada (antes, auto_copiar_metas_mes_anterior copiava o mês anterior ao abrir).
    True se gravou."""
    df_ant, mes_origem = buscar_metas_anuncio_vigentes(engine, loja, ano_mes)
    if df_ant.empty or mes_origem is None or mes_origem == ano_mes:
        return False

    metas = []
    for _, row in df_ant.iterrows():
        meta_qtd = int(row.get('meta_quantidade', 0) or 0)
        if meta_qtd <= 0:
            continue
        obs = str(row.get('observacao') or '').strip()
        if obs.lower() in ('nan', 'none'):
            obs = ''
        log = row.get('logistica')
        if pd.isna(log):
            log = None

        metas.append({
            'loja_origem': loja,
            'marketplace': marketplace,
            'codigo_anuncio': row['codigo_anuncio'],
            'logistica': log,
            'ano_mes': ano_mes,
            'meta_quantidade': meta_qtd,
            'observacao': obs,
            'preco_medio_manual': None,
        })

    if not metas:
        return False

    result = salvar_metas_anuncio_lote(engine, metas)
    return result > 0


# ============================================================
# QUERIES — VENDAS REALIZADAS (com desconto de devoluções)
# ============================================================

def buscar_realizados_mes(engine, loja, ano_mes, marketplace=None, data_fim=None):
    """
    Busca vendas realizadas por anúncio no mês, descontando devoluções.
    Para Amazon: agrupa por codigo_anuncio + logistica.
    Para outros: COALESCE(codigo_anuncio, sku) como fallback.

    data_fim (opcional): corta o realizado nesse dia (Sinais do Dia compara só
    dias fechados). None = o mês inteiro, como a tela de Performance sempre fez.
    """
    primeiro, ultimo = get_primeiro_ultimo_dia(ano_mes)
    if data_fim is not None:
        ultimo = min(ultimo, data_fim)
    is_amazon = marketplace and 'AMAZON' in marketplace.upper()

    if is_amazon:
        sql_vendas = """
            SELECT codigo_anuncio, MAX(sku) as sku, logistica,
                   SUM(quantidade)::float as qtd_vendas,
                   SUM(valor_venda_efetivo)::float as fat_vendas,
                   COALESCE(SUM(margem_total) / NULLIF(SUM(valor_venda_efetivo), 0) * 100, 0)::float as margem_atual
            FROM fact_vendas_snapshot
            WHERE loja_origem = %s AND data_venda >= %s AND data_venda <= %s
              AND codigo_anuncio IS NOT NULL AND TRIM(codigo_anuncio) != ''
            GROUP BY codigo_anuncio, logistica
        """
    else:
        sql_vendas = """
            SELECT COALESCE(NULLIF(TRIM(codigo_anuncio), ''), sku) as codigo_anuncio,
                   MAX(sku) as sku, NULL as logistica,
                   SUM(quantidade)::float as qtd_vendas,
                   SUM(valor_venda_efetivo)::float as fat_vendas,
                   COALESCE(SUM(margem_total) / NULLIF(SUM(valor_venda_efetivo), 0) * 100, 0)::float as margem_atual
            FROM fact_vendas_snapshot
            WHERE loja_origem = %s AND data_venda >= %s AND data_venda <= %s
              AND COALESCE(NULLIF(TRIM(codigo_anuncio), ''), sku) IS NOT NULL
            GROUP BY COALESCE(NULLIF(TRIM(codigo_anuncio), ''), sku)
        """

    df_v = _raw_query(engine, sql_vendas, (loja, primeiro, ultimo))

    if not df_v.empty:
        for c in ['qtd_vendas', 'fat_vendas', 'margem_atual']:
            if c in df_v.columns:
                df_v[c] = pd.to_numeric(df_v[c], errors='coerce').fillna(0)

    # Devoluções
    if is_amazon:
        sql_dev = """
            SELECT codigo_anuncio, tipo_logistica as logistica,
                   SUM(quantidade)::float as qtd_dev,
                   SUM(valor_venda_efetivo)::float as fat_dev
            FROM fact_devolucoes
            WHERE loja_origem = %s AND data_venda >= %s AND data_venda <= %s
              AND codigo_anuncio IS NOT NULL AND TRIM(codigo_anuncio) != ''
            GROUP BY codigo_anuncio, tipo_logistica
        """
    else:
        sql_dev = """
            SELECT COALESCE(NULLIF(TRIM(codigo_anuncio), ''), sku) as codigo_anuncio,
                   NULL as logistica,
                   SUM(quantidade)::float as qtd_dev,
                   SUM(valor_venda_efetivo)::float as fat_dev
            FROM fact_devolucoes
            WHERE loja_origem = %s AND data_venda >= %s AND data_venda <= %s
              AND COALESCE(NULLIF(TRIM(codigo_anuncio), ''), sku) IS NOT NULL
            GROUP BY COALESCE(NULLIF(TRIM(codigo_anuncio), ''), sku)
        """
    df_d = _raw_query(engine, sql_dev, (loja, primeiro, ultimo))

    if not df_d.empty:
        for c in ['qtd_dev', 'fat_dev']:
            if c in df_d.columns:
                df_d[c] = pd.to_numeric(df_d[c], errors='coerce').fillna(0)

    if df_v.empty:
        return pd.DataFrame(columns=['codigo_anuncio', 'sku', 'logistica',
                                     'qtd_realizado', 'fat_realizado', 'margem_atual'])

    if not df_d.empty:
        if is_amazon:
            df = df_v.merge(df_d, on=['codigo_anuncio', 'logistica'], how='left')
        else:
            df = df_v.merge(df_d[['codigo_anuncio', 'qtd_dev', 'fat_dev']],
                            on='codigo_anuncio', how='left')
    else:
        df = df_v.copy()
        df['qtd_dev'] = 0
        df['fat_dev'] = 0

    df['qtd_dev'] = pd.to_numeric(df['qtd_dev'], errors='coerce').fillna(0).astype(int)
    df['fat_dev'] = pd.to_numeric(df['fat_dev'], errors='coerce').fillna(0).astype(float)
    df['qtd_vendas'] = pd.to_numeric(df['qtd_vendas'], errors='coerce').fillna(0).astype(int)
    df['fat_vendas'] = pd.to_numeric(df['fat_vendas'], errors='coerce').fillna(0).astype(float)
    df['margem_atual'] = pd.to_numeric(df['margem_atual'], errors='coerce').fillna(0).astype(float)
    df['qtd_realizado'] = (df['qtd_vendas'] - df['qtd_dev']).clip(lower=0)
    df['fat_realizado'] = (df['fat_vendas'] - df['fat_dev']).clip(lower=0)
    df['margem_atual'] = df['margem_atual'].round(2)

    return df[['codigo_anuncio', 'sku', 'logistica', 'qtd_realizado', 'fat_realizado', 'margem_atual']]


# ============================================================
# QUERIES — HISTÓRICO (meses anteriores)
# ============================================================

def buscar_historico_meses(engine, loja, ano_mes_ref, meses_atras=3, marketplace=None):
    is_amazon = marketplace and 'AMAZON' in marketplace.upper()
    resultado = {}
    for i in range(1, meses_atras + 1):
        mes = get_mes_anterior(ano_mes_ref, i)
        primeiro, ultimo = get_primeiro_ultimo_dia(mes)

        if is_amazon:
            sql = """
                SELECT codigo_anuncio, sku, logistica,
                       SUM(quantidade) as qtd, SUM(valor_venda_efetivo) as fat
                FROM fact_vendas_snapshot
                WHERE loja_origem = %s AND data_venda >= %s AND data_venda <= %s
                  AND codigo_anuncio IS NOT NULL AND TRIM(codigo_anuncio) != ''
                GROUP BY codigo_anuncio, sku, logistica
            """
        else:
            sql = """
                SELECT COALESCE(NULLIF(TRIM(codigo_anuncio), ''), sku) as codigo_anuncio,
                       sku,
                       SUM(quantidade) as qtd, SUM(valor_venda_efetivo) as fat
                FROM fact_vendas_snapshot
                WHERE loja_origem = %s AND data_venda >= %s AND data_venda <= %s
                  AND COALESCE(NULLIF(TRIM(codigo_anuncio), ''), sku) IS NOT NULL
                GROUP BY COALESCE(NULLIF(TRIM(codigo_anuncio), ''), sku), sku
            """

        df = _raw_query(engine, sql, (loja, primeiro, ultimo))
        if not df.empty:
            if 'qtd' in df.columns:
                df['qtd'] = pd.to_numeric(df['qtd'], errors='coerce').fillna(0).astype(int)
            if 'fat' in df.columns:
                df['fat'] = pd.to_numeric(df['fat'], errors='coerce').fillna(0).astype(float)
        if not is_amazon and not df.empty:
            df['logistica'] = None
        resultado[mes] = df
    return resultado


# ============================================================
# QUERIES — PREÇO MÉDIO MÊS ANTERIOR
# ============================================================

def buscar_preco_medio_mes_anterior(engine, loja, ano_mes_ref, marketplace=None):
    mes_ant = get_mes_anterior(ano_mes_ref, 1)
    primeiro, ultimo = get_primeiro_ultimo_dia(mes_ant)
    is_amazon = marketplace and 'AMAZON' in marketplace.upper()

    if is_amazon:
        sql = """
            SELECT codigo_anuncio, logistica,
                   SUM(valor_venda_efetivo) / NULLIF(SUM(quantidade), 0) as preco_medio
            FROM fact_vendas_snapshot
            WHERE loja_origem = %s AND data_venda >= %s AND data_venda <= %s
              AND codigo_anuncio IS NOT NULL AND TRIM(codigo_anuncio) != ''
            GROUP BY codigo_anuncio, logistica
        """
    else:
        sql = """
            SELECT COALESCE(NULLIF(TRIM(codigo_anuncio), ''), sku) as codigo_anuncio,
                   SUM(valor_venda_efetivo) / NULLIF(SUM(quantidade), 0) as preco_medio
            FROM fact_vendas_snapshot
            WHERE loja_origem = %s AND data_venda >= %s AND data_venda <= %s
              AND COALESCE(NULLIF(TRIM(codigo_anuncio), ''), sku) IS NOT NULL
            GROUP BY COALESCE(NULLIF(TRIM(codigo_anuncio), ''), sku)
        """

    df = _raw_query(engine, sql, (loja, primeiro, ultimo))
    if df.empty:
        return {}

    result = {}
    for _, row in df.iterrows():
        if is_amazon:
            key = (row['codigo_anuncio'], row.get('logistica'))
        else:
            key = (row['codigo_anuncio'], None)
        result[key] = float(row['preco_medio'] or 0)
    return result


# ============================================================
# QUERIES — MARGEM MÊS ANTERIOR
# ============================================================

def buscar_margem_mes_anterior(engine, loja, ano_mes_ref, marketplace=None):
    mes_ant = get_mes_anterior(ano_mes_ref, 1)
    primeiro, ultimo = get_primeiro_ultimo_dia(mes_ant)
    is_amazon = marketplace and 'AMAZON' in marketplace.upper()

    if is_amazon:
        sql = """
            SELECT codigo_anuncio, logistica, COALESCE(SUM(margem_total) / NULLIF(SUM(valor_venda_efetivo), 0) * 100, 0) as margem_media
            FROM fact_vendas_snapshot
            WHERE loja_origem = %s AND data_venda >= %s AND data_venda <= %s
              AND codigo_anuncio IS NOT NULL AND TRIM(codigo_anuncio) != ''
            GROUP BY codigo_anuncio, logistica
        """
    else:
        sql = """
            SELECT COALESCE(NULLIF(TRIM(codigo_anuncio), ''), sku) as codigo_anuncio,
                   COALESCE(SUM(margem_total) / NULLIF(SUM(valor_venda_efetivo), 0) * 100, 0) as margem_media
            FROM fact_vendas_snapshot
            WHERE loja_origem = %s AND data_venda >= %s AND data_venda <= %s
              AND COALESCE(NULLIF(TRIM(codigo_anuncio), ''), sku) IS NOT NULL
            GROUP BY COALESCE(NULLIF(TRIM(codigo_anuncio), ''), sku)
        """

    df = _raw_query(engine, sql, (loja, primeiro, ultimo))
    if df.empty:
        return {}

    result = {}
    for _, row in df.iterrows():
        key = (row['codigo_anuncio'], row.get('logistica') if is_amazon else None)
        result[key] = round(float(row['margem_media'] or 0), 2)
    return result


# ============================================================
# QUERIES — TAGS DE ANÚNCIOS
# ============================================================

def buscar_tags_anuncios_dict(engine, marketplace=None):
    sql = "SELECT marketplace, codigo_anuncio, tag_curva, tag_status, observacoes FROM dim_tags_anuncio"
    params = ()
    if marketplace:
        sql += " WHERE marketplace = %s"
        params = (marketplace,)
    df = _raw_query(engine, sql, params)
    result = {}
    for _, row in df.iterrows():
        result[(row['marketplace'], row['codigo_anuncio'])] = {
            'tag_curva': row.get('tag_curva'),
            'tag_status': row.get('tag_status'),
            'observacoes': row.get('observacoes'),
        }
    return result


def buscar_opcoes_tags(engine, tipo='anuncio'):
    df = _raw_query(engine,
        "SELECT nome_tag, cor FROM dim_tags_opcoes WHERE tipo = %s AND ativo = TRUE ORDER BY nome_tag",
        (tipo,))
    return df['nome_tag'].tolist() if not df.empty else []


# ============================================================
# QUERIES — NOMES DE PRODUTOS
# ============================================================

def buscar_nomes_produtos(engine):
    """Retorna dict: {sku: nome} — inclui todos os produtos (ativos e inativos)."""
    df = _raw_query(engine, "SELECT TRIM(sku) as sku, nome FROM dim_produtos WHERE sku IS NOT NULL")
    if df.empty:
        return {}
    return {str(row['sku']).strip(): row['nome'] for _, row in df.iterrows()}


def buscar_skus_config_marketplace(engine, marketplace):
    """
    Retorna dict: {codigo_anuncio: sku} da dim_config_marketplace.
    Para Amazon usa ASIN como chave; para outros usa codigo_anuncio.
    Fallback genérico para encontrar SKU de anúncios sem vendas recentes.
    """
    is_amazon = 'AMAZON' in marketplace.upper()
    if is_amazon:
        df = _raw_query(engine,
            """SELECT DISTINCT asin as cod, sku
               FROM dim_config_marketplace
               WHERE marketplace = %s AND ativo = true
                 AND asin IS NOT NULL AND sku IS NOT NULL""",
            (marketplace,))
    else:
        df = _raw_query(engine,
            """SELECT DISTINCT codigo_anuncio as cod, sku
               FROM dim_config_marketplace
               WHERE marketplace = %s AND ativo = true
                 AND codigo_anuncio IS NOT NULL AND sku IS NOT NULL""",
            (marketplace,))
    if df.empty:
        return {}
    return {str(row['cod']).strip(): str(row['sku']).strip() for _, row in df.iterrows()}


# ============================================================
# QUERIES — RESUMO GERAL (TAB GERAL)
# ============================================================

def buscar_resumo_geral(engine, ano_mes):
    primeiro, ultimo = get_primeiro_ultimo_dia(ano_mes)

    sql = """
        SELECT v.loja_origem, v.marketplace_origem,
               SUM(v.quantidade) as qtd_realizado,
               SUM(v.valor_venda_efetivo) as fat_realizado
        FROM fact_vendas_snapshot v
        WHERE v.data_venda >= %s AND v.data_venda <= %s
        GROUP BY v.loja_origem, v.marketplace_origem
    """
    df_vendas = _raw_query(engine, sql, (primeiro, ultimo))

    # Meta que vale no mês: cadastrada ou herdada (C60); traz mes_origem.
    df_metas = buscar_metas_lojas_vigentes(engine, ano_mes)

    sql_dev = """
        SELECT loja_origem, marketplace_origem,
               SUM(quantidade) as qtd_dev, SUM(valor_venda_efetivo) as fat_dev
        FROM fact_devolucoes
        WHERE data_venda >= %s AND data_venda <= %s
        GROUP BY loja_origem, marketplace_origem
    """
    df_dev = _raw_query(engine, sql_dev, (primeiro, ultimo))

    return df_vendas, df_metas, df_dev


# ============================================================
# CONSTRUIR DATAFRAME COMPLETO DE PERFORMANCE
# ============================================================

def construir_tabela_performance(engine, loja, marketplace, ano_mes, modelo_projecao='Linear',
                                 dias_vendas_override=None, dias_mes_override=None,
                                 data_fim=None):
    """
    Constrói o DataFrame completo de performance para uma loja/mês.

    v1.4 — Ordem de construção do set de anúncios: real → histórico → metas.
    Garante que o SKU do histórico/realizado não seja sobrescrito pelo SKU
    vazio das metas. Fallback genérico de SKU via dim_config_marketplace.
    """
    is_amazon = 'AMAZON' in marketplace.upper()

    if dias_vendas_override is not None and dias_mes_override is not None:
        dias_vendas = dias_vendas_override
        dias_mes = dias_mes_override
    else:
        ultima_data = buscar_ultimo_dia_vendas(engine, loja, ano_mes)
        dias_vendas, dias_mes = get_dias_vendas(ano_mes, data_ref=ultima_data)

    # 1. Realizados do mês
    df_real = buscar_realizados_mes(engine, loja, ano_mes, marketplace, data_fim=data_fim)

    # 2. Metas do mês (cadastradas ou herdadas do último mês com meta — C60)
    df_metas, _mes_meta = buscar_metas_anuncio_vigentes(engine, loja, ano_mes)

    # 3. Preço médio calculado do mês anterior
    precos_calculados = buscar_preco_medio_mes_anterior(engine, loja, ano_mes, marketplace)

    # 4. Margem do mês anterior
    margens_ant = buscar_margem_mes_anterior(engine, loja, ano_mes, marketplace)

    # 5. Nomes dos produtos
    nomes = buscar_nomes_produtos(engine)

    # 6. Tags
    tags = buscar_tags_anuncios_dict(engine, marketplace)

    # 7. Histórico (3 meses anteriores)
    historico = buscar_historico_meses(engine, loja, ano_mes, 3, marketplace)

    # ── MONTAR SET DE ANÚNCIOS ──────────────────────────────
    # ORDEM: real → histórico → metas
    # Isso garante que SKU do real/histórico tem prioridade sobre o vazio das metas.
    anuncios = set()

    # Passo 1: Anúncios do realizado (com SKU correto)
    if not df_real.empty:
        for _, r in df_real.iterrows():
            log = r.get('logistica')
            log = None if pd.isna(log) else log
            anuncios.add((r['codigo_anuncio'], r['sku'], log))

    # Passo 2: Anúncios do histórico (com SKU — antes das metas!)
    codigos_existentes = {(a[0], a[2]) for a in anuncios}
    for mes_key, df_hist in historico.items():
        if not df_hist.empty:
            for _, h in df_hist.iterrows():
                log = h.get('logistica')
                log = None if pd.isna(log) else log
                if (h['codigo_anuncio'], log) not in codigos_existentes:
                    anuncios.add((h['codigo_anuncio'], h.get('sku', ''), log))
                    codigos_existentes.add((h['codigo_anuncio'], log))

    # Passo 3: Anúncios das metas (SKU vazio — último, não sobrescreve)
    codigos_existentes = {(a[0], a[2]) for a in anuncios}
    if not df_metas.empty:
        for _, r in df_metas.iterrows():
            log = r.get('logistica')
            log = None if pd.isna(log) else log
            if (r['codigo_anuncio'], log) not in codigos_existentes:
                anuncios.add((r['codigo_anuncio'], '', log))

    # Fallback: SKUs da config para anúncios sem SKU
    config_skus = buscar_skus_config_marketplace(engine, marketplace)

    if not anuncios:
        return pd.DataFrame()

    rows = []
    for cod_anuncio, sku_from_set, logistica in anuncios:
        # Realizados
        if not df_real.empty:
            if is_amazon:
                mask = (df_real['codigo_anuncio'] == cod_anuncio) & (df_real['logistica'] == logistica)
            else:
                mask = df_real['codigo_anuncio'] == cod_anuncio
            match = df_real[mask]
        else:
            match = pd.DataFrame()

        if not match.empty:
            r = match.iloc[0]
            qtd_real = int(r['qtd_realizado'])
            fat_real = float(r['fat_realizado'])
            margem_at = float(r['margem_atual'])
            sku = str(r['sku']).strip()
        else:
            qtd_real, fat_real, margem_at = 0, 0.0, 0.0
            sku = str(sku_from_set or '').strip()

        # Fallback: buscar SKU da config (todos marketplaces)
        if not sku or sku in ('', 'None', 'nan'):
            sku = config_skus.get(cod_anuncio, '')

        # Meta e preço manual
        meta_qtd = 0
        obs = ''
        preco_manual = None
        if not df_metas.empty:
            if is_amazon:
                m_mask = ((df_metas['codigo_anuncio'] == cod_anuncio) &
                          (df_metas['logistica'].fillna('') == (logistica or '')))
            else:
                m_mask = df_metas['codigo_anuncio'] == cod_anuncio
            m_match = df_metas[m_mask]
            if not m_match.empty:
                meta_qtd = int(m_match.iloc[0]['meta_quantidade'])
                obs = str(m_match.iloc[0].get('observacao') or '')
                if 'preco_medio_manual' in m_match.columns:
                    pm_val = m_match.iloc[0].get('preco_medio_manual')
                    if pm_val is not None and not pd.isna(pm_val) and float(pm_val) > 0:
                        preco_manual = float(pm_val)

        # Preço médio: manual se existir, senão calculado
        key = (cod_anuncio, logistica if is_amazon else None)
        preco_calculado = precos_calculados.get(key, 0)
        preco_med = preco_manual if preco_manual is not None else preco_calculado
        meta_fat = meta_qtd * preco_med if preco_med > 0 else 0

        # Margem mês anterior
        margem_ant = margens_ant.get(key, 0)

        # Projeção
        if dias_vendas > 0 and fat_real > 0:
            proj_fat = calcular_projecao(fat_real, dias_vendas, dias_mes, modelo_projecao)
            proj_qtd = calcular_projecao(qtd_real, dias_vendas, dias_mes, modelo_projecao)
        else:
            proj_fat, proj_qtd = 0.0, 0.0

        # Performance
        perf = calcular_performance(proj_fat, meta_fat)

        # Tags
        tag_info = tags.get((marketplace, cod_anuncio), {})

        # Histórico
        hist_data = {}
        for mes_key, df_hist in historico.items():
            if not df_hist.empty:
                if is_amazon:
                    h_mask = (df_hist['codigo_anuncio'] == cod_anuncio) & (df_hist['logistica'] == logistica)
                else:
                    h_mask = df_hist['codigo_anuncio'] == cod_anuncio
                h_match = df_hist[h_mask]
                if not h_match.empty:
                    hist_data[mes_key] = {
                        'qtd': int(h_match['qtd'].sum()),
                        'fat': float(h_match['fat'].sum())
                    }
            if mes_key not in hist_data:
                hist_data[mes_key] = {'qtd': 0, 'fat': 0.0}

        nome_produto = nomes.get(str(sku).strip(), '')

        row = {
            'codigo_anuncio': cod_anuncio,
            'sku': sku,
            'produto': nome_produto,
            'logistica': logistica or '',
            'curva': tag_info.get('tag_curva', ''),
            'tag': tag_info.get('tag_status', ''),
            'margem_ant': margem_ant,
            'margem_atual': margem_at,
            'preco_medio': round(preco_med, 2),
            'meta_qtd': meta_qtd,
            'meta_fat': round(meta_fat, 2),
            'qtd_realizado': qtd_real,
            'fat_realizado': round(fat_real, 2),
            'proj_qtd': round(proj_qtd),
            'proj_fat': round(proj_fat, 2),
            'performance': round(perf, 1) if perf is not None else None,
            'observacao': obs,
        }

        meses_hist = sorted(historico.keys(), reverse=True)
        for idx, mes_key in enumerate(meses_hist):
            h = hist_data.get(mes_key, {'qtd': 0, 'fat': 0.0})
            row[f'hist_{idx+1}_qtd'] = h['qtd']
            row[f'hist_{idx+1}_fat'] = round(h['fat'], 2)
            row[f'hist_{idx+1}_mes'] = mes_key

        rows.append(row)

    df = pd.DataFrame(rows)
    if not df.empty:
        if is_amazon:
            df = df.drop_duplicates(subset=['codigo_anuncio', 'logistica'], keep='first')
        else:
            df = df.drop_duplicates(subset=['codigo_anuncio'], keep='first')
        df = df.sort_values('fat_realizado', ascending=False).reset_index(drop=True)
    return df
