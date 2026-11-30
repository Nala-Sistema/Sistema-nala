"""
tabela_preco.py — Módulo Tabela de Preço (Projeto Nala) v4.1
Grade de precificação estratégica por marketplace.
Tabs: ML | Shopee | Amazon | Shein | Magalu | B2B

v4.1 CHANGELOG:
  - FIX: Semáforo 🟡 quando mc_min=0 e mc_des=0 (margens não configuradas)
  - FIX: Preços Referência só calcula se margens > 0
  - ML: Separação visual entre blocos Clássico e Premium (coluna separadora)
  - ML: Refs Clássico junto do bloco Clássico, Refs Premium junto do bloco Premium
  - Amazon: Removido L/C/A/Peso/Cubado (mantém só Efetivo read-only)
  - Amazon: Removido checkboxes de loja na tabela e filtros no topo
  - Amazon: Removido Innovare da constante
  - Amazon: Padronizado "📊 Preços Referência"
"""

import streamlit as st
import pandas as pd
import numpy as np
import io
from sqlalchemy import text
from datetime import datetime, timedelta
from database_utils import get_engine

# ============================================================
# CONSTANTES
# ============================================================

TABS_ORDER = ["Mercado Livre", "Shopee", "Amazon", "Shein", "Magalu", "TikTok", "B2B"]
ML_LOJA_ORDER = ["ML-Nala", "ML-LPT", "ML-YanniRJ", "ML-YanniSP"]
PERFIS_COM_CUSTO = ["ADMIN", "CONTROLADORIA", "DIRETOR", "COMPRAS"]
EDITOR_HEIGHT = 595

# ============================================================
# CARGA DE DADOS (cached)
# ============================================================

@st.cache_data(ttl=300, show_spinner=False)
def carregar_produtos(_engine):
    query = text("""
        SELECT p.sku, p.nome, p.categoria, p.status,
               COALESCE(p.preco_a_ser_considerado, 0) AS custo_sku,
               p.margem_minima, p.margem_desejavel,
               p.largura, p.comprimento, p.altura, p.peso_bruto
        FROM dim_produtos p WHERE p.status = 'Ativo' ORDER BY p.nome
    """)
    with _engine.connect() as conn:
        return pd.read_sql(query, conn)

@st.cache_data(ttl=300, show_spinner=False)
def carregar_lojas(_engine):
    query = text("SELECT id, marketplace, loja, imposto, custo_flex FROM dim_lojas")
    with _engine.connect() as conn:
        return pd.read_sql(query, conn)

@st.cache_data(ttl=300, show_spinner=False)
def carregar_precos_salvos(_engine, marketplace):
    query = text("""
        SELECT sku, loja, logistica, preco_venda,
               comissao_percentual_override, frete_override, taxa_fixa_override
        FROM dim_precos_marketplace WHERE LOWER(marketplace) = LOWER(:mkt)
    """)
    with _engine.connect() as conn:
        return pd.read_sql(query, conn, params={"mkt": marketplace})

@st.cache_data(ttl=300, show_spinner=False)
def carregar_frete_ml(_engine):
    query = text("SELECT * FROM dim_frete_ml ORDER BY tipo, faixa_peso_min_kg, faixa_preco_min")
    with _engine.connect() as conn:
        return pd.read_sql(query, conn)

@st.cache_data(ttl=600, show_spinner=False)
def carregar_pacote_ml(_engine):
    """Peso faturável do pacote de cada anúncio ML (vw_anuncio_pacote, coletor de estoque,
    desde 30/11/2026), com o SKU da ponte. Vazio se a tabela ainda não existir."""
    query = text("""
        SELECT e.loja, e.sku, p.anuncio_id,
               p.faturavel_informado_kg, p.faturavel_medido_kg,
               p.peso_informado_g, p.peso_medido_g,
               p.altura_informada_cm, p.largura_informada_cm, p.comprimento_informado_cm,
               p.altura_medida_cm, p.largura_medida_cm, p.comprimento_medido_cm
          FROM (SELECT DISTINCT loja, sku, anuncio_id FROM dim_estoque_anuncio
                 WHERE loja LIKE 'ML-%%' AND sku IS NOT NULL) e
          JOIN vw_anuncio_pacote p
            ON p.marketplace = 'MERCADO LIVRE' AND p.loja = e.loja AND p.anuncio_id = e.anuncio_id
    """)
    try:
        with _engine.connect() as conn:
            return pd.read_sql(query, conn)
    except Exception:
        return pd.DataFrame(columns=['loja', 'sku', 'anuncio_id', 'faturavel_informado_kg', 'faturavel_medido_kg'])

@st.cache_data(ttl=600, show_spinner=False)
def carregar_vendas_anuncio_30d(_engine, loja):
    """Unidades e preço médio por anúncio nos últimos 30 dias fechados (para o R$ em jogo do pacote)."""
    query = text("""
        SELECT codigo_anuncio AS anuncio_id, SUM(quantidade) AS unidades,
               SUM(valor_venda_efetivo) / NULLIF(SUM(quantidade), 0) AS preco_medio
          FROM fact_vendas_snapshot
         WHERE loja_origem = :loja AND data_venda >= CURRENT_DATE - 30 AND data_venda < CURRENT_DATE
         GROUP BY codigo_anuncio
    """)
    with _engine.connect() as conn:
        return pd.read_sql(query, conn, params={"loja": loja})

@st.cache_data(ttl=300, show_spinner=False)
def carregar_frete_amazon(_engine, tipo):
    query = text("SELECT * FROM dim_frete_amazon WHERE tipo = :tipo ORDER BY regiao, faixa_peso_min_kg, faixa_preco_min")
    with _engine.connect() as conn:
        return pd.read_sql(query, conn, params={"tipo": tipo})

@st.cache_data(ttl=120, show_spinner=False)
def carregar_vendas_30d(_engine, lojas_tuple):
    if not lojas_tuple:
        return pd.DataFrame(columns=['sku', 'loja', 'qtd_vendas_30d', 'margem_real_30d'])
    data_corte = (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")
    params = {"data_corte": data_corte}
    ph_list = []
    for i, loja in enumerate(lojas_tuple):
        params[f"lj{i}"] = loja
        ph_list.append(f":lj{i}")
    ph = ", ".join(ph_list)
    query = text(f"""
        SELECT sku, loja_origem AS loja, COUNT(*) AS qtd_vendas_30d,
               SUM(margem_total) / NULLIF(SUM(valor_venda_efetivo), 0) * 100 AS margem_real_30d
        FROM fact_vendas_snapshot
        WHERE loja_origem IN ({ph}) AND data_venda >= :data_corte
        GROUP BY sku, loja_origem
    """)
    with _engine.connect() as conn:
        return pd.read_sql(query, conn, params=params)

@st.cache_data(ttl=300, show_spinner=False)
def carregar_lojas_gestor(_engine, username):
    query = text("""
        SELECT dl.loja, dl.marketplace FROM dim_usuario_lojas dul
        JOIN dim_lojas dl ON dul.id_loja = dl.id
        JOIN dim_usuarios du ON dul.id_usuario = du.id_usuario
        WHERE LOWER(du.username) = LOWER(:usr)
    """)
    with _engine.connect() as conn:
        return pd.read_sql(query, conn, params={"usr": username})

@st.cache_data(ttl=300, show_spinner=False)
def carregar_configs_amazon(_engine):
    query = text("""
        SELECT c.asin, c.sku, c.loja, c.logistica,
               c.comissao_percentual, c.taxa_fixa, c.frete_estimado,
               p.nome, p.categoria,
               COALESCE(p.preco_a_ser_considerado, 0) AS custo_sku,
               p.margem_minima, p.margem_desejavel,
               p.largura, p.comprimento, p.altura, p.peso_bruto
        FROM dim_config_marketplace c
        LEFT JOIN dim_produtos p ON c.sku = p.sku
        WHERE UPPER(c.marketplace) = 'AMAZON' AND c.ativo = true
        ORDER BY c.asin, c.logistica
    """)
    with _engine.connect() as conn:
        return pd.read_sql(query, conn)

# ============================================================
# CÁLCULOS
# ============================================================

def peso_efetivo(largura, comprimento, altura, peso_bruto):
    if pd.isna(largura) or pd.isna(comprimento) or pd.isna(altura):
        return peso_bruto if not pd.isna(peso_bruto) else None
    cubado = (largura * comprimento * altura) / 6000
    real = peso_bruto if not pd.isna(peso_bruto) else 0
    return max(real, cubado)

def buscar_frete_ml(df_frete, peso_kg, preco_venda, tipo='envio_padrao'):
    if peso_kg is None or preco_venda is None or preco_venda <= 0 or df_frete.empty:
        return None
    f = df_frete[(df_frete['tipo'] == tipo) &
                 (df_frete['faixa_peso_min_kg'] <= peso_kg) & (df_frete['faixa_peso_max_kg'] > peso_kg) &
                 (df_frete['faixa_preco_min'] <= preco_venda) & (df_frete['faixa_preco_max'] >= preco_venda)]
    if len(f) > 0:
        custo = float(f.iloc[0]['custo_envio'])
        if preco_venda < 19:
            custo = min(custo, preco_venda * 0.5)
        return custo
    return None

FRETE_ML_SEM_PESO = 6.75  # usado só quando o produto não tem peso/medidas ou a tabela não cobre

def frete_ml(df_frete, peso_kg, preco_venda):
    """Frete do ML por peso x faixa de preço (dim_frete_ml), em qualquer preço.
    Desde 2026 o ML não cobra mais taxa fixa abaixo de R$ 79: cobra o frete da tabela."""
    preco = round(float(preco_venda), 2) if preco_venda else preco_venda  # faixas vão até x,99
    v = buscar_frete_ml(df_frete, peso_kg, preco) if peso_kg else None
    return v if v is not None else FRETE_ML_SEM_PESO

def _num(x):
    """float ou None (NaN/None/0 viram None)."""
    try:
        if x is None or pd.isna(x):
            return None
        x = float(x)
        return x if x else None
    except (TypeError, ValueError):
        return None

def frete_para_salvar(df_frete, peso_kg, preco, tf):
    """Só grava override quando o frete digitado difere da tabela;
    senão grava NULL para a próxima atualização da tabela do ML chegar no preço salvo."""
    tf = _num(tf)
    if tf is None:
        return None
    return None if abs(tf - frete_ml(df_frete, peso_kg, preco)) < 0.005 else tf

def preco_sugerido_ml(custo_sku, comissao_pct, imposto_pct, margem_alvo_pct, extra, df_frete, peso_kg):
    """Preço sugerido com frete da tabela: o frete depende da faixa de preço, então itera.
    Se oscilar na borda de faixa, fica com o maior preço (conservador)."""
    tf = frete_ml(df_frete, peso_kg, 50.0)
    vistos = []
    for _ in range(6):
        p = preco_sugerido(custo_sku, comissao_pct, tf, imposto_pct, margem_alvo_pct, extra)
        if p is None:
            return None
        if p in vistos:
            return max(vistos[vistos.index(p):])
        vistos.append(p)
        tf = frete_ml(df_frete, peso_kg, p)
    return max(vistos[-2:])

def peso_ml_do_sku(df_pac, loja, sku):
    """(peso faturável kg, origem) do SKU pelos anúncios do ML: o MEDIDO pelo ML quando existe
    (decisão do Thiago, 26/11/2026), senão o INFORMADO; anúncios da própria loja primeiro, senão
    de qualquer loja ML. Vários anúncios: o maior (conservador). (None, None) se não houver."""
    if df_pac is None or df_pac.empty:
        return None, None
    do_sku = df_pac[df_pac['sku'] == sku]
    if do_sku.empty:
        return None, None
    da_loja = do_sku[do_sku['loja'] == loja]
    base = da_loja if not da_loja.empty else do_sku
    for col, origem in (('faturavel_medido_kg', 'ML medido · não conferido'),
                        ('faturavel_informado_kg', 'ML informado · não conferido')):
        v = pd.to_numeric(base[col], errors='coerce').dropna()
        v = v[v > 0]
        if not v.empty:
            return float(v.max()), origem
    return None, None

def buscar_frete_amazon(df_frete, peso_kg, preco_venda):
    if peso_kg is None or preco_venda is None or preco_venda <= 0 or df_frete.empty:
        return None
    peso_base = min(peso_kg, 10)
    kg_extra = max(0, peso_kg - 10)
    f = df_frete[(df_frete['faixa_peso_min_kg'] <= peso_base) & (df_frete['faixa_peso_max_kg'] > peso_base) &
                 (df_frete['faixa_preco_min'] <= preco_venda) & (df_frete['faixa_preco_max'] >= preco_venda)]
    if len(f) > 0:
        tarifa = float(f.iloc[0]['tarifa'])
        kg_add = float(f.iloc[0].get('kg_adicional', 0) or 0)
        if kg_extra > 0 and kg_add > 0:
            tarifa += np.ceil(kg_extra) * kg_add
        return round(tarifa, 2)
    return None

def taxa_fixa_dba(preco):
    if preco is None or preco <= 0: return 6.50
    if preco < 30: return 4.50
    elif preco < 50: return 6.50
    elif preco < 79: return 6.75
    return 0

def calcular_margem(preco, custo_sku, comissao_pct, taxa_frete, imposto_pct, extra=0):
    if not preco or preco <= 0:
        return None, None
    subtotal = preco * comissao_pct + preco * imposto_pct + (taxa_frete or 0) + (custo_sku or 0) + extra
    margem_abs = preco - subtotal
    return round(margem_abs, 2), round((margem_abs / preco) * 100, 2)

def preco_sugerido(custo_sku, comissao_pct, taxa_frete, imposto_pct, margem_alvo_pct, extra=0):
    """Só calcula se margem_alvo > 0."""
    if margem_alvo_pct is None or margem_alvo_pct <= 0:
        return None
    divisor = 1 - comissao_pct - imposto_pct - (margem_alvo_pct / 100)
    if divisor <= 0:
        return None
    return round(((taxa_frete or 0) + (custo_sku or 0) + extra) / divisor, 2)

def classificar_tag(qtd):
    vendas = qtd or 0
    if vendas >= 200: return "⭐ Top Seller"
    elif vendas >= 100: return "🔥 Escala"
    elif vendas >= 50: return "📈 Tração"
    else: return "⚠️ Atenção"

def semaforo(margem_pct, mc_min, mc_des):
    """
    🟢 Margem >= MC Esperada
    🟡 Margem entre MC Mínima e Esperada, OU margens não configuradas (ambas=0)
    🔴 Margem < MC Mínima
    ⚪ Sem preço
    """
    if margem_pct is None:
        return "⚪"
    mm = (mc_min or 0) * 100 if mc_min and mc_min < 1 else (mc_min or 0)
    md = (mc_des or 0) * 100 if mc_des and mc_des < 1 else (mc_des or 0)
    # Se ambas margens são zero → margens não configuradas → amarelo
    if mm == 0 and md == 0:
        return "🟡"
    if margem_pct < mm:
        return "🔴"
    elif margem_pct < md:
        return "🟡"
    else:
        return "🟢"

def normalizar_margem(val):
    if val is None or pd.isna(val): return 0
    return val * 100 if val < 1 else val

# ============================================================
# WIDGETS REUTILIZÁVEIS
# ============================================================

def filtro_busca(key):
    return st.text_input("🔍 Buscar por SKU ou Nome do Produto", key=key,
                         placeholder="Digite parte do SKU ou nome para filtrar...")

def aplicar_filtro(df, termo, col_sku='sku', col_nome='produto'):
    if not termo or len(termo.strip()) < 2:
        return df
    t = termo.strip().lower()
    mask = df[col_sku].str.lower().str.contains(t, na=False)
    if col_nome in df.columns:
        mask = mask | df[col_nome].str.lower().str.contains(t, na=False)
    filtered = df[mask]
    st.caption(f"Mostrando {len(filtered)} de {len(df)} itens.")
    return filtered

def legenda_semaforo():
    st.markdown(
        "🟢 **Margem ≥ MC Esperada** | "
        "🟡 **Margem entre Mín/Esp ou margens não configuradas** | "
        "🔴 **Margem < MC Mínima** | "
        "⚪ **Sem preço**"
    )

def botao_download_xlsx(df_display, key, filename):
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine='openpyxl') as w:
        df_display.to_excel(w, index=False, sheet_name='Dados')
    st.download_button("📥 Baixar XLSX", data=buf.getvalue(), file_name=filename,
                       mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", key=key)

def gerar_template_xlsx(df_produtos, colunas_preco, titulo):
    df = df_produtos[['sku', 'nome', 'categoria']].copy()
    for col in colunas_preco:
        df[col] = None
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine='openpyxl') as w:
        df.to_excel(w, index=False, sheet_name=titulo[:31])
    return buf.getvalue()

def processar_upload_xlsx(arquivo, colunas_esperadas):
    try:
        df = pd.read_excel(arquivo)
        faltantes = [c for c in colunas_esperadas if c not in df.columns]
        if faltantes: return None, f"Colunas faltantes: {', '.join(faltantes)}"
        return df, None
    except Exception as e:
        return None, str(e)

# ============================================================
# RECÁLCULO EM TEMPO REAL (aplica edições do data_editor)
# ============================================================

def recalcular_margens(df, editor_key, imp_dec, extra=0, modo='simples', df_frete=None):
    """
    Recalcula margens baseado em edições pendentes no st.data_editor.
    Isso permite que o usuário veja a margem atualizada ao digitar o preço,
    sem precisar salvar no banco.

    modo='ml' → duas colunas preco_cl/preco_pr
    modo='shopee' → regra escalonada
    modo='simples' → uma coluna preco_venda (Amazon, Genérico)
    modo='b2b' → inclui maquina_pct no cálculo
    """
    if editor_key not in st.session_state:
        return df
    state = st.session_state[editor_key]
    edits = state.get("edited_rows", {}) if isinstance(state, dict) else {}
    if not edits:
        return df

    df = df.copy()
    for row_str, changes in edits.items():
        idx = int(row_str)
        if idx >= len(df):
            continue
        # Aplicar todas as mudanças à linha
        for col, val in changes.items():
            if col in df.columns:
                df.at[df.index[idx], col] = val

        r = df.iloc[idx]
        custo = r.get('custo', 0) or 0
        mc_min_val = r.get('mc_min', 0) or 0
        mc_esp_val = r.get('mc_esp', 0) or 0

        if modo == 'ml':
            # Recalcular Clássico
            peso_r = _num(r.get('_peso')) if '_peso' in df.columns else _num(r.get('peso_kg'))
            pc = r.get('preco_cl')
            if pc and not pd.isna(pc) and pc > 0:
                com_cl = (r.get('com_cl') or 11.5) / 100
                # Preço mudou e o frete não foi digitado à mão → frete da tabela na nova faixa
                if df_frete is not None and (('preco_cl' in changes and 'tf_cl' not in changes)
                                             or _num(df.iloc[idx].get('tf_cl')) is None):
                    df.at[df.index[idx], 'tf_cl'] = frete_ml(df_frete, peso_r, float(pc))
                tf_cl = _num(df.iloc[idx].get('tf_cl')) or FRETE_ML_SEM_PESO
                ma_cl, mp_cl = calcular_margem(pc, custo, com_cl, tf_cl, imp_dec, extra)
                df.at[df.index[idx], 'mg_cl'] = mp_cl
                df.at[df.index[idx], 'mg_abs_cl'] = ma_cl
                df.at[df.index[idx], 'sinal'] = semaforo(mp_cl, mc_min_val, mc_esp_val)

            # Recalcular Premium
            pp = r.get('preco_pr')
            if pp and not pd.isna(pp) and pp > 0:
                com_pr = (r.get('com_pr') or 16.5) / 100
                if df_frete is not None and (('preco_pr' in changes and 'tf_pr' not in changes)
                                             or _num(df.iloc[idx].get('tf_pr')) is None):
                    df.at[df.index[idx], 'tf_pr'] = frete_ml(df_frete, peso_r, float(pp))
                tf_pr = _num(df.iloc[idx].get('tf_pr')) or FRETE_ML_SEM_PESO
                ma_pr, mp_pr = calcular_margem(pp, custo, com_pr, tf_pr, imp_dec, extra)
                df.at[df.index[idx], 'mg_pr'] = mp_pr
                df.at[df.index[idx], 'mg_abs_pr'] = ma_pr

        elif modo == 'shopee':
            preco = r.get('preco_venda')
            if preco and not pd.isna(preco) and preco > 0:
                if preco <= 79.99: com, taxa = 20.0, 4.0
                elif preco <= 99.99: com, taxa = 14.0, 16.0
                elif preco <= 199.99: com, taxa = 14.0, 20.0
                else: com, taxa = 14.0, 26.0
                df.at[df.index[idx], 'com_pct'] = com
                df.at[df.index[idx], 'taxa_fixa'] = taxa
                ma, mp = calcular_margem(preco, custo, com / 100, taxa, imp_dec)
                df.at[df.index[idx], 'mg_pct'] = mp
                df.at[df.index[idx], 'mg_abs'] = ma
                df.at[df.index[idx], 'sinal'] = semaforo(mp, mc_min_val, mc_esp_val)

        elif modo == 'b2b':
            preco = r.get('preco_venda')
            if preco and not pd.isna(preco) and preco > 0:
                com_total = ((r.get('com_pct') or 0) + (r.get('maquina_pct') or 0)) / 100
                row_imp = (r.get('imp_pct') or 0) / 100 if 'imp_pct' in df.columns and pd.notna(r.get('imp_pct')) else imp_dec
                ma, mp = calcular_margem(preco, custo, com_total, 0, row_imp)
                df.at[df.index[idx], 'mg_pct'] = mp
                df.at[df.index[idx], 'mg_abs'] = ma
                df.at[df.index[idx], 'sinal'] = semaforo(mp, mc_min_val, mc_esp_val)

        else:  # simples (Amazon, Genérico)
            preco = r.get('preco_venda')
            if preco and not pd.isna(preco) and preco > 0:
                com = (r.get('com_pct') or 0) / 100
                taxa = r.get('taxa_frete') if 'taxa_frete' in df.columns else (r.get('taxa_fixa') or 0)
                # Usar imposto da linha se disponível (Amazon tem imp variável por ASIN)
                row_imp = (r.get('imp_pct') or 0) / 100 if 'imp_pct' in df.columns and pd.notna(r.get('imp_pct')) else imp_dec
                ma, mp = calcular_margem(preco, custo, com, taxa or 0, row_imp, extra)
                df.at[df.index[idx], 'mg_pct'] = mp
                df.at[df.index[idx], 'mg_abs'] = ma
                df.at[df.index[idx], 'sinal'] = semaforo(mp, mc_min_val, mc_esp_val)

    return df


# ============================================================
# SALVAR
# ============================================================

def salvar_precos(engine, rows_list, marketplace, loja, logistica, usuario):
    count = 0
    with engine.connect() as conn:
        for row in rows_list:
            preco = row.get('preco_venda')
            if preco is None or pd.isna(preco) or preco <= 0:
                continue
            conn.execute(text("""
                INSERT INTO dim_precos_marketplace
                    (sku, marketplace, loja, logistica, preco_venda,
                     comissao_percentual_override, frete_override, taxa_fixa_override,
                     updated_at, updated_by)
                VALUES (:sku, :mkt, :loja, :log, :preco, :com, :frete, :taxa, NOW(), :usr)
                ON CONFLICT (sku, marketplace, loja, logistica)
                DO UPDATE SET preco_venda=EXCLUDED.preco_venda,
                    comissao_percentual_override=EXCLUDED.comissao_percentual_override,
                    frete_override=EXCLUDED.frete_override,
                    taxa_fixa_override=EXCLUDED.taxa_fixa_override,
                    updated_at=NOW(), updated_by=EXCLUDED.updated_by
            """), {"sku": row['sku'], "mkt": marketplace, "loja": loja, "log": logistica,
                   "preco": float(preco),
                   "com": float(row['comissao']) / 100 if row.get('comissao') else None,
                   "frete": float(row['frete']) if row.get('frete') else None,
                   "taxa": float(row['taxa']) if row.get('taxa') else None,
                   "usr": usuario})
            count += 1
        conn.commit()
    return count

def _upload_precos_widget(engine, df_prod, marketplace, loja, key_prefix, usuario):
    with st.expander("📤 Upload em massa", expanded=False):
        cols_template = ["preco_venda", "comissao_pct", "taxa_fixa", "frete"]
        xlsx_data = gerar_template_xlsx(df_prod, cols_template, f"{marketplace}_{loja}")
        st.download_button("📄 Baixar template", data=xlsx_data,
                          file_name=f"template_{marketplace}_{loja}.xlsx", key=f"tmpl_{key_prefix}")
        logistica = st.text_input("Logística", value="Clássico", key=f"log_{key_prefix}")
        arquivo = st.file_uploader("Subir XLSX preenchido", type=["xlsx"], key=f"file_{key_prefix}")
        if arquivo and st.button("📥 Processar upload", key=f"proc_{key_prefix}"):
            df_up, err = processar_upload_xlsx(arquivo, ["sku", "preco_venda"])
            if err:
                st.error(f"❌ {err}")
            else:
                saves = []
                for _, r in df_up.iterrows():
                    pv = r.get('preco_venda')
                    if pd.isna(pv) or not pv or float(pv) <= 0: continue
                    saves.append({'sku': str(r['sku']).strip(), 'preco_venda': float(pv),
                                  'comissao': float(r['comissao_pct']) if pd.notna(r.get('comissao_pct')) else None,
                                  'frete': float(r['frete']) if pd.notna(r.get('frete')) else None,
                                  'taxa': float(r['taxa_fixa']) if pd.notna(r.get('taxa_fixa')) else None})
                cnt = salvar_precos(engine, saves, marketplace, loja, logistica, usuario)
                if cnt > 0:
                    st.success(f"✅ {cnt} preços importados!")
                    carregar_precos_salvos.clear()


# ============================================================
# TAB MERCADO LIVRE
# ============================================================

DIVERGENCIA_PACOTE = 0.30   # informado × medido diferem mais de 30% no peso faturável


def divergencias_pacote(df_pac, df_frete, vendas, loja):
    """Anúncios da loja cujo pacote INFORMADO (por onde o ML cobra) difere do MEDIDO pelo ML,
    com o R$ em jogo nos últimos 30 dias: (frete pelo informado − frete pelo medido) × unidades.
    Positivo = pagamos a mais (caixa informada maior); negativo = risco (o ML pode corrigir)."""
    if df_pac is None or df_pac.empty:
        return pd.DataFrame()
    d = df_pac[df_pac['loja'] == loja].drop_duplicates('anuncio_id').copy()
    d['inf'] = pd.to_numeric(d['faturavel_informado_kg'], errors='coerce')
    d['med'] = pd.to_numeric(d['faturavel_medido_kg'], errors='coerce')
    d = d[(d['inf'] > 0) & (d['med'] > 0)]
    d = d[(d['inf'] - d['med']).abs() / d['med'] > DIVERGENCIA_PACOTE]
    if d.empty:
        return pd.DataFrame()
    v = vendas[['anuncio_id', 'unidades', 'preco_medio']] if vendas is not None and not vendas.empty \
        else pd.DataFrame(columns=['anuncio_id', 'unidades', 'preco_medio'])
    d = d.merge(v, on='anuncio_id', how='left')
    linhas = []
    for _, r in d.iterrows():
        un = int(_num(r.get('unidades')) or 0)
        preco = _num(r.get('preco_medio'))
        f_inf = buscar_frete_ml(df_frete, float(r['inf']), preco) if preco else None
        f_med = buscar_frete_ml(df_frete, float(r['med']), preco) if preco else None
        em_jogo = round((f_inf - f_med) * un, 2) if f_inf is not None and f_med is not None else None
        linhas.append({'anuncio': r['anuncio_id'], 'sku': r['sku'],
                       'informado_kg': round(float(r['inf']), 2), 'medido_kg': round(float(r['med']), 2),
                       'un_30d': un, 'preco_medio': round(preco, 2) if preco else None,
                       'frete_informado': f_inf, 'frete_medido': f_med, 'em_jogo_30d': em_jogo})
    out = pd.DataFrame(linhas)
    return out.sort_values('em_jogo_30d', key=lambda s: pd.to_numeric(s, errors='coerce').abs().fillna(0),
                           ascending=False)


def render_divergencia_pacote(engine, df_pac, df_frete, loja):
    try:
        vendas = carregar_vendas_anuncio_30d(engine, loja)
    except Exception:
        vendas = pd.DataFrame()
    div = divergencias_pacote(df_pac, df_frete, vendas, loja)
    titulo = f"📦 Caixa informada × medida pelo ML — {len(div)} anúncio(s) com mais de 30% de diferença"
    with st.expander(titulo, expanded=False):
        if div.empty:
            st.caption("Nenhuma divergência (ou o peso dos anúncios ainda não foi coletado).")
            return
        st.caption("O ML cobra o frete pelo pacote INFORMADO no anúncio (o maior entre peso e cubado ÷ 6000). "
                   "Em jogo 30d positivo = pagamos a mais: corrigir peso e medidas do anúncio para o medido. "
                   "Negativo = hoje pagamos menos, mas o ML pode corrigir e o frete sobe. Peso do ML não conferido.")
        st.dataframe(div, hide_index=True, use_container_width=True, column_config={
            'anuncio': "Anúncio", 'sku': "SKU",
            'informado_kg': st.column_config.NumberColumn("Informado kg", format="%.2f"),
            'medido_kg': st.column_config.NumberColumn("Medido ML kg", format="%.2f"),
            'un_30d': st.column_config.NumberColumn("Un. 30d"),
            'preco_medio': st.column_config.NumberColumn("Preço médio", format="R$ %.2f"),
            'frete_informado': st.column_config.NumberColumn("Frete hoje", format="R$ %.2f"),
            'frete_medido': st.column_config.NumberColumn("Frete corrigido", format="R$ %.2f"),
            'em_jogo_30d': st.column_config.NumberColumn("Em jogo 30d", format="R$ %.2f")})


def render_tab_ml(engine, perfil, usuario):
    st.subheader("📦 Mercado Livre")

    df_lojas = carregar_lojas(engine)
    ml_lojas = df_lojas[df_lojas['marketplace'].str.upper().str.contains('MERCADO')].copy()
    if perfil == "GESTOR":
        gl = carregar_lojas_gestor(engine, usuario)
        permitidas = gl[gl['marketplace'].str.upper().str.contains('MERCADO')]['loja'].tolist()
        ml_lojas = ml_lojas[ml_lojas['loja'].isin(permitidas)]
    if ml_lojas.empty:
        st.warning("Nenhuma loja ML encontrada ou sem permissão."); return

    ml_lojas['_order'] = ml_lojas['loja'].apply(lambda x: ML_LOJA_ORDER.index(x) if x in ML_LOJA_ORDER else 99)
    ml_lojas = ml_lojas.sort_values('_order')
    lojas_list = ml_lojas['loja'].tolist()

    try:
        df_frete = carregar_frete_ml(engine)
    except Exception:
        df_frete = pd.DataFrame()

    df_prod = carregar_produtos(engine)
    df_vendas = carregar_vendas_30d(engine, tuple(lojas_list))
    df_precos = carregar_precos_salvos(engine, "Mercado Livre")
    df_pac = carregar_pacote_ml(engine)

    sub_tabs = st.tabs(lojas_list)
    for idx, loja in enumerate(lojas_list):
        with sub_tabs[idx]:
            loja_info = ml_lojas[ml_lojas['loja'] == loja].iloc[0]
            imp_raw = float(loja_info.get('imposto', 0) or 0)
            imp_dec = imp_raw / 100 if imp_raw > 1 else imp_raw
            extra = 6.0 if 'yannisp' in loja.lower().replace('-', '').replace(' ', '') else 0.0

            c1, c2, c3 = st.columns(3)
            show_class = c1.checkbox("🔵 Clássico (11,5%)", True, key=f"ml_cl_{loja}")
            show_prem = c2.checkbox("🟣 Premium (16,5%)", True, key=f"ml_pr_{loja}")
            show_ref = c3.checkbox("📊 Preços Referência", False, key=f"ml_ref_{loja}")

            st.caption(f"Imposto {imp_raw:.0f}% | Frete por peso e faixa de preço (tabela ML, em Configurações) em qualquer preço"
                       f" | abaixo de R\\$19: no máximo metade do preço | peso: o do cadastro; sem cadastro, o do"
                       f" anúncio no ML (medido no Full, senão o informado — não conferido); sem nenhum: R\\${FRETE_ML_SEM_PESO:.2f}"
                       f"{' | +R$6,00 Yanni SP' if extra > 0 else ''}")
            legenda_semaforo()
            termo = filtro_busca(f"busca_ml_{loja}")

            rows = []
            for _, p in df_prod.iterrows():
                sku = p['sku']
                custo = p.get('custo_sku', 0) or 0
                mc_min = normalizar_margem(p.get('margem_minima'))
                mc_des = normalizar_margem(p.get('margem_desejavel'))
                peso = _num(peso_efetivo(p.get('largura'), p.get('comprimento'), p.get('altura'), p.get('peso_bruto')))
                origem_peso = 'Cadastro' if peso else None
                if not peso:  # cadastro sem peso: usa o pacote do anúncio no ML
                    peso, origem_peso = peso_ml_do_sku(df_pac, loja, sku)

                v = df_vendas[(df_vendas['sku'] == sku) & (df_vendas['loja'] == loja)]
                qtd_v = int(v['qtd_vendas_30d'].sum()) if not v.empty else 0
                mr = round(float(v['margem_real_30d'].mean()), 1) if not v.empty and v['margem_real_30d'].notna().any() else None

                def get_salvo(log):
                    s = df_precos[(df_precos['sku'] == sku) & (df_precos['loja'] == loja) & (df_precos['logistica'] == log)]
                    if s.empty: return {}
                    r = s.iloc[0]
                    return {'preco': r.get('preco_venda'), 'com': r.get('comissao_percentual_override'),
                            'frete': r.get('frete_override'), 'taxa': r.get('taxa_fixa_override')}

                sv_cl = get_salvo("Clássico")
                sv_pr = get_salvo("Premium")

                row = {'sku': sku, 'produto': p['nome'], 'categoria': p['categoria'],
                       'tag': classificar_tag(qtd_v), 'real_30d': mr,
                       'custo': custo, 'mc_esp': mc_des, 'mc_min': mc_min,
                       'peso_kg': round(peso, 2) if peso else None,
                       'origem_peso': origem_peso or 'sem peso (frete R$ 6,75)',
                       '_peso': peso}  # sem arredondar: é o que decide a faixa de frete (coluna oculta)

                # --- Clássico ---
                pc = sv_cl.get('preco')
                com_cl = (sv_cl.get('com') or 0) * 100 if sv_cl.get('com') else 11.5
                tf_cl = _num(sv_cl.get('frete')) or _num(sv_cl.get('taxa')) or (frete_ml(df_frete, peso, pc) if pc else None)
                ma_cl, mp_cl = calcular_margem(pc, custo, com_cl / 100, tf_cl, imp_dec, extra)
                row.update({'preco_cl': pc, 'com_cl': round(com_cl, 1),
                            'tf_cl': round(tf_cl, 2) if tf_cl is not None else None,
                            'mg_cl': mp_cl, 'mg_abs_cl': ma_cl})

                # Refs Clássico (só se margens > 0) — frete da tabela na faixa do preço sugerido
                if show_ref:
                    row['ref_min_cl'] = preco_sugerido_ml(custo, 0.115, imp_dec, mc_min, extra, df_frete, peso)
                    row['ref_esp_cl'] = preco_sugerido_ml(custo, 0.115, imp_dec, mc_des, extra, df_frete, peso)

                # Coluna separadora
                row['_sep'] = ""

                # --- Premium ---
                pp = sv_pr.get('preco')
                com_pr = (sv_pr.get('com') or 0) * 100 if sv_pr.get('com') else 16.5
                tf_pr = _num(sv_pr.get('frete')) or _num(sv_pr.get('taxa')) or (frete_ml(df_frete, peso, pp) if pp else None)
                ma_pr, mp_pr = calcular_margem(pp, custo, com_pr / 100, tf_pr, imp_dec, extra)
                row.update({'preco_pr': pp, 'com_pr': round(com_pr, 1),
                            'tf_pr': round(tf_pr, 2) if tf_pr is not None else None,
                            'mg_pr': mp_pr, 'mg_abs_pr': ma_pr})

                # Refs Premium (só se margens > 0) — frete da tabela na faixa do preço sugerido
                if show_ref:
                    row['ref_min_pr'] = preco_sugerido_ml(custo, 0.165, imp_dec, mc_min, extra, df_frete, peso)
                    row['ref_esp_pr'] = preco_sugerido_ml(custo, 0.165, imp_dec, mc_des, extra, df_frete, peso)

                row['sinal'] = semaforo(mp_cl, p.get('margem_minima'), p.get('margem_desejavel'))
                rows.append(row)

            df = pd.DataFrame(rows)
            if df.empty:
                st.info("Nenhum produto ativo."); continue

            df = aplicar_filtro(df, termo)
            com_preco = ((df['preco_cl'].notna() & (df['preco_cl'] > 0)) |
                         (df['preco_pr'].notna() & (df['preco_pr'] > 0))).sum()

            # Column config
            cc = {
                'sinal': st.column_config.TextColumn("🚦", width="tiny", disabled=True),
                'sku': st.column_config.TextColumn("SKU", disabled=True, width="small"),
                'produto': st.column_config.TextColumn("Produto", disabled=True, width="medium"),
                'categoria': st.column_config.TextColumn("Cat.", disabled=True, width="small"),
                'tag': st.column_config.TextColumn("🏷️", disabled=True, width="small"),
                'real_30d': st.column_config.NumberColumn("Real 30d", format="%.1f%%", disabled=True, width="small"),
                'peso_kg': st.column_config.NumberColumn("Peso kg", format="%.2f", disabled=True, width="small"),
                'origem_peso': st.column_config.TextColumn("Origem peso", disabled=True, width="small"),
                '_sep': st.column_config.TextColumn("│", disabled=True, width="tiny"),
            }
            col_order = ['sinal', 'sku', 'produto', 'categoria', 'tag', 'real_30d']

            if perfil in PERFIS_COM_CUSTO:
                cc['custo'] = st.column_config.NumberColumn("Custo", format="R$ %.2f", disabled=True, width="small")
                cc['mc_esp'] = st.column_config.NumberColumn("MC Esp%", format="%.0f%%", disabled=True, width="tiny")
                cc['mc_min'] = st.column_config.NumberColumn("MC Mín%", format="%.0f%%", disabled=True, width="tiny")
                col_order += ['custo', 'mc_esp', 'mc_min']
            col_order += ['peso_kg', 'origem_peso']

            # BLOCO CLÁSSICO
            if show_class:
                if show_ref:
                    cc['ref_min_cl'] = st.column_config.NumberColumn("🔵Ref.Mín", format="R$ %.2f", disabled=True, width="small")
                    cc['ref_esp_cl'] = st.column_config.NumberColumn("🔵Ref.Esp", format="R$ %.2f", disabled=True, width="small")
                    col_order += ['ref_min_cl', 'ref_esp_cl']
                cc.update({
                    'preco_cl': st.column_config.NumberColumn("🟠🔵 Preço Cl.", format="R$ %.2f", min_value=0, width="small"),
                    'com_cl': st.column_config.NumberColumn("🔵Com%", format="%.1f%%", min_value=0, width="tiny"),
                    'tf_cl': st.column_config.NumberColumn("🔵Taxa/Frt", format="R$ %.2f", min_value=0, width="small"),
                    'mg_cl': st.column_config.NumberColumn("🔵Mg%", format="%.1f%%", disabled=True, width="small"),
                })
                col_order += ['preco_cl', 'com_cl', 'tf_cl', 'mg_cl']
                if perfil in PERFIS_COM_CUSTO:
                    cc['mg_abs_cl'] = st.column_config.NumberColumn("🔵Mg R$", format="R$ %.2f", disabled=True, width="small")
                    col_order.append('mg_abs_cl')

            # SEPARADOR entre Clássico e Premium
            if show_class and show_prem:
                col_order.append('_sep')

            # BLOCO PREMIUM
            if show_prem:
                if show_ref:
                    cc['ref_min_pr'] = st.column_config.NumberColumn("🟣Ref.Mín", format="R$ %.2f", disabled=True, width="small")
                    cc['ref_esp_pr'] = st.column_config.NumberColumn("🟣Ref.Esp", format="R$ %.2f", disabled=True, width="small")
                    col_order += ['ref_min_pr', 'ref_esp_pr']
                cc.update({
                    'preco_pr': st.column_config.NumberColumn("🟠🟣 Preço Pr.", format="R$ %.2f", min_value=0, width="small"),
                    'com_pr': st.column_config.NumberColumn("🟣Com%", format="%.1f%%", min_value=0, width="tiny"),
                    'tf_pr': st.column_config.NumberColumn("🟣Taxa/Frt", format="R$ %.2f", min_value=0, width="small"),
                    'mg_pr': st.column_config.NumberColumn("🟣Mg%", format="%.1f%%", disabled=True, width="small"),
                })
                col_order += ['preco_pr', 'com_pr', 'tf_pr', 'mg_pr']
                if perfil in PERFIS_COM_CUSTO:
                    cc['mg_abs_pr'] = st.column_config.NumberColumn("🟣Mg R$", format="R$ %.2f", disabled=True, width="small")
                    col_order.append('mg_abs_pr')

            for c in df.columns:
                if c not in col_order and c not in cc:
                    cc[c] = None

            # Recalcular margens com edições pendentes
            df = recalcular_margens(df, f"ed_ml_{loja}", imp_dec, extra, modo='ml', df_frete=df_frete)

            edited = st.data_editor(df, column_config=cc, column_order=col_order,
                                     use_container_width=True, hide_index=True,
                                     num_rows="fixed", height=EDITOR_HEIGHT, key=f"ed_ml_{loja}")

            mg_media = edited['mg_cl'].mean() if edited['mg_cl'].notna().any() else 0
            c1, c2, c3, c4, c5, c6 = st.columns(6)
            c1.metric("SKUs", len(edited)); c2.metric("Com preço", int(com_preco))
            c3.metric("Margem média", f"{mg_media:.1f}%")
            c4.metric("🟢", (edited['sinal'] == '🟢').sum())
            c5.metric("🟡", (edited['sinal'] == '🟡').sum())
            c6.metric("🔴", (edited['sinal'] == '🔴').sum())

            render_divergencia_pacote(engine, df_pac, df_frete, loja)

            bc1, bc2, bc3 = st.columns(3)
            with bc1:
                if st.button(f"💾 Salvar — {loja}", key=f"sv_ml_{loja}"):
                    saves_cl, saves_pr = [], []
                    for _, r in edited.iterrows():
                        peso_s = _num(r.get('_peso'))
                        if r.get('preco_cl') and r['preco_cl'] > 0:
                            fr = frete_para_salvar(df_frete, peso_s, r['preco_cl'], r.get('tf_cl'))
                            saves_cl.append({'sku': r['sku'], 'preco_venda': r['preco_cl'],
                                            'comissao': r.get('com_cl', 11.5), 'frete': fr, 'taxa': fr})
                        if r.get('preco_pr') and r['preco_pr'] > 0:
                            fr = frete_para_salvar(df_frete, peso_s, r['preco_pr'], r.get('tf_pr'))
                            saves_pr.append({'sku': r['sku'], 'preco_venda': r['preco_pr'],
                                            'comissao': r.get('com_pr', 16.5), 'frete': fr, 'taxa': fr})
                    cnt = (salvar_precos(engine, saves_cl, "Mercado Livre", loja, "Clássico", usuario) if saves_cl else 0) + \
                          (salvar_precos(engine, saves_pr, "Mercado Livre", loja, "Premium", usuario) if saves_pr else 0)
                    if cnt > 0:
                        st.success(f"✅ {cnt} preços salvos!")
                        carregar_precos_salvos.clear()
                    else:
                        st.warning("Nenhum preço válido.")
            with bc2:
                botao_download_xlsx(edited[col_order], f"dl_ml_{loja}", f"tabela_ML_{loja}.xlsx")
            with bc3:
                _upload_precos_widget(engine, df_prod, "Mercado Livre", loja, f"up_ml_{loja}", usuario)


# ============================================================
# TAB SHOPEE
# ============================================================

def render_tab_shopee(engine, perfil, usuario):
    st.subheader("🛒 Shopee")
    st.caption("Regras: ≤R$79,99→20%+R$4 | R$80-99,99→14%+R$16 | R$100-199,99→14%+R$20 | >R$199,99→14%+R$26")

    df_lojas = carregar_lojas(engine)
    sp_lojas = df_lojas[df_lojas['marketplace'].str.upper().str.contains('SHOPEE')]
    if perfil == "GESTOR":
        gl = carregar_lojas_gestor(engine, usuario)
        permitidas = gl[gl['marketplace'].str.upper().str.contains('SHOPEE')]['loja'].tolist()
        sp_lojas = sp_lojas[sp_lojas['loja'].isin(permitidas)]
    if sp_lojas.empty:
        st.warning("Nenhuma loja Shopee ou sem permissão."); return

    lojas_list = sp_lojas['loja'].tolist()
    df_prod = carregar_produtos(engine)
    df_vendas = carregar_vendas_30d(engine, tuple(lojas_list))
    df_precos = carregar_precos_salvos(engine, "Shopee")

    sub_tabs = st.tabs(lojas_list)
    for idx, loja in enumerate(lojas_list):
        with sub_tabs[idx]:
            loja_info = sp_lojas[sp_lojas['loja'] == loja].iloc[0]
            imp_raw = float(loja_info.get('imposto', 0) or 0)
            imp_dec = imp_raw / 100 if imp_raw > 1 else imp_raw

            show_ref = st.checkbox("📊 Preços Referência", False, key=f"sp_ref_{loja}")
            legenda_semaforo()
            termo = filtro_busca(f"busca_sp_{loja}")

            rows = []
            for _, p in df_prod.iterrows():
                sku = p['sku']; custo = p.get('custo_sku', 0) or 0
                mc_min = normalizar_margem(p.get('margem_minima'))
                mc_des = normalizar_margem(p.get('margem_desejavel'))
                v = df_vendas[(df_vendas['sku'] == sku) & (df_vendas['loja'] == loja)]
                qtd_v = int(v['qtd_vendas_30d'].sum()) if not v.empty else 0
                mr = round(float(v['margem_real_30d'].mean()), 1) if not v.empty and v['margem_real_30d'].notna().any() else None
                sv = df_precos[(df_precos['sku'] == sku) & (df_precos['loja'] == loja)]
                preco = float(sv.iloc[0]['preco_venda']) if not sv.empty and pd.notna(sv.iloc[0]['preco_venda']) else None
                if preco and preco > 0:
                    if preco <= 79.99: com, taxa = 20.0, 4.0
                    elif preco <= 99.99: com, taxa = 14.0, 16.0
                    elif preco <= 199.99: com, taxa = 14.0, 20.0
                    else: com, taxa = 14.0, 26.0
                else: com, taxa = 20.0, 4.0
                ma, mp = calcular_margem(preco, custo, com / 100, taxa, imp_dec)
                sinal = semaforo(mp, p.get('margem_minima'), p.get('margem_desejavel'))
                row = {'sinal': sinal, 'sku': sku, 'produto': p['nome'], 'categoria': p['categoria'],
                       'tag': classificar_tag(qtd_v), 'real_30d': mr, 'custo': custo, 'mc_esp': mc_des, 'mc_min': mc_min,
                       'preco_venda': preco, 'com_pct': com, 'taxa_fixa': taxa, 'mg_pct': mp, 'mg_abs': ma}
                if show_ref:
                    row['ref_min'] = preco_sugerido(custo, 0.20, 4.0, imp_dec, mc_min)
                    row['ref_esp'] = preco_sugerido(custo, 0.20, 4.0, imp_dec, mc_des)
                rows.append(row)

            df = pd.DataFrame(rows)
            df = aplicar_filtro(df, termo)

            cc = {'sinal': st.column_config.TextColumn("🚦", disabled=True, width="tiny"),
                  'sku': st.column_config.TextColumn("SKU", disabled=True, width="small"),
                  'produto': st.column_config.TextColumn("Produto", disabled=True, width="medium"),
                  'categoria': st.column_config.TextColumn("Cat.", disabled=True, width="small"),
                  'tag': st.column_config.TextColumn("🏷️", disabled=True, width="small"),
                  'real_30d': st.column_config.NumberColumn("Real 30d", format="%.1f%%", disabled=True, width="small"),
                  'preco_venda': st.column_config.NumberColumn("🟠 Preço", format="R$ %.2f", min_value=0, width="small"),
                  'com_pct': st.column_config.NumberColumn("Com.%", format="%.0f%%", disabled=True, width="tiny"),
                  'taxa_fixa': st.column_config.NumberColumn("Taxa", format="R$ %.2f", disabled=True, width="tiny"),
                  'mg_pct': st.column_config.NumberColumn("Margem%", format="%.1f%%", disabled=True, width="small"),
                  'mg_abs': st.column_config.NumberColumn("Margem R$", format="R$ %.2f", disabled=True, width="small")}
            col_order = ['sinal', 'sku', 'produto', 'categoria', 'tag', 'real_30d']
            if perfil in PERFIS_COM_CUSTO:
                cc['custo'] = st.column_config.NumberColumn("Custo", format="R$ %.2f", disabled=True, width="small")
                cc['mc_esp'] = st.column_config.NumberColumn("MC Esp%", format="%.0f%%", disabled=True, width="tiny")
                cc['mc_min'] = st.column_config.NumberColumn("MC Mín%", format="%.0f%%", disabled=True, width="tiny")
                col_order += ['custo', 'mc_esp', 'mc_min']
            if show_ref:
                cc['ref_min'] = st.column_config.NumberColumn("Ref.Mín", format="R$ %.2f", disabled=True, width="small")
                cc['ref_esp'] = st.column_config.NumberColumn("Ref.Esp", format="R$ %.2f", disabled=True, width="small")
                col_order += ['ref_min', 'ref_esp']
            col_order += ['preco_venda', 'com_pct', 'taxa_fixa', 'mg_pct']
            if perfil in PERFIS_COM_CUSTO: col_order.append('mg_abs')

            # Recalcular margens com edições pendentes
            df = recalcular_margens(df, f"ed_sp_{loja}", imp_dec, modo='shopee')

            edited = st.data_editor(df, column_config=cc, column_order=col_order,
                                     use_container_width=True, hide_index=True,
                                     num_rows="fixed", height=EDITOR_HEIGHT, key=f"ed_sp_{loja}")
            bc1, bc2 = st.columns(2)
            with bc1:
                if st.button(f"💾 Salvar — {loja}", key=f"sv_sp_{loja}"):
                    saves = [{'sku': r['sku'], 'preco_venda': r['preco_venda'], 'comissao': None, 'frete': None, 'taxa': None}
                             for _, r in edited.iterrows() if r.get('preco_venda') and r['preco_venda'] > 0]
                    cnt = salvar_precos(engine, saves, "Shopee", loja, "Shopee", usuario)
                    if cnt > 0: st.success(f"✅ {cnt} salvos!"); carregar_precos_salvos.clear()
            with bc2:
                botao_download_xlsx(edited[col_order], f"dl_sp_{loja}", f"tabela_Shopee_{loja}.xlsx")


# ============================================================
# TAB AMAZON — Simplificada
# ============================================================

def render_tab_amazon(engine, perfil, usuario):
    st.subheader("📦 Amazon")

    df_configs = carregar_configs_amazon(engine)
    if df_configs.empty:
        st.info("Nenhum ASIN cadastrado em Configurações > Amazon."); return

    df_precos = carregar_precos_salvos(engine, "Amazon")

    try: df_frete_dba = carregar_frete_amazon(engine, 'DBA')
    except: df_frete_dba = pd.DataFrame()
    try: df_frete_fba = carregar_frete_amazon(engine, 'FBA')
    except: df_frete_fba = pd.DataFrame()

    df_lojas_all = carregar_lojas(engine)
    amz_lojas = df_lojas_all[df_lojas_all['marketplace'].str.upper().str.contains('AMAZON')]

    show_ref = st.checkbox("📊 Preços Referência", False, key="amz_ref")
    st.caption("DBA: <R$30→R$4,50 | R$30-49,99→R$6,50 | R$50-78,99→R$6,75 | ≥R$79→tabela peso")
    legenda_semaforo()
    termo = filtro_busca("busca_amz")

    rows = []
    for asin in df_configs['asin'].unique():
        configs_asin = df_configs[df_configs['asin'] == asin]
        first = configs_asin.iloc[0]
        sku = first['sku']; custo = first.get('custo_sku', 0) or 0
        mc_min = normalizar_margem(first.get('margem_minima'))
        mc_des = normalizar_margem(first.get('margem_desejavel'))
        larg = first.get('largura') if pd.notna(first.get('largura')) else None
        comp = first.get('comprimento') if pd.notna(first.get('comprimento')) else None
        alt = first.get('altura') if pd.notna(first.get('altura')) else None
        peso_br = first.get('peso_bruto') if pd.notna(first.get('peso_bruto')) else None
        peso_efe = peso_efetivo(larg, comp, alt, peso_br)
        titulo = str(first['nome'])[:50] if pd.notna(first.get('nome')) else ''

        # Imposto: usar loja do config ou padrão 10%
        loja_cfg = first.get('loja', 'AMAZON')
        lj_info = amz_lojas[amz_lojas['loja'] == loja_cfg]
        imp_dec = 0.10
        if not lj_info.empty:
            ir = float(lj_info.iloc[0].get('imposto', 0) or 0)
            imp_dec = ir / 100 if ir > 1 else ir

        for log in configs_asin['logistica'].unique():
            cfg = configs_asin[configs_asin['logistica'] == log].iloc[0]
            com_cfg = float(cfg.get('comissao_percentual', 0) or 0)
            com_pct = com_cfg * 100 if com_cfg < 1 else com_cfg

            sv = df_precos[(df_precos['sku'] == asin) & (df_precos['logistica'] == log)]
            preco = float(sv.iloc[0]['preco_venda']) if not sv.empty and pd.notna(sv.iloc[0]['preco_venda']) else None
            com_ov = sv.iloc[0].get('comissao_percentual_override') if not sv.empty else None
            if com_ov and pd.notna(com_ov): com_pct = com_ov * 100 if com_ov < 1 else com_ov

            is_dba = 'dba' in log.lower()
            if is_dba:
                tf = taxa_fixa_dba(preco)
                if preco and preco >= 79 and peso_efe:
                    fa = buscar_frete_amazon(df_frete_dba, peso_efe, preco)
                    if fa: tf = fa
            else:
                frete_est = float(cfg.get('frete_estimado', 0) or 0)
                fa = buscar_frete_amazon(df_frete_fba, peso_efe, preco) if peso_efe and preco else None
                tf = frete_est or fa or 0
            frete_ov = sv.iloc[0].get('frete_override') if not sv.empty and pd.notna(sv.iloc[0].get('frete_override')) else None
            if frete_ov and pd.notna(frete_ov): tf = float(frete_ov)

            ma, mp = calcular_margem(preco, custo, com_pct / 100, tf, imp_dec)
            sinal = semaforo(mp, first.get('margem_minima'), first.get('margem_desejavel'))

            row = {'sinal': sinal, 'asin': asin, 'titulo': titulo, 'sku_nala': sku, 'logistica': log,
                   'custo': custo, 'mc_esp': mc_des, 'mc_min': mc_min,
                   'peso_efetivo': round(peso_efe, 3) if peso_efe else None,
                   'preco_venda': preco, 'com_pct': round(com_pct, 1),
                   'taxa_frete': round(tf, 2), 'imp_pct': round(imp_dec * 100, 1),
                   'mg_pct': mp, 'mg_abs': ma}
            if show_ref:
                row['ref_min'] = preco_sugerido(custo, com_pct / 100, tf or 6.50, imp_dec, mc_min)
                row['ref_esp'] = preco_sugerido(custo, com_pct / 100, tf or 6.50, imp_dec, mc_des)
            rows.append(row)

    df = pd.DataFrame(rows)
    if df.empty: st.info("Nenhum dado."); return

    df = aplicar_filtro(df, termo, col_sku='asin', col_nome='titulo')
    com_preco = (df['preco_venda'].notna() & (df['preco_venda'] > 0)).sum()

    cc = {'sinal': st.column_config.TextColumn("🚦", disabled=True, width="tiny"),
          'asin': st.column_config.TextColumn("ASIN", disabled=True, width="small"),
          'titulo': st.column_config.TextColumn("Título", disabled=True, width="medium"),
          'sku_nala': st.column_config.TextColumn("SKU", disabled=True, width="small"),
          'logistica': st.column_config.TextColumn("Log.", disabled=True, width="tiny"),
          'peso_efetivo': st.column_config.NumberColumn("Peso Efet.", format="%.3f", disabled=True, width="tiny"),
          'preco_venda': st.column_config.NumberColumn("🟠 Preço", format="R$ %.2f", min_value=0, width="small"),
          'com_pct': st.column_config.NumberColumn("Com.%", format="%.1f%%", min_value=0, width="tiny"),
          'taxa_frete': st.column_config.NumberColumn("Taxa/Frete", format="R$ %.2f", min_value=0, width="small"),
          'imp_pct': st.column_config.NumberColumn("Imp.%", format="%.1f%%", disabled=True, width="tiny"),
          'mg_pct': st.column_config.NumberColumn("Margem%", format="%.1f%%", disabled=True, width="small"),
          'mg_abs': st.column_config.NumberColumn("Margem R$", format="R$ %.2f", disabled=True, width="small")}

    col_order = ['sinal', 'asin', 'titulo', 'sku_nala', 'logistica']
    if perfil in PERFIS_COM_CUSTO:
        cc['custo'] = st.column_config.NumberColumn("Custo", format="R$ %.2f", disabled=True, width="small")
        cc['mc_esp'] = st.column_config.NumberColumn("MC Esp%", format="%.0f%%", disabled=True, width="tiny")
        cc['mc_min'] = st.column_config.NumberColumn("MC Mín%", format="%.0f%%", disabled=True, width="tiny")
        col_order += ['custo', 'mc_esp', 'mc_min']
    col_order.append('peso_efetivo')
    if show_ref:
        cc['ref_min'] = st.column_config.NumberColumn("Ref.Mín", format="R$ %.2f", disabled=True, width="small")
        cc['ref_esp'] = st.column_config.NumberColumn("Ref.Esp", format="R$ %.2f", disabled=True, width="small")
        col_order += ['ref_min', 'ref_esp']
    col_order += ['preco_venda', 'com_pct', 'taxa_frete', 'imp_pct', 'mg_pct']
    if perfil in PERFIS_COM_CUSTO: col_order.append('mg_abs')

    # Recalcular margens com edições pendentes
    df = recalcular_margens(df, "ed_amazon", imp_dec, modo='simples')

    edited = st.data_editor(df, column_config=cc, column_order=col_order,
                             use_container_width=True, hide_index=True,
                             num_rows="fixed", height=EDITOR_HEIGHT, key="ed_amazon")

    mg_media = edited['mg_pct'].mean() if edited['mg_pct'].notna().any() else 0
    m1, m2, m3, m4, m5, m6 = st.columns(6)
    m1.metric("ASINs", len(edited)); m2.metric("Com preço", int(com_preco))
    m3.metric("Margem média", f"{mg_media:.1f}%")
    m4.metric("🟢", (edited['sinal'] == '🟢').sum()); m5.metric("🟡", (edited['sinal'] == '🟡').sum())
    m6.metric("🔴", (edited['sinal'] == '🔴').sum())

    bc1, bc2 = st.columns(2)
    with bc1:
        if st.button("💾 Salvar preços Amazon", key="sv_amz"):
            saved = 0
            for _, r in edited.iterrows():
                pv = r.get('preco_venda')
                if not pv or pd.isna(pv) or pv <= 0: continue
                saved += salvar_precos(engine, [{'sku': r['asin'], 'preco_venda': pv,
                    'comissao': r.get('com_pct'), 'frete': r.get('taxa_frete'), 'taxa': r.get('taxa_frete')}],
                    "Amazon", "AMAZON", r['logistica'], usuario)
            if saved > 0:
                st.success(f"✅ {saved} salvos!")
                carregar_precos_salvos.clear()
            else:
                st.warning("Nenhum preço válido.")
    with bc2:
        botao_download_xlsx(edited[col_order], "dl_amz", "tabela_Amazon.xlsx")


# ============================================================
# TAB GENÉRICA — Shein, Magalu
# ============================================================

def render_tab_generica(engine, perfil, usuario, marketplace, logisticas_config):
    df_lojas = carregar_lojas(engine)
    mkt_lojas = df_lojas[df_lojas['marketplace'].str.upper().str.contains(marketplace.upper())]
    if perfil == "GESTOR":
        gl = carregar_lojas_gestor(engine, usuario)
        permitidas = gl[gl['marketplace'].str.upper().str.contains(marketplace.upper())]['loja'].tolist()
        mkt_lojas = mkt_lojas[mkt_lojas['loja'].isin(permitidas)]
    if mkt_lojas.empty: st.warning(f"Nenhuma loja {marketplace}."); return

    lojas_list = mkt_lojas['loja'].tolist()
    df_prod = carregar_produtos(engine)
    df_vendas = carregar_vendas_30d(engine, tuple(lojas_list))
    df_precos = carregar_precos_salvos(engine, marketplace)

    sub_tabs = st.tabs(lojas_list)
    for idx, loja in enumerate(lojas_list):
        with sub_tabs[idx]:
            loja_info = mkt_lojas[mkt_lojas['loja'] == loja].iloc[0]
            imp_raw = float(loja_info.get('imposto', 0) or 0)
            imp_dec = imp_raw / 100 if imp_raw > 1 else imp_raw

            for lconf in logisticas_config:
                show = st.checkbox(lconf['label'], lconf.get('default_on', True), key=f"{marketplace}_{lconf['nome']}_{loja}")
                if not show: continue
                st.markdown(f"##### {lconf['label']}")
                show_ref = st.checkbox("📊 Preços Referência", False, key=f"ref_{marketplace}_{lconf['nome']}_{loja}")
                legenda_semaforo()
                termo = filtro_busca(f"busca_{marketplace}_{lconf['nome']}_{loja}")

                com_def = lconf['comissao_default']; taxa_def = lconf['taxa_default']
                rows = []
                for _, p in df_prod.iterrows():
                    sku = p['sku']; custo = p.get('custo_sku', 0) or 0
                    mc_min = normalizar_margem(p.get('margem_minima'))
                    mc_des = normalizar_margem(p.get('margem_desejavel'))
                    v = df_vendas[(df_vendas['sku'] == sku) & (df_vendas['loja'] == loja)]
                    qtd_v = int(v['qtd_vendas_30d'].sum()) if not v.empty else 0
                    mr = round(float(v['margem_real_30d'].mean()), 1) if not v.empty and v['margem_real_30d'].notna().any() else None
                    sv = df_precos[(df_precos['sku'] == sku) & (df_precos['loja'] == loja) & (df_precos['logistica'] == lconf['nome'])]
                    preco = float(sv.iloc[0]['preco_venda']) if not sv.empty and pd.notna(sv.iloc[0]['preco_venda']) else None
                    com = com_def; taxa = taxa_def
                    ma, mp = calcular_margem(preco, custo, com / 100, taxa, imp_dec)
                    sinal = semaforo(mp, p.get('margem_minima'), p.get('margem_desejavel'))
                    row = {'sinal': sinal, 'sku': sku, 'produto': p['nome'], 'categoria': p['categoria'],
                           'tag': classificar_tag(qtd_v), 'real_30d': mr, 'custo': custo, 'mc_esp': mc_des, 'mc_min': mc_min,
                           'preco_venda': preco, 'com_pct': round(com, 1), 'taxa_fixa': round(taxa, 2),
                           'mg_pct': mp, 'mg_abs': ma}
                    if show_ref:
                        row['ref_min'] = preco_sugerido(custo, com / 100, taxa, imp_dec, mc_min)
                        row['ref_esp'] = preco_sugerido(custo, com / 100, taxa, imp_dec, mc_des)
                    rows.append(row)

                df = pd.DataFrame(rows)
                df = aplicar_filtro(df, termo)

                cc = {'sinal': st.column_config.TextColumn("🚦", disabled=True, width="tiny"),
                      'sku': st.column_config.TextColumn("SKU", disabled=True, width="small"),
                      'produto': st.column_config.TextColumn("Produto", disabled=True, width="medium"),
                      'categoria': st.column_config.TextColumn("Cat.", disabled=True, width="small"),
                      'tag': st.column_config.TextColumn("🏷️", disabled=True, width="small"),
                      'real_30d': st.column_config.NumberColumn("Real 30d", format="%.1f%%", disabled=True, width="small"),
                      'preco_venda': st.column_config.NumberColumn("🟠 Preço", format="R$ %.2f", min_value=0, width="small"),
                      'com_pct': st.column_config.NumberColumn("Com.%", format="%.1f%%", min_value=0, width="tiny"),
                      'taxa_fixa': st.column_config.NumberColumn("Taxa", format="R$ %.2f", min_value=0, width="small"),
                      'mg_pct': st.column_config.NumberColumn("Margem%", format="%.1f%%", disabled=True, width="small"),
                      'mg_abs': st.column_config.NumberColumn("Margem R$", format="R$ %.2f", disabled=True, width="small")}
                col_order = ['sinal', 'sku', 'produto', 'categoria', 'tag', 'real_30d']
                if perfil in PERFIS_COM_CUSTO:
                    cc['custo'] = st.column_config.NumberColumn("Custo", format="R$ %.2f", disabled=True, width="small")
                    cc['mc_esp'] = st.column_config.NumberColumn("MC Esp%", format="%.0f%%", disabled=True, width="tiny")
                    cc['mc_min'] = st.column_config.NumberColumn("MC Mín%", format="%.0f%%", disabled=True, width="tiny")
                    col_order += ['custo', 'mc_esp', 'mc_min']
                if show_ref:
                    cc['ref_min'] = st.column_config.NumberColumn("Ref.Mín", format="R$ %.2f", disabled=True, width="small")
                    cc['ref_esp'] = st.column_config.NumberColumn("Ref.Esp", format="R$ %.2f", disabled=True, width="small")
                    col_order += ['ref_min', 'ref_esp']
                col_order += ['preco_venda', 'com_pct', 'taxa_fixa', 'mg_pct']
                if perfil in PERFIS_COM_CUSTO: col_order.append('mg_abs')

                # Recalcular margens com edições pendentes
                df = recalcular_margens(df, f"ed_{marketplace}_{lconf['nome']}_{loja}", imp_dec, modo='simples')

                edited = st.data_editor(df, column_config=cc, column_order=col_order,
                                         use_container_width=True, hide_index=True,
                                         num_rows="fixed", height=EDITOR_HEIGHT, key=f"ed_{marketplace}_{lconf['nome']}_{loja}")
                bc1, bc2 = st.columns(2)
                with bc1:
                    if st.button(f"💾 Salvar — {loja}/{lconf['nome']}", key=f"sv_{marketplace}_{lconf['nome']}_{loja}"):
                        saves = [{'sku': r['sku'], 'preco_venda': r['preco_venda'],
                                  'comissao': r.get('com_pct'), 'frete': None, 'taxa': r.get('taxa_fixa')}
                                 for _, r in edited.iterrows() if r.get('preco_venda') and r['preco_venda'] > 0]
                        cnt = salvar_precos(engine, saves, marketplace, loja, lconf['nome'], usuario)
                        if cnt > 0: st.success(f"✅ {cnt} salvos!"); carregar_precos_salvos.clear()
                with bc2:
                    botao_download_xlsx(edited[col_order], f"dl_{marketplace}_{lconf['nome']}_{loja}",
                                       f"tabela_{marketplace}_{loja}_{lconf['nome']}.xlsx")

def render_tab_shein(engine, perfil, usuario):
    st.subheader("👗 Shein"); st.caption("Comissão 16% | Taxa editável R$5-15")
    render_tab_generica(engine, perfil, usuario, "Shein", [
        {"nome": "Normal", "comissao_default": 16.0, "taxa_default": 5.0, "label": "Normal (16%+R$5)", "default_on": True},
        {"nome": "FULL", "comissao_default": 16.0, "taxa_default": 6.0, "label": "FULL (16%+R$6)", "default_on": False}])

def render_tab_magalu(engine, perfil, usuario):
    st.subheader("🟦 Magalu"); st.caption("Comissão 14,8% | Taxa R$5 | Frete >R$79→manual")
    render_tab_generica(engine, perfil, usuario, "Magalu", [
        {"nome": "Loja", "comissao_default": 14.8, "taxa_default": 5.0, "label": "Expedição Própria (14,8%+R$5)", "default_on": True},
        {"nome": "Fulfillment", "comissao_default": 14.8, "taxa_default": 5.0, "label": "Fulfillment (14,8%+R$5)", "default_on": False}])


# ============================================================
# TAB B2B
# ============================================================

def render_tab_tiktok(engine, perfil, usuario):
    st.subheader("🎵 TikTok Shop"); st.caption("Comissão escalonada | < R$50: 16%+R$4 | ≥ R$50: 12%+R$6")
    render_tab_generica(engine, perfil, usuario, "TikTok", [
        {"nome": "lt50", "comissao_default": 16.0, "taxa_default": 4.0, "label": "< R$50 (16%+R$4)", "default_on": True},
        {"nome": "gte50", "comissao_default": 12.0, "taxa_default": 6.0, "label": "≥ R$50 (12%+R$6)", "default_on": True}])


def render_tab_b2b(engine, perfil, usuario):
    st.subheader("🏢 B2B — Venda Direta")
    st.caption("Desconto máx: >R$300→4% | R$301-1000→7% | >R$1000→10%")

    df_prod = carregar_produtos(engine)
    df_precos = carregar_precos_salvos(engine, "B2B")

    cenarios = [
        {"nome": "PIX sem NF", "markup": 30, "comissao": 2.0, "maquina": 0.0, "imposto": 0.0},
        {"nome": "PIX com NF", "markup": 48, "comissao": 2.0, "maquina": 0.0, "imposto": 2.0},
        {"nome": "Cartão 3x sem NF", "markup": 48, "comissao": 2.0, "maquina": 10.0, "imposto": 0.0},
        {"nome": "Cartão 3x com NF", "markup": 70, "comissao": 2.0, "maquina": 10.0, "imposto": 10.0}]

    cenario_tabs = st.tabs([c["nome"] for c in cenarios])
    for ci, cen in enumerate(cenarios):
        with cenario_tabs[ci]:
            simular = st.toggle("🔄 Simular outro preço", key=f"b2b_sim_{ci}")
            legenda_semaforo()
            termo = filtro_busca(f"busca_b2b_{ci}")

            rows = []
            for _, p in df_prod.iterrows():
                sku = p['sku']; custo = p.get('custo_sku', 0) or 0
                mc_min = normalizar_margem(p.get('margem_minima'))
                mc_des = normalizar_margem(p.get('margem_desejavel'))
                preco_base = round(custo + (custo * cen['markup'] / 100), 2)
                sv = df_precos[(df_precos['sku'] == sku) & (df_precos['logistica'] == cen['nome'])]
                preco_salvo = float(sv.iloc[0]['preco_venda']) if not sv.empty and pd.notna(sv.iloc[0]['preco_venda']) else None
                preco = preco_salvo if (simular and preco_salvo) else preco_base
                com_total = (cen['comissao'] + cen['maquina']) / 100
                imp_dec = cen['imposto'] / 100
                ma, mp = calcular_margem(preco, custo, com_total, 0, imp_dec)
                sinal = semaforo(mp, p.get('margem_minima'), p.get('margem_desejavel'))
                rows.append({'sinal': sinal, 'sku': sku, 'produto': p['nome'], 'categoria': p['categoria'],
                             'custo': custo, 'mc_esp': mc_des, 'mc_min': mc_min, 'preco_base': preco_base,
                             'preco_venda': preco if simular else preco_base,
                             'com_pct': cen['comissao'], 'maquina_pct': cen['maquina'],
                             'imp_pct': cen['imposto'], 'mg_pct': mp, 'mg_abs': ma})

            df = pd.DataFrame(rows)
            df = aplicar_filtro(df, termo)

            cc = {'sinal': st.column_config.TextColumn("🚦", disabled=True, width="tiny"),
                  'sku': st.column_config.TextColumn("SKU", disabled=True, width="small"),
                  'produto': st.column_config.TextColumn("Produto", disabled=True, width="medium"),
                  'categoria': st.column_config.TextColumn("Cat.", disabled=True, width="small"),
                  'preco_base': st.column_config.NumberColumn(f"Base(+{cen['markup']}%)", format="R$ %.2f", disabled=True, width="small"),
                  'preco_venda': st.column_config.NumberColumn("🟠 Preço" if simular else "Preço",
                      format="R$ %.2f", min_value=0, disabled=not simular, width="small"),
                  'com_pct': st.column_config.NumberColumn("Com.%", format="%.1f%%", width="tiny"),
                  'maquina_pct': st.column_config.NumberColumn("Máq.%", format="%.1f%%", width="tiny"),
                  'imp_pct': st.column_config.NumberColumn("Imp.%", format="%.1f%%", width="tiny"),
                  'mg_pct': st.column_config.NumberColumn("Margem%", format="%.1f%%", disabled=True, width="small"),
                  'mg_abs': st.column_config.NumberColumn("Margem R$", format="R$ %.2f", disabled=True, width="small")}
            col_order = ['sinal', 'sku', 'produto', 'categoria']
            if perfil in PERFIS_COM_CUSTO:
                cc['custo'] = st.column_config.NumberColumn("Custo", format="R$ %.2f", disabled=True, width="small")
                cc['mc_esp'] = st.column_config.NumberColumn("MC Esp%", format="%.0f%%", disabled=True, width="tiny")
                cc['mc_min'] = st.column_config.NumberColumn("MC Mín%", format="%.0f%%", disabled=True, width="tiny")
                col_order += ['custo', 'mc_esp', 'mc_min']
            col_order += ['preco_base', 'preco_venda', 'com_pct', 'maquina_pct', 'imp_pct', 'mg_pct']
            if perfil in PERFIS_COM_CUSTO: col_order.append('mg_abs')

            # Recalcular margens com edições pendentes
            df = recalcular_margens(df, f"ed_b2b_{ci}", imp_dec, modo='b2b')

            edited = st.data_editor(df, column_config=cc, column_order=col_order,
                                     use_container_width=True, hide_index=True,
                                     num_rows="fixed", height=EDITOR_HEIGHT, key=f"ed_b2b_{ci}")
            bc1, bc2 = st.columns(2)
            with bc1:
                if simular and st.button(f"💾 Salvar — {cen['nome']}", key=f"sv_b2b_{ci}"):
                    saves = [{'sku': r['sku'], 'preco_venda': r['preco_venda'], 'comissao': r.get('com_pct'),
                              'frete': None, 'taxa': None}
                             for _, r in edited.iterrows() if r.get('preco_venda') and r['preco_venda'] > 0]
                    cnt = salvar_precos(engine, saves, "B2B", "B2B", cen['nome'], usuario)
                    if cnt > 0: st.success(f"✅ {cnt} salvos!"); carregar_precos_salvos.clear()
            with bc2:
                botao_download_xlsx(edited[col_order], f"dl_b2b_{ci}", f"tabela_B2B_{cen['nome']}.xlsx")


# ============================================================
# PÁGINA PRINCIPAL
# ============================================================

def tabela_preco_page():
    st.title("📊 Tabela de Preço")
    st.caption("Grade de precificação estratégica — simule preços e veja margens por marketplace • v4.2")

    usuario_dict = st.session_state.get('usuario', {})
    if not usuario_dict or not usuario_dict.get('role'):
        st.error("Sessão não encontrada. Faça login novamente."); return

    usuario = usuario_dict.get('username', '')
    perfil = usuario_dict.get('role', '')
    engine = get_engine()

    tabs_disp = TABS_ORDER.copy()
    if perfil == "GESTOR":
        gl = carregar_lojas_gestor(engine, usuario)
        if gl.empty: st.warning("Sem lojas atribuídas."); return
        mkts = gl['marketplace'].str.upper().unique().tolist()
        tabs_disp = [t for t in TABS_ORDER
                     if t.upper() == "B2B" or any(t.upper() in m or m in t.upper() for m in mkts)]
    if not tabs_disp: st.warning("Nenhum marketplace disponível."); return

    tab_objs = st.tabs(tabs_disp)
    for i, tn in enumerate(tabs_disp):
        with tab_objs[i]:
            try:
                if tn == "Mercado Livre": render_tab_ml(engine, perfil, usuario)
                elif tn == "Shopee": render_tab_shopee(engine, perfil, usuario)
                elif tn == "Amazon": render_tab_amazon(engine, perfil, usuario)
                elif tn == "Shein": render_tab_shein(engine, perfil, usuario)
                elif tn == "Magalu": render_tab_magalu(engine, perfil, usuario)
                elif tn == "TikTok": render_tab_tiktok(engine, perfil, usuario)
                elif tn == "B2B": render_tab_b2b(engine, perfil, usuario)
            except Exception as e:
                st.error(f"Erro ao carregar {tn}: {str(e)}")
                st.exception(e)
