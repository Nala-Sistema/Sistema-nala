"""
PERFORMANCE - Sistema Nala
Versão: 1.7 (19/04/2026)

Módulo de acompanhamento de metas mensais por loja e por anúncio.

C60 (22/12/2026):
  - Meta herdada: mês sem meta usa a do último mês com meta (loja e anúncio)
    e a tela diz de qual mês veio; abrir a loja não copia mais metas no banco

VERSÃO 1.7 (19/04/2026):
  - FIX: Templates zerado/preenchido agora são iguais à tabela completa
  - Removido botão "Download Tabela" separado (template preenchido faz essa função)
  - Reestruturado fluxo: df_display montado antes da seção de download

VERSÃO 1.6 (16/04/2026):
  - Metas do mês anterior como default (loja + anúncios)
  - Preço médio unitário editável na tabela e template
  - Dois downloads (zerado + preenchido)

VERSÃO 1.5 (14/04/2026):
  - dias_vendas baseado na última venda lançada por loja
  - Caption por loja; help com todos os modelos
"""

import streamlit as st
import pandas as pd
import io
from datetime import date, timedelta
from database_utils import get_engine
from performance_utils import (
    MODELOS_PROJECAO, get_ano_mes, get_mes_anterior, get_dias_vendas,
    get_primeiro_ultimo_dia, calcular_projecao, calcular_performance,
    buscar_lojas_por_marketplace, buscar_meta_loja_vigente, salvar_meta_loja,
    buscar_metas_anuncio_vigentes, salvar_metas_anuncio_lote,
    buscar_resumo_geral, construir_tabela_performance,
    buscar_opcoes_tags, buscar_realizados_mes,
    buscar_ultimo_dia_vendas, materializar_metas_herdadas,
    rotulo_meta_herdada, rotulo_mes,
)

# ============================================================
# HELPERS DE FORMATAÇÃO
# ============================================================

def _fmt_brl(val):
    if val is None or val == 0:
        return "R$ 0"
    return f"R$ {val:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")

def _fmt_pct(val):
    if val is None:
        return "—"
    return f"{val:.1f}%"

def _cor_performance(val):
    if val is None:
        return "⚪"
    if val >= 100:
        return "🟢"
    if val >= 70:
        return "🟡"
    return "🔴"

def _bg_performance(val):
    if val is None:
        return ""
    if val >= 100:
        return "background-color: #D1FAE5"
    if val >= 70:
        return "background-color: #FEF3C7"
    return "background-color: #FEE2E2"

def _help_modelos():
    linhas = []
    for nome, info in MODELOS_PROJECAO.items():
        pesos = f"S1={info['sem1']:.0%} | S2={info['sem2']:.0%} | S3={info['sem3']:.0%} | S4={info['sem4']:.0%}"
        linhas.append(f"▸ {nome}: {info['desc']} ({pesos})")
    return "\n".join(linhas)

# ============================================================
# SELETOR DE MÊS
# ============================================================

def _seletor_mes():
    hoje = date.today()
    mes_atual = get_ano_mes(hoje)
    opcoes = []
    for i in range(-1, 4):
        m = get_mes_anterior(mes_atual, i) if i > 0 else mes_atual if i == 0 else get_ano_mes(
            date(hoje.year, hoje.month + 1, 1) if hoje.month < 12 else date(hoje.year + 1, 1, 1))
        opcoes.append(m)
    opcoes = sorted(set(opcoes), reverse=True)

    meses_nomes = {
        '01': 'Janeiro', '02': 'Fevereiro', '03': 'Março', '04': 'Abril',
        '05': 'Maio', '06': 'Junho', '07': 'Julho', '08': 'Agosto',
        '09': 'Setembro', '10': 'Outubro', '11': 'Novembro', '12': 'Dezembro'
    }

    def fmt_mes(am):
        nome = meses_nomes.get(am[5:7], am[5:7])
        return f"{nome} {am[:4]}"

    idx_default = opcoes.index(mes_atual) if mes_atual in opcoes else 0
    return st.selectbox("📅 Mês de referência:", opcoes,
                        index=idx_default, format_func=fmt_mes, key="perf_mes")


# ============================================================
# SEÇÃO: META DA LOJA (TOPO)
# ============================================================

def _render_meta_loja(engine, loja, marketplace, ano_mes):
    # C60: a meta que vale é a cadastrada no mês ou, sem ela, a do último mês
    # com meta. A herdada já conta em toda a tela; salvar só a fixa neste mês.
    meta_info = buscar_meta_loja_vigente(engine, loja, ano_mes)

    if meta_info is None:
        meta_atual = 0.0
        modelo_atual = 'Linear'
    else:
        meta_atual = float(meta_info['meta_receita'])
        modelo_atual = meta_info.get('modelo_projecao') or 'Linear'

    rotulo = rotulo_meta_herdada((meta_info or {}).get('mes_origem'), ano_mes)
    if rotulo:
        st.info(f"ℹ️ Este mês não tem meta cadastrada: vale a {rotulo}. "
                "Para mudar, edite e clique em Salvar Meta.")

    col1, col2, col3 = st.columns([2, 1, 1])
    with col1:
        nova_meta = st.number_input(
            f"Meta Receita — {loja}", value=meta_atual, step=1000.0,
            format="%.2f", key=f"meta_{loja}_{ano_mes}")
    with col2:
        modelos = list(MODELOS_PROJECAO.keys())
        idx_mod = modelos.index(modelo_atual) if modelo_atual in modelos else 0
        modelo_sel = st.selectbox(
            "Modelo Projeção", modelos, index=idx_mod,
            help=_help_modelos(),
            key=f"modelo_{loja}_{ano_mes}")
    with col3:
        st.markdown("<br>", unsafe_allow_html=True)
        if st.button("💾 Salvar Meta", key=f"btn_meta_{loja}_{ano_mes}"):
            result = salvar_meta_loja(engine, loja, marketplace, ano_mes, nova_meta, modelo_sel)
            if result >= 0:
                # Painel Início cacheia o panorama de metas por 3min (app.py) —
                # sem isso, a meta recém-salva só aparece lá depois do TTL expirar.
                import app
                app._buscar_metas_panorama_cached.clear()
                st.success("Meta salva!")
                st.rerun()
            else:
                st.error("Erro ao salvar meta.")

    return nova_meta, modelo_sel


def _render_resumo_loja(engine, loja, marketplace, ano_mes, meta_receita, modelo):
    ultima_data = buscar_ultimo_dia_vendas(engine, loja, ano_mes)
    dias_vendas, dias_mes = get_dias_vendas(ano_mes, data_ref=ultima_data)

    if ultima_data:
        dia_fmt = ultima_data.strftime('%d/%m/%Y')
        st.caption(f"📅 Vendas lançadas até {dia_fmt} — Dia {dias_vendas} de {dias_mes} — {dias_mes - dias_vendas} dias restantes")
    else:
        _, dias_mes_total = get_dias_vendas(ano_mes)
        st.caption(f"📅 Nenhuma venda lançada neste mês — {dias_mes_total} dias no mês")

    df_real = buscar_realizados_mes(engine, loja, ano_mes, marketplace)

    fat_realizado = float(df_real['fat_realizado'].sum()) if not df_real.empty else 0
    qtd_realizado = int(df_real['qtd_realizado'].sum()) if not df_real.empty else 0

    if dias_vendas > 0 and fat_realizado > 0:
        proj_fat = calcular_projecao(fat_realizado, dias_vendas, dias_mes, modelo)
    else:
        proj_fat = 0

    perf = calcular_performance(proj_fat, meta_receita)

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Meta", _fmt_brl(meta_receita))
    c2.metric("Realizado", _fmt_brl(fat_realizado))
    c3.metric("Projeção", _fmt_brl(proj_fat))
    c4.metric("Unidades", f"{qtd_realizado:,}".replace(",", "."))
    cor = _cor_performance(perf)
    c5.metric("Performance", f"{cor} {_fmt_pct(perf)}")

    if meta_receita > 0:
        progresso = min(fat_realizado / meta_receita, 1.0)
        st.progress(progresso, text=f"Realizado: {progresso*100:.1f}% da meta")

    df_metas, mes_meta_anuncio = buscar_metas_anuncio_vigentes(engine, loja, ano_mes)
    if mes_meta_anuncio and mes_meta_anuncio != ano_mes:
        st.caption(f"📋 Metas por anúncio: este mês não tem metas cadastradas; valem as "
                   f"de {rotulo_mes(mes_meta_anuncio)}, herdadas. Salvar a tabela ou "
                   f"subir a planilha grava neste mês.")
    if not df_metas.empty and meta_receita > 0:
        from performance_utils import buscar_preco_medio_mes_anterior
        precos = buscar_preco_medio_mes_anterior(engine, loja, ano_mes, marketplace)
        is_amazon = 'AMAZON' in marketplace.upper()
        soma_meta_fat = 0
        for _, m in df_metas.iterrows():
            key = (m['codigo_anuncio'], m.get('logistica') if is_amazon else None)
            preco_manual = None
            if 'preco_medio_manual' in m.index:
                pm_val = m.get('preco_medio_manual')
                if pm_val is not None and not pd.isna(pm_val) and float(pm_val) > 0:
                    preco_manual = float(pm_val)
            pm = preco_manual if preco_manual is not None else precos.get(key, 0)
            soma_meta_fat += int(m['meta_quantidade']) * pm
        diff = meta_receita - soma_meta_fat
        if abs(diff) > 1:
            if diff > 0:
                st.warning(f"⚠️ Distribuição falta **{_fmt_brl(diff)}** para atingir a meta da loja.")
            else:
                st.info(f"ℹ️ Distribuição excede a meta da loja em **{_fmt_brl(abs(diff))}**.")

    return modelo, dias_vendas, dias_mes


# ============================================================
# DOWNLOAD / UPLOAD DE METAS POR ANÚNCIO
# ============================================================

def _gerar_xlsx_tabela(df_display, zerado=False):
    """
    Gera XLSX da tabela completa (mesmas colunas do df_display).
    Se zerado=True, zera Meta Qtd e Observação (template para preenchimento).
    """
    df_out = df_display.copy()
    if zerado:
        if 'Meta Qtd' in df_out.columns:
            df_out['Meta Qtd'] = 0
        if 'Observação' in df_out.columns:
            df_out['Observação'] = ''

    buffer = io.BytesIO()
    with pd.ExcelWriter(buffer, engine='openpyxl') as writer:
        df_out.to_excel(writer, index=False, sheet_name='Performance')
        ws = writer.sheets['Performance']
        # Ajustar largura das colunas automaticamente
        for col_idx, col_name in enumerate(df_out.columns, 1):
            max_len = max(len(str(col_name)), 10)
            # Checar primeiras linhas para estimar largura
            for row_idx in range(min(5, len(df_out))):
                cell_val = str(df_out.iloc[row_idx, col_idx - 1])
                max_len = max(max_len, len(cell_val))
            ws.column_dimensions[chr(64 + col_idx) if col_idx <= 26 else 'A'].width = min(max_len + 2, 40)
    buffer.seek(0)
    return buffer


def _processar_upload_metas(arquivo, loja, marketplace, ano_mes, is_amazon, engine):
    """
    Processa upload de planilha XLSX com metas por anúncio.
    Aceita tanto formato template (colunas renomeadas) quanto formato original.
    """
    try:
        df_upload = pd.read_excel(arquivo)
    except Exception as e:
        return -1, f"Erro ao ler arquivo: {e}"

    rename_back = {
        'Código Anúncio': 'codigo_anuncio', 'Codigo Anuncio': 'codigo_anuncio',
        'codigo_anuncio': 'codigo_anuncio', 'Anúncio': 'codigo_anuncio',
        'SKU': 'sku', 'Produto': 'produto',
        'Logística': 'logistica', 'Logistica': 'logistica',
        'Preço Médio': 'preco_medio', 'Preco Medio': 'preco_medio',
        'preco_medio': 'preco_medio',
        'Meta Qtd': 'meta_qtd', 'meta_qtd': 'meta_qtd',
        'Tag': 'tag', 'tag': 'tag',
        'Observação': 'observacao', 'Observacao': 'observacao', 'observacao': 'observacao',
    }
    df_upload = df_upload.rename(columns={
        c: rename_back[c] for c in df_upload.columns if c in rename_back
    })

    if 'codigo_anuncio' not in df_upload.columns:
        return -1, "Coluna 'Código Anúncio' ou 'Anúncio' não encontrada no arquivo."

    metas = []
    for _, row in df_upload.iterrows():
        cod = str(row.get('codigo_anuncio', '')).strip()
        if not cod or cod.lower() in ('nan', 'none', ''):
            continue

        meta_val = row.get('meta_qtd', 0)
        if pd.isna(meta_val):
            meta_val = 0
        try:
            meta_qtd = int(float(meta_val))
        except (ValueError, TypeError):
            meta_qtd = 0

        preco_val = row.get('preco_medio')
        preco_manual = None
        if preco_val is not None and not pd.isna(preco_val):
            try:
                preco_manual = float(preco_val)
                if preco_manual <= 0:
                    preco_manual = None
            except (ValueError, TypeError):
                preco_manual = None

        obs = str(row.get('observacao', '') or '').strip()
        if obs.lower() in ('nan', 'none'):
            obs = ''

        log = None
        if is_amazon:
            log_val = str(row.get('logistica', '') or '').strip()
            if log_val.lower() in ('nan', 'none', ''):
                log = None
            else:
                log = log_val

        metas.append({
            'loja_origem': loja,
            'marketplace': marketplace,
            'codigo_anuncio': cod,
            'logistica': log,
            'ano_mes': ano_mes,
            'meta_quantidade': meta_qtd,
            'observacao': obs,
            'preco_medio_manual': preco_manual,
            'sku': str(row.get('sku', '') or '').strip(),
            'tag': str(row.get('tag', '') or '').strip() if 'tag' in df_upload.columns else None,
        })

    if not metas:
        return 0, "Nenhuma meta válida encontrada no arquivo."

    # C60: mês herdando metas — grava antes a herança, para a planilha com só
    # parte dos anúncios não apagar a meta herdada dos outros.
    materializar_metas_herdadas(engine, loja, marketplace, ano_mes)
    result = salvar_metas_anuncio_lote(engine, metas)

    # Salvar tags (se coluna Tag estava no upload)
    tags_para_salvar = []
    for m in metas:
        tag_val = m.get('tag')
        if tag_val is not None and tag_val.lower() not in ('nan', 'none', ''):
            tags_para_salvar.append({
                'marketplace': marketplace,
                'codigo_anuncio': m['codigo_anuncio'],
                'sku': m.get('sku', ''),
                'tag_status': tag_val if tag_val else None,
            })
    if tags_para_salvar:
        _salvar_tags_editadas(engine, tags_para_salvar)

    if result > 0:
        return result, f"{result} metas gravadas com sucesso."
    else:
        return result, "Erro ao gravar metas no banco."


def _render_download_upload_metas(engine, df_display, loja, marketplace, ano_mes, is_amazon):
    """
    Renderiza seção de Download e Upload de metas.
    df_display = tabela completa com colunas renomeadas (mesma exibida na tela).
    Template Zerado = tabela completa com Meta Qtd=0.
    Template Preenchido = tabela completa como está.
    """
    st.markdown("##### 📋 Metas por Anúncio — Planilha")

    col_dl_z, col_dl_p, col_ul = st.columns(3)

    nome_safe = loja.replace(' ', '_').replace('/', '-')

    with col_dl_z:
        if not df_display.empty:
            buffer_z = _gerar_xlsx_tabela(df_display, zerado=True)
            st.download_button(
                label="⬇️ Template Zerado",
                data=buffer_z,
                file_name=f"metas_zerado_{nome_safe}_{ano_mes}.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                key=f"dl_metas_z_{loja}_{ano_mes}",
                use_container_width=True,
            )
        else:
            st.info("Sem anúncios.")

    with col_dl_p:
        if not df_display.empty:
            buffer_p = _gerar_xlsx_tabela(df_display, zerado=False)
            st.download_button(
                label="⬇️ Tabela Completa",
                data=buffer_p,
                file_name=f"performance_{nome_safe}_{ano_mes}.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                key=f"dl_metas_p_{loja}_{ano_mes}",
                use_container_width=True,
            )
        else:
            st.info("Sem anúncios.")

    with col_ul:
        arquivo_up = st.file_uploader(
            "⬆️ Upload Metas (XLSX)",
            type=['xlsx'],
            key=f"ul_metas_{loja}_{ano_mes}",
            label_visibility="collapsed",
        )

    if arquivo_up is not None:
        if st.button("📤 Processar Upload de Metas", key=f"btn_ul_{loja}_{ano_mes}",
                      use_container_width=True):
            with st.spinner("Processando metas..."):
                result, msg = _processar_upload_metas(
                    arquivo_up, loja, marketplace, ano_mes, is_amazon, engine
                )
            if result > 0:
                st.success(f"✅ {msg}")
                st.rerun()
            elif result == 0:
                st.warning(f"⚠️ {msg}")
            else:
                st.error(f"❌ {msg}")

    st.divider()


# ============================================================
# TABELA DE ANÚNCIOS (EDITÁVEL)
# ============================================================

def _render_tabela_anuncios(engine, loja, marketplace, ano_mes, modelo, dias_vendas, dias_mes):
    df = construir_tabela_performance(engine, loja, marketplace, ano_mes, modelo,
                                      dias_vendas_override=dias_vendas,
                                      dias_mes_override=dias_mes)

    is_amazon = 'AMAZON' in marketplace.upper()

    if df.empty:
        # Renderiza download/upload com df vazio para manter o upload disponível
        _render_download_upload_metas(engine, pd.DataFrame(), loja, marketplace, ano_mes, is_amazon)
        st.info("Nenhum anúncio com vendas nos últimos 3 meses para esta loja.")
        return

    # Toggle histórico (M-2 e M-3)
    mostrar_hist = st.toggle("📊 Mostrar colunas de histórico (M-2 e M-3)", value=False,
                             key=f"hist_{loja}_{ano_mes}")

    # Buscar opções de tags
    opcoes_tags = buscar_opcoes_tags(engine, 'anuncio')
    opcoes_tags_display = [''] + opcoes_tags

    # ── MONTAR df_display (ANTES do download) ──
    cols_principais = ['codigo_anuncio', 'sku', 'produto']
    if is_amazon:
        cols_principais.append('logistica')
    cols_principais += ['curva', 'tag', 'margem_ant', 'margem_atual']

    cols_mes_ant = []
    if 'hist_1_qtd' in df.columns:
        cols_mes_ant = ['hist_1_qtd', 'hist_1_fat']

    cols_principais += cols_mes_ant
    cols_principais += ['preco_medio', 'meta_qtd', 'meta_fat', 'qtd_realizado', 'fat_realizado',
                        'performance', 'proj_qtd', 'proj_fat', 'observacao']

    cols_hist = []
    if mostrar_hist:
        for i in range(2, 4):
            if f'hist_{i}_qtd' in df.columns:
                cols_hist += [f'hist_{i}_qtd', f'hist_{i}_fat']

    df_display = df[cols_principais + cols_hist].copy()

    # Renomear colunas
    rename_map = {
        'codigo_anuncio': 'Anúncio', 'sku': 'SKU', 'produto': 'Produto',
        'logistica': 'Logística', 'curva': 'Curva', 'tag': 'Tag',
        'margem_ant': 'Margem Ant.%', 'margem_atual': 'Margem Atual%',
        'preco_medio': 'Preço Médio',
        'meta_qtd': 'Meta Qtd', 'meta_fat': 'Meta Fat.',
        'qtd_realizado': 'Real. Qtd', 'fat_realizado': 'Real. Fat.',
        'performance': '⭐ Perf.%', 'proj_qtd': 'Proj. Qtd', 'proj_fat': 'Proj. Fat.',
        'observacao': 'Observação',
    }
    for i in range(1, 4):
        if f'hist_{i}_mes' in df.columns and len(df) > 0:
            mes_val = df[f'hist_{i}_mes'].iloc[0] if not df.empty else f'M-{i}'
            rename_map[f'hist_{i}_qtd'] = f'{mes_val} Qtd'
            rename_map[f'hist_{i}_fat'] = f'{mes_val} Fat.'

    df_display = df_display.rename(columns=rename_map)

    # ── DOWNLOAD / UPLOAD (usando df_display completo) ──
    _render_download_upload_metas(engine, df_display, loja, marketplace, ano_mes, is_amazon)

    # ── CONFIGURAR COLUNAS ──
    col_config = {
        'Anúncio': st.column_config.TextColumn(width="medium", disabled=True),
        'SKU': st.column_config.TextColumn(width="small", disabled=True),
        'Produto': st.column_config.TextColumn(width="medium", disabled=True),
        'Curva': st.column_config.TextColumn(width="small", disabled=True),
        'Tag': st.column_config.SelectboxColumn(options=opcoes_tags_display, width="small"),
        'Margem Ant.%': st.column_config.NumberColumn(format="%.1f%%", disabled=True),
        'Margem Atual%': st.column_config.NumberColumn(format="%.1f%%", disabled=True),
        'Preço Médio': st.column_config.NumberColumn(format="R$ %.2f", min_value=0, step=0.01),
        'Meta Qtd': st.column_config.NumberColumn(min_value=0, step=1, format="%d"),
        'Meta Fat.': st.column_config.NumberColumn(format="R$ %.2f", disabled=True),
        'Real. Qtd': st.column_config.NumberColumn(format="%d", disabled=True),
        'Real. Fat.': st.column_config.NumberColumn(format="R$ %.2f", disabled=True),
        '⭐ Perf.%': st.column_config.NumberColumn(format="%.1f%%", disabled=True),
        'Proj. Qtd': st.column_config.NumberColumn(format="%d", disabled=True),
        'Proj. Fat.': st.column_config.NumberColumn(format="R$ %.2f", disabled=True),
        'Observação': st.column_config.TextColumn(width="medium"),
    }
    if is_amazon:
        col_config['Logística'] = st.column_config.TextColumn(width="small", disabled=True)

    for i in range(1, 4):
        qtd_col = rename_map.get(f'hist_{i}_qtd', f'M-{i} Qtd')
        fat_col = rename_map.get(f'hist_{i}_fat', f'M-{i} Fat.')
        if qtd_col in df_display.columns:
            col_config[qtd_col] = st.column_config.NumberColumn(format="%d", disabled=True)
        if fat_col in df_display.columns:
            col_config[fat_col] = st.column_config.NumberColumn(format="R$ %.2f", disabled=True)

    # ── DATA EDITOR ──
    df_editado = st.data_editor(
        df_display,
        column_config=col_config,
        hide_index=True,
        use_container_width=True,
        height=600,
        key=f"editor_{loja}_{ano_mes}",
        num_rows="fixed",
    )

    # ── BOTÃO SALVAR ──
    if st.button("💾 Salvar Metas e Observações", key=f"btn_salvar_{loja}_{ano_mes}",
                 type="primary", use_container_width=True):
        _salvar_edicoes(engine, df, df_editado, loja, marketplace, ano_mes, is_amazon, rename_map)


def _salvar_edicoes(engine, df_original, df_editado, loja, marketplace, ano_mes, is_amazon, rename_map):
    metas_para_salvar = []
    tags_para_salvar = []

    for idx in range(len(df_editado)):
        cod = df_original.iloc[idx]['codigo_anuncio']
        logistica = df_original.iloc[idx].get('logistica') if is_amazon else None

        meta_qtd = int(df_editado.iloc[idx].get('Meta Qtd', 0) or 0)

        preco_editado = df_editado.iloc[idx].get('Preço Médio')
        preco_manual = None
        if preco_editado is not None and not pd.isna(preco_editado):
            try:
                preco_manual = float(preco_editado)
                if preco_manual <= 0:
                    preco_manual = None
            except (ValueError, TypeError):
                preco_manual = None

        obs = str(df_editado.iloc[idx].get('Observação', '') or '')

        metas_para_salvar.append({
            'loja_origem': loja,
            'marketplace': marketplace,
            'codigo_anuncio': cod,
            'logistica': logistica,
            'ano_mes': ano_mes,
            'meta_quantidade': meta_qtd,
            'observacao': obs,
            'preco_medio_manual': preco_manual,
        })

        tag_nova = str(df_editado.iloc[idx].get('Tag', '') or '')
        tag_original = str(df_original.iloc[idx].get('tag', '') or '')
        if tag_nova != tag_original:
            tags_para_salvar.append({
                'marketplace': marketplace,
                'codigo_anuncio': cod,
                'sku': df_original.iloc[idx].get('sku', ''),
                'tag_status': tag_nova if tag_nova else None,
            })

    result = salvar_metas_anuncio_lote(engine, metas_para_salvar)
    if result < 0:
        st.error("Erro ao salvar metas.")
        return

    if tags_para_salvar:
        _salvar_tags_editadas(engine, tags_para_salvar)

    st.success(f"✅ {len(metas_para_salvar)} metas salvas com sucesso!")
    st.rerun()


def _salvar_tags_editadas(engine, tags_list):
    try:
        conn = engine.raw_connection()
        cursor = conn.cursor()
        for t in tags_list:
            cursor.execute("""
                INSERT INTO dim_tags_anuncio (marketplace, codigo_anuncio, sku, tag_status, data_atualizacao)
                VALUES (%s, %s, %s, %s, NOW())
                ON CONFLICT (marketplace, codigo_anuncio)
                DO UPDATE SET tag_status = EXCLUDED.tag_status, data_atualizacao = NOW()
            """, (t['marketplace'], t['codigo_anuncio'], t['sku'], t['tag_status']))
        conn.commit()
        cursor.close()
        conn.close()
    except Exception as e:
        st.error(f"Erro ao salvar tags: {e}")


# ============================================================
# TAB MARKETPLACE
# ============================================================

def _render_tab_marketplace(engine, marketplace, ano_mes):
    lojas = buscar_lojas_por_marketplace(engine, marketplace)
    if not lojas:
        st.warning(f"Nenhuma loja cadastrada para {marketplace}.")
        return

    loja = st.selectbox("🏪 Selecione a loja:", lojas, key=f"sel_loja_{marketplace}")

    st.markdown(f"### 🏪 {loja}")

    # C60: abrir a tela não copia mais metas no banco; o mês sem meta herda na
    # leitura (performance_utils.buscar_metas_anuncio_vigentes).
    meta_receita, modelo = _render_meta_loja(engine, loja, marketplace, ano_mes)

    modelo, dias_vendas, dias_mes = _render_resumo_loja(engine, loja, marketplace, ano_mes, meta_receita, modelo)

    st.divider()

    _render_tabela_anuncios(engine, loja, marketplace, ano_mes, modelo, dias_vendas, dias_mes)


# ============================================================
# TAB GERAL
# ============================================================

def _render_tab_geral(engine, ano_mes):
    st.subheader("📊 Visão Geral — Todas as Lojas")

    df_vendas, df_metas, df_dev = buscar_resumo_geral(engine, ano_mes)

    from performance_utils import buscar_todas_lojas
    df_lojas = buscar_todas_lojas(engine)
    if df_lojas.empty:
        st.info("Nenhuma loja cadastrada.")
        return

    rows = []
    for _, loja_row in df_lojas.iterrows():
        loja = loja_row['loja']
        mktp = loja_row['marketplace']

        ultima_data = buscar_ultimo_dia_vendas(engine, loja, ano_mes)
        dias_vendas, dias_mes = get_dias_vendas(ano_mes, data_ref=ultima_data)

        meta_receita = 0
        modelo = 'Linear'
        origem_meta = ''
        if not df_metas.empty:
            m = df_metas[df_metas['loja_origem'] == loja]
            if not m.empty:
                meta_receita = float(m.iloc[0]['meta_receita'])
                modelo = m.iloc[0].get('modelo_projecao') or 'Linear'
                origem_meta = rotulo_meta_herdada(m.iloc[0].get('mes_origem'), ano_mes)

        fat_real = 0
        if not df_vendas.empty:
            v = df_vendas[df_vendas['loja_origem'] == loja]
            if not v.empty:
                fat_real = float(v['fat_realizado'].sum())

        fat_dev = 0
        if not df_dev.empty:
            d = df_dev[df_dev['loja_origem'] == loja]
            if not d.empty:
                fat_dev = float(d['fat_dev'].sum())

        fat_liquido = fat_real - fat_dev

        if dias_vendas > 0 and fat_liquido > 0:
            proj = calcular_projecao(fat_liquido, dias_vendas, dias_mes, modelo)
        else:
            proj = 0

        perf = calcular_performance(proj, meta_receita)

        ult_venda_fmt = ultima_data.strftime('%d/%m') if ultima_data else '—'

        rows.append({
            'Loja': loja,
            'Marketplace': mktp,
            'Últ. Venda': ult_venda_fmt,
            'Dia': dias_vendas,
            'Meta': meta_receita,
            'Origem da meta': origem_meta or ('cadastrada' if meta_receita > 0 else '—'),
            'Realizado': round(fat_liquido, 2),
            'Projeção': round(proj, 2),
            'Modelo': modelo,
            '⭐ Performance': round(perf, 1) if perf else None,
        })

    df_geral = pd.DataFrame(rows)

    if not df_geral.empty:
        col_config = {
            'Meta': st.column_config.NumberColumn(format="R$ %.2f"),
            'Realizado': st.column_config.NumberColumn(format="R$ %.2f"),
            'Projeção': st.column_config.NumberColumn(format="R$ %.2f"),
            '⭐ Performance': st.column_config.NumberColumn(format="%.1f%%"),
            'Dia': st.column_config.NumberColumn(format="%d"),
        }
        st.dataframe(df_geral, column_config=col_config,
                      hide_index=True, use_container_width=True)

        total_meta = df_geral['Meta'].sum()
        total_real = df_geral['Realizado'].sum()
        total_proj = df_geral['Projeção'].sum()
        total_perf = calcular_performance(total_proj, total_meta)

        st.divider()
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Total Meta", _fmt_brl(total_meta))
        c2.metric("Total Realizado", _fmt_brl(total_real))
        c3.metric("Total Projeção", _fmt_brl(total_proj))
        cor = _cor_performance(total_perf)
        c4.metric("Performance Geral", f"{cor} {_fmt_pct(total_perf)}")


# ============================================================
# MAIN
# ============================================================

# ============================================================
# TAB — MARGEM REAL (fechamento mensal)
# ============================================================

# Ads por loja na Margem Real (07/10/2026). O gasto vem SO das tabelas da API
# (fonte unica): nunca de fact_custos_extras nem do upload antigo da Shopee
# (fact_ads_shopee).
#   - ML: soma por anuncio de fact_ads_performance (o ML cobra ads so por
#     anuncio; nao ha total por loja-dia).
#   - Shopee: fact_ads_diario_loja, o TOTAL DA LOJA no dia (inclui campanha de
#     loja e grupo sem anuncio, que a soma por anuncio perde).
# Loja entra pela API se dim_fonte_dados (assunto 'ads') diz 'api'.
ADS_TABELA_API = {
    'MERCADO LIVRE': 'fact_ads_performance',
    'SHOPEE': 'fact_ads_diario_loja',
}

# Full por marketplace (Thiago, 07/10/2026). usa_full False = a loja nao usa
# Full e NAO bloqueia o fechamento por falta de armazenagem/coleta.
# Marketplace fora daqui usa Full.
REGRAS_MARKETPLACE = {
    'MERCADO LIVRE': {'usa_full': True},
    'SHOPEE':        {'usa_full': True},
    'AMAZON':        {'usa_full': True},
    'MAGALU':        {'usa_full': True},
    'TIKTOK':        {'usa_full': False},
    'SHEIN':         {'usa_full': False},
}

# Lojas SEM ads por decisao do Thiago (07/10/2026), pelo NOME EXATO: R$ 0 com
# esta nota, sem bloquear. Loja que nao esta aqui nem na API = "falta Ads".
# Se uma delas voltar a anunciar, TIRE a linha: ela volta a "falta Ads".
ADS_SEM_GASTO_LOJA = {
    'AMZ-LPT': 'ads pausado',
    'AMZ-Nala': 'ads pausado',
    'AMZ-Yanni': 'ads pausado',
    'Magalu-Nala': 'ads pausado',
    'TikTok-Nala': 'sem ads no mês',
    'Shein LPT': 'não faz ads',
    'Shein Yanni': 'não faz ads',
}


def usa_full(marketplace):
    return REGRAS_MARKETPLACE.get(marketplace, {}).get('usa_full', True)


def situacao_ads(loja, na_api, cobertura_ini, gasto, ads_ate, ini, ultimo_dia,
                 buraco=None, sem_linha_coberta=False):
    """
    Decide o ads de uma loja no mes. Devolve (valor, ate, falta, nota):
      falta: texto do que falta (None = nao bloqueia); nota: observacao.
    - Loja na API: so conta se a API cobre a LOJA desde o dia 1 do mes (mes
      antes da API = "falta", nunca soma com upload); dia faltando no meio =
      "buraco"; mes corrente ou coleta atrasada = "Ads depois de dd/mm".
      sem_linha_coberta: loja do ML sem nenhuma linha no mes, com o coletor
      do ML rodando o mes todo = "sem ads no mes" (R$ 0, nao bloqueia).
    - Loja em ADS_SEM_GASTO_LOJA: R$ 0 com nota, sem bloquear.
    - Resto (ex.: Shopee Litstore, que faz ads sem fonte): "falta Ads".
    """
    if na_api:
        if cobertura_ini is None or cobertura_ini > ini:
            desde = f" (API só desde {cobertura_ini:%d/%m/%Y})" if cobertura_ini else ""
            # Mostra o que a API tem (parcial), mas nao fecha o mes.
            return float(gasto or 0), None, f"Ads{desde}", None
        valor = float(gasto or 0)
        if buraco is not None:
            return valor, ads_ate, f"Ads (buraco em {buraco:%d/%m})", None
        if ads_ate is None:
            return valor, None, "Ads do mês", None
        if ads_ate < ultimo_dia:
            return valor, ads_ate, f"Ads depois de {ads_ate:%d/%m}", None
        return valor, ads_ate, None, ('sem ads no mês' if sem_linha_coberta else None)
    nota = ADS_SEM_GASTO_LOJA.get(loja)
    if nota:
        return 0.0, None, None, nota
    return 0.0, None, "Ads", None


def primeiro_buraco(dias, de, ate):
    """Primeiro dia de [de, ate] sem linha em `dias` (None = sem buraco)."""
    d = de
    while d <= ate:
        if d not in dias:
            return d
        d += timedelta(days=1)
    return None


def _ads_do_mes(engine, lojas_mkt, ini, fim):
    """
    {loja: (valor, ate, falta, nota)} para as lojas de `lojas_mkt`
    ({loja: marketplace}). Le dim_fonte_dados e as tabelas da API.
    """
    ultimo_dia = fim - timedelta(days=1)
    fontes = pd.read_sql(
        "SELECT loja, api_desde FROM dim_fonte_dados WHERE assunto = 'ads' AND fonte = 'api'",
        engine)
    api_desde = {r['loja']: (pd.to_datetime(r['api_desde']).date()
                             if pd.notna(r['api_desde']) else None)
                 for _, r in fontes.iterrows()}

    gasto, cobertura, dias, ate_mkt = {}, {}, {}, {}
    for mkt, tabela in ADS_TABELA_API.items():
        g = pd.read_sql(f"""
            SELECT loja, data, SUM(gasto_ads) AS gasto
            FROM {tabela}
            WHERE marketplace = %(m)s AND data >= %(ini)s AND data < %(fim)s
            GROUP BY loja, data
        """, engine, params={'m': mkt, 'ini': ini, 'fim': fim})
        for _, r in g.iterrows():
            gasto[r['loja']] = gasto.get(r['loja'], 0.0) + float(r['gasto'] or 0)
            dias.setdefault(r['loja'], set()).add(pd.to_datetime(r['data']).date())
        # Inicio da API POR LOJA (a 1a linha da propria loja).
        c = pd.read_sql(f"""
            SELECT loja, MIN(data) AS ini FROM {tabela}
            WHERE marketplace = %(m)s GROUP BY loja
        """, engine, params={'m': mkt})
        for _, r in c.iterrows():
            cobertura[r['loja']] = pd.to_datetime(r['ini']).date()
        u = pd.read_sql(f"""
            SELECT MAX(data) AS ate FROM {tabela}
            WHERE marketplace = %(m)s AND data < %(fim)s
        """, engine, params={'m': mkt, 'fim': fim})
        ate = u['ate'].iloc[0]
        ate_mkt[mkt] = min(pd.to_datetime(ate).date(), ultimo_dia) if pd.notna(ate) else None

    saida = {}
    for loja, mkt in lojas_mkt.items():
        na_api = loja in api_desde and mkt in ADS_TABELA_API
        d = dias.get(loja, set())
        buraco, sem_linha_coberta = None, False
        if mkt == 'MERCADO LIVRE':
            # O ML so grava anuncio com movimento: o "ate" da loja e o da
            # coleta do marketplace, e dia sem linha nao e buraco.
            ate = ate_mkt.get(mkt)
            cob = cobertura.get(loja)
            if not d:
                # Sem nenhuma linha no mes (ex.: ML-YanniSP): so "sem ads no
                # mes" se a loja esta na API desde antes do mes e o coletor do
                # ML gravou ate o fim do periodo; senao, falta.
                cob = api_desde.get(loja)
                sem_linha_coberta = True
        else:
            # Shopee: total da loja-dia, uma linha por dia coletado. Sem linha
            # no mes = "falta Ads do mes"; dia faltando no meio = buraco.
            ate = max(d) if d else None
            cob = cobertura.get(loja)
            if d and cob:
                buraco = primeiro_buraco(d, max(ini, cob), ate)
        saida[loja] = situacao_ads(loja, na_api, cob, gasto.get(loja), ate, ini,
                                   ultimo_dia, buraco, sem_linha_coberta)
    return saida


def _render_tab_margem_real(engine, ano_mes):
    """
    Fechamento mensal: margem contabil menos os custos que nao estao na venda.

    REGRA CENTRAL: so chamar de "margem real" quando TODOS os custos do mes
    estiverem carregados. Faltando qualquer fonte, o numero e PARCIAL e a
    falta de dado e a informacao principal da tela — nao um rodape.

    O motivo e concreto: uma margem parcial parece final e e sempre otimista,
    porque todo custo que falta so faz o numero cair. Apresentar 9,4% como
    "real" quando o Ads ainda nao entrou leva a decisao de preco errada com
    aparencia de precisao — que e exatamente o problema que este trabalho
    existe para corrigir.

    Separada das telas de Inicio e Vendas por decisao do Thiago: vendas
    entram diariamente, custos fecham por quinzena com atraso, e misturar as
    duas cadencias faria a margem despencar no dia do lancamento como se
    fosse queda de performance.
    """
    from permissoes import ve_todas_lojas, get_lojas_usuario

    ano, mes = int(ano_mes[:4]), int(ano_mes[5:7])
    ini = date(ano, mes, 1)
    fim = date(ano + (mes == 12), (mes % 12) + 1, 1)

    lojas_rbac = None if ve_todas_lojas() else get_lojas_usuario(engine)
    if lojas_rbac is not None and not lojas_rbac:
        st.info("Nenhuma loja atribuída ao seu perfil.")
        return

    filtro = ""
    params = {'ini': ini, 'fim': fim}
    if lojas_rbac:
        filtro = " AND loja_origem = ANY(%(lojas)s)"
        params['lojas'] = list(lojas_rbac)

    try:
        vendas = pd.read_sql(f"""
            SELECT loja_origem AS loja,
                   MAX(marketplace_origem)  AS marketplace,
                   SUM(valor_venda_efetivo) AS receita,
                   SUM(margem_total)        AS margem_contabil
            FROM fact_vendas_snapshot
            WHERE data_venda >= %(ini)s AND data_venda < %(fim)s {filtro}
            GROUP BY loja_origem
        """, engine, params=params)

        filtro_c = filtro.replace('loja_origem', 'loja')
        custos = pd.read_sql(f"""
            SELECT loja,
                   COALESCE(SUM(valor) FILTER (WHERE tipo = 'FULL_ARMAZENAGEM'), 0) AS armazenagem,
                   COALESCE(SUM(valor) FILTER (WHERE tipo = 'FULL_COLETA'), 0)      AS coleta,
                   COALESCE(SUM(valor) FILTER (WHERE tipo = 'FULL_ARMAZENAGEM_PROLONGADA'), 0) AS antigo,
                   -- Ate que dia o Full do mes esta cobrado (o coletor semanal
                   -- grava o mes corrente parcial) e quanto da armazenagem a API
                   -- cobrou sem produto identificado.
                   MAX(periodo_fim) FILTER (WHERE tipo = 'FULL_ARMAZENAGEM') AS full_ate,
                   COALESCE(SUM(valor) FILTER (WHERE tipo = 'FULL_ARMAZENAGEM'
                                               AND forma_rateio = 'nao_atribuido'), 0) AS full_nao_atribuido,
                   -- 'ADS' fica FORA de proposito: ads vem so das tabelas da API
                   -- (_ads_do_mes); uma linha ADS aqui somaria em dobro.
                   -- Tudo que nao e um dos tipos nomeados acima. Definido
                   -- por exclusao de propósito: o ML cria tipos de custo novos
                   -- (excesso de espaco, retirada de estoque), e um filtro por
                   -- prefixo deixaria esses valores fora da conta sem avisar.
                   COALESCE(SUM(valor) FILTER (
                       WHERE tipo NOT IN ('FULL_ARMAZENAGEM','FULL_COLETA',
                                          'FULL_ARMAZENAGEM_PROLONGADA','ADS')), 0) AS outros
            FROM fact_custos_extras
            WHERE periodo_inicio >= %(ini)s AND periodo_inicio < %(fim)s {filtro_c}
            GROUP BY loja
        """, engine, params=params)
    except Exception as e:
        st.error(f"Não foi possível carregar o fechamento: {e}")
        return

    if vendas.empty:
        st.info("Sem vendas no mês selecionado.")
        return

    df = vendas.merge(custos, on='loja', how='left')
    df['full_ate'] = pd.to_datetime(df.get('full_ate'), errors='coerce').dt.date
    df['full_nao_atribuido'] = pd.to_numeric(df.get('full_nao_atribuido'), errors='coerce').fillna(0.0)
    try:
        ads = _ads_do_mes(engine, dict(zip(df['loja'], df['marketplace'])), ini, fim)
    except Exception as e:
        st.error(f"Não foi possível carregar o Ads: {e}")
        return
    df['ads'] = df['loja'].map(lambda l: ads[l][0])
    df['ads_ate'] = df['loja'].map(lambda l: ads[l][1])
    df['ads_falta'] = df['loja'].map(lambda l: ads[l][2])
    df['ads_nota'] = df['loja'].map(lambda l: ads[l][3])
    for c in ('receita', 'margem_contabil', 'armazenagem', 'coleta', 'antigo', 'ads', 'outros'):
        df[c] = pd.to_numeric(df.get(c), errors='coerce').fillna(0.0)

    # O que falta em cada loja.
    ultimo_dia = fim - timedelta(days=1)

    def _faltantes(r):
        faltam = []
        if not usa_full(r['marketplace']):
            pass  # TikTok e Shein nao usam Full: nao ha custo a esperar
        elif r['armazenagem'] == 0:
            faltam.append('armazenagem de Full')
        elif pd.notna(r.get('full_ate')) and r['full_ate'] < ultimo_dia:
            # Custo do Full lancado so ate uma data: o resto do mes ainda vai
            # entrar. Sem isto o mes corrente pareceria com margem melhor.
            faltam.append(f"Full depois de {r['full_ate']:%d/%m}")
        if usa_full(r['marketplace']) and r['coleta'] == 0:
            faltam.append('coleta de Full')
        if r['ads_falta']:
            faltam.append(r['ads_falta'])
        return faltam

    df['faltam'] = df.apply(_faltantes, axis=1)
    df['completo'] = df['faltam'].str.len() == 0
    df['custo_extra'] = df[['armazenagem', 'coleta', 'antigo', 'ads', 'outros']].sum(axis=1)
    df['margem_ate_agora'] = df['margem_contabil'] - df['custo_extra']
    df = df.sort_values('receita', ascending=False)

    n_incompletas = int((~df['completo']).sum())

    # --- A falta de dado e a informacao principal, nao um rodape ---
    if n_incompletas:
        fontes = sorted({f for lst in df.loc[~df['completo'], 'faltam'] for f in lst})
        st.error(
            f"### ⚠️ {ano_mes} ainda NÃO está fechado\n\n"
            f"**{n_incompletas} de {len(df)} loja(s)** estão sem pelo menos um custo lançado. "
            f"Falta carregar: **{', '.join(fontes)}**.\n\n"
            f"Os valores abaixo são **parciais** e por definição **otimistas** — todo custo "
            f"que ainda entrar só faz a margem cair. **Não use para decidir preço ou cortar SKU.**"
        )
    else:
        rec = df['receita'].sum()
        mc = df['margem_contabil'].sum()
        mr = df['margem_ate_agora'].sum()
        st.success(f"✅ {ano_mes} fechado — todos os custos lançados em todas as lojas.")
        c1, c2, c3 = st.columns(3)
        c1.metric("Receita", _brl(rec))
        c2.metric("Margem contábil", f"{100*mc/rec:.1f}%" if rec else "—", _brl(mc))
        c3.metric("Margem real", f"{100*mr/rec:.1f}%" if rec else "—",
                  f"{_brl(mr)}  ({_brl(mr-mc)})", delta_color="inverse")

    linhas = []
    for _, r in df.iterrows():
        pct = (100 * r['margem_ate_agora'] / r['receita']) if r['receita'] else 0
        if r['completo']:
            situacao = "✅ fechado" + (f" · {r['ads_nota']}" if r['ads_nota'] else "")
            rotulo_margem = f"{pct:.1f}%"
        else:
            situacao = "🟡 falta " + ", ".join(r['faltam'])
            rotulo_margem = f"{pct:.1f}% (parcial)"
        linhas.append({
            'Loja': r['loja'],
            'Receita': _brl(r['receita']),
            '% contábil': f"{100*r['margem_contabil']/r['receita']:.1f}%" if r['receita'] else "—",
            'Custos lançados': _brl(-r['custo_extra']) if r['custo_extra'] else "—",
            'Full até': (f"{r['full_ate']:%d/%m}" if pd.notna(r['full_ate']) else
                         "não usa Full" if not usa_full(r['marketplace']) else "—"),
            'Ads': (r['ads_nota'] if r['ads_nota'] else
                    "—" if r['ads_falta'] and not r['ads'] else _brl(r['ads'])),
            'Ads até': f"{r['ads_ate']:%d/%m}" if pd.notna(r['ads_ate']) else "—",
            'Margem até agora': rotulo_margem,
            'Situação': situacao,
        })

    st.dataframe(pd.DataFrame(linhas), use_container_width=True, hide_index=True)

    # Armazenagem cobrada pela API sem produto identificado (estoque ou classe
    # do item desconhecidos). Entra na margem da loja do mesmo jeito; o aviso
    # e sobre a atribuicao por produto, que perde precisao acima de 5%.
    alto = df[(df['armazenagem'] > 0) & (df['full_nao_atribuido'] > 0.05 * df['armazenagem'])]
    if not alto.empty:
        st.warning(
            "⚠️ Armazenagem do Full **sem produto identificado** acima de 5% em: "
            + ", ".join(f"{r['loja']} ({100 * r['full_nao_atribuido'] / r['armazenagem']:.0f}%, "
                        f"{_brl(r['full_nao_atribuido'])})" for _, r in alto.iterrows())
            + ". O total da loja está certo; o custo por produto dessas lojas está menos preciso."
        )
    st.caption(
        "\"Margem até agora\" só vira **margem real** quando a linha estiver ✅ fechado. "
        "Enquanto houver custo por lançar, o número é um teto — nunca o resultado."
    )


def _brl(v):
    try:
        v = float(v)
    except (TypeError, ValueError):
        return "R$ 0,00"
    return f"R$ {v:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


MARKETPLACES = [
    ("🛒 Mercado Livre", "MERCADO LIVRE"),
    ("📦 Amazon", "AMAZON"),
    ("🛍️ Shopee", "SHOPEE"),
    ("👗 Shein", "SHEIN"),
    ("🏬 Magalu", "MAGALU"),
    ("🎵 TikTok", "TIKTOK"),
    ("📊 Geral", "GERAL"),
]

def main():
    st.title("📊 Performance Mensal")
    st.caption("v1.7 — template = tabela completa")

    engine = get_engine()
    ano_mes = _seletor_mes()

    tab_names = [m[0] for m in MARKETPLACES] + ["💰 Margem Real"]
    tabs = st.tabs(tab_names)

    for i, (label, mktp_code) in enumerate(MARKETPLACES):
        with tabs[i]:
            if mktp_code == "GERAL":
                _render_tab_geral(engine, ano_mes)
            else:
                _render_tab_marketplace(engine, mktp_code, ano_mes)

    with tabs[len(MARKETPLACES)]:
        try:
            _render_tab_margem_real(engine, ano_mes)
        except Exception as e:
            st.error("Esta aba encontrou um erro e foi isolada.")
            st.caption(f"Detalhe técnico: {type(e).__name__}: {e}")


if __name__ == "__main__":
    main()
