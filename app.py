import streamlit as st
import os
import importlib
import pandas as pd
from datetime import datetime, date, timedelta

# ============================================================
# CONFIGURAÇÃO DE PÁGINA
# ============================================================
st.set_page_config(page_title="Sistema Nala - Gestão", layout="wide", page_icon="🏪")

# ESTILO VISUAL NALA (Premium Corporate v2)
st.markdown("""
    <style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&display=swap');
    html, body, [class*="css"] { font-family: 'Inter', -apple-system, sans-serif; }

    /* Sidebar */
    [data-testid="stSidebar"] {
        background: linear-gradient(180deg, #001a38 0%, #002b5e 100%);
        border-right: 1px solid rgba(212,175,55,0.25);
    }
    [data-testid="stSidebar"] * { color: #e0e4e8 !important; }
    [data-testid="stSidebar"] .stRadio label:hover { color: #d4af37 !important; }
    [data-testid="stSidebar"] hr { border-color: rgba(212,175,55,0.2); margin: 8px 0; }

    /* Metrics */
    [data-testid="stMetric"] {
        background: #ffffff; padding: 14px 18px; border-radius: 6px;
        border-left: 3px solid #d4af37;
        box-shadow: 0 1px 4px rgba(0,0,0,0.06);
    }
    [data-testid="stMetricLabel"] { font-size: 0.78rem; color: #5a6a7a; font-weight: 500; }
    [data-testid="stMetricValue"] { font-size: 1.5rem; font-weight: 700; color: #0a1f3c; }

    /* Buttons */
    .stButton>button {
        border-radius: 6px; background: #002b5e; color: #ffffff !important;
        font-weight: 600; border: none; padding: 8px 20px;
        transition: all 0.2s ease; letter-spacing: 0.01em;
    }
    .stButton>button:hover { background: #003d82; box-shadow: 0 2px 8px rgba(0,43,94,0.3); }

    /* Panorama table */
    .panorama-container {
        background: #fff; border-radius: 8px; padding: 0;
        box-shadow: 0 1px 4px rgba(0,0,0,0.06); overflow: hidden;
        margin-top: 6px;
    }
    .panorama-title {
        font-size: 0.85rem; font-weight: 600; color: #0a1f3c;
        padding: 14px 18px 10px; margin: 0; border-bottom: 1px solid #eef1f5;
    }
    .panorama-table { width: 100%; border-collapse: collapse; font-size: 0.82rem; }
    .panorama-table th {
        background: #f4f6f9; color: #3a4a5c; padding: 9px 14px;
        text-align: left; font-weight: 600; font-size: 0.76rem;
        text-transform: uppercase; letter-spacing: 0.04em;
        border-bottom: 2px solid #e2e6ec;
    }
    .panorama-table td {
        padding: 9px 14px; border-bottom: 1px solid #f0f2f5; color: #1a2a3a;
    }
    .panorama-table tr:hover td { background: #fafbfd; }
    .panorama-table .row-total td {
        font-weight: 700; background: #f8f9fb; border-top: 2px solid #d4af37;
        color: #0a1f3c; font-size: 0.83rem;
    }
    .pct-up { color: #0e8a3e; font-weight: 600; }
    .pct-down { color: #d63031; font-weight: 600; }
    .pct-zero { color: #7a8a9a; font-weight: 500; }

    /* General refinements */
    h1 { font-weight: 700; letter-spacing: -0.02em; color: #0a1f3c; }
    .stDivider { margin: 12px 0 !important; }
    </style>
""", unsafe_allow_html=True)


# ============================================================
# CONEXÃO COM BANCO — agnóstico ao ambiente
# ============================================================
from database_utils import get_engine

def _is_dev_environment():
    """Detecta se estamos no ambiente Dev baseado na URL do banco."""
    try:
        db_url = st.secrets.get("DB_URL", "")
        return "ep-icy-shadow" in db_url
    except Exception:
        return False


# ============================================================
# FUNÇÕES AUXILIARES
# ============================================================

def carregar_modulo(nome_modulo):
    """
    Carrega módulos .py dinamicamente.

    PERF v3.6 — Antes: importlib.reload() era chamado em TODO rerun (cada clique),
    forçando reparse + reexecução do módulo inteiro. Causa principal do "ficou
    carregando" a cada interação.

    Agora: reload acontece apenas em ambiente Dev (para refletir mudanças durante
    desenvolvimento) ou quando o usuário aciona explicitamente o toggle na sidebar.
    Em produção, import normal — Python aproveita o cache de módulos.
    """
    try:
        modulo = importlib.import_module(nome_modulo)
        if _is_dev_environment() or st.session_state.get('_force_reload_modules', False):
            importlib.reload(modulo)
        modulo.main()
    except Exception as e:
        st.error(f"⚠️ Erro crítico no módulo '{nome_modulo}':")
        st.exception(e)


# ============================================================
# AUTENTICAÇÃO
# ============================================================

def _autenticar_usuario(username: str, senha: str, engine) -> dict | None:
    """Autentica usuário contra dim_usuarios usando bcrypt."""
    import bcrypt

    try:
        conn = engine.raw_connection()
        cursor = conn.cursor()

        cursor.execute("""
            SELECT id_usuario, username, password_hash, role,
                   COALESCE(nome, username) as nome
            FROM dim_usuarios
            WHERE username = %s AND ativo = TRUE
        """, (username.strip(),))

        row = cursor.fetchone()

        if not row:
            cursor.close()
            conn.close()
            return None

        id_usuario, db_username, password_hash, role, nome = row

        if not bcrypt.checkpw(senha.encode('utf-8'), password_hash.encode('utf-8')):
            cursor.close()
            conn.close()
            return None

        lojas_permitidas = []
        cursor.execute("""
            SELECT dl.loja
            FROM dim_usuario_lojas dul
            JOIN dim_lojas dl ON dul.id_loja = dl.id
            WHERE dul.id_usuario = %s
        """, (id_usuario,))
        lojas_permitidas = [r[0] for r in cursor.fetchall()]

        cursor.close()
        conn.close()

        return {
            'id_usuario': id_usuario,
            'username': db_username,
            'nome': nome,
            'role': role,
            'lojas_permitidas': lojas_permitidas,
        }

    except Exception as e:
        st.error(f"Erro na autenticação: {e}")
        return None


def _contar_usuarios(engine) -> int:
    try:
        conn = engine.raw_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM dim_usuarios WHERE ativo = TRUE")
        total = cursor.fetchone()[0]
        cursor.close()
        conn.close()
        return total
    except Exception:
        return -1


def _criar_primeiro_admin(username: str, senha: str, engine) -> bool:
    import bcrypt

    try:
        password_hash = bcrypt.hashpw(
            senha.encode('utf-8'), bcrypt.gensalt()
        ).decode('utf-8')

        conn = engine.raw_connection()
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO dim_usuarios (username, password_hash, role, nome)
            VALUES (%s, %s, 'ADMIN', %s)
        """, (username.strip(), password_hash, username.strip()))
        conn.commit()
        cursor.close()
        conn.close()
        return True
    except Exception as e:
        st.error(f"Erro ao criar usuário: {e}")
        return False


def _tela_setup_inicial(engine):
    col1, col2, col3 = st.columns([1, 1.5, 1])
    with col2:
        st.markdown("<h1 style='text-align:center; color:#d4af37;'>NALA</h1>",
                    unsafe_allow_html=True)
        st.title("Configuração Inicial")
        st.info("Nenhum usuário encontrado. Crie o primeiro administrador para começar.")

        with st.form("form_setup"):
            username = st.text_input("Username do Admin")
            senha = st.text_input("Senha (mín. 6 caracteres)", type="password")
            senha_conf = st.text_input("Confirmar Senha", type="password")

            if st.form_submit_button("🚀 Criar Admin e Começar", type="primary"):
                if not username or not username.strip():
                    st.error("Username não pode ser vazio.")
                elif len(senha) < 6:
                    st.error("Senha deve ter pelo menos 6 caracteres.")
                elif senha != senha_conf:
                    st.error("As senhas não coincidem.")
                else:
                    if _criar_primeiro_admin(username, senha, engine):
                        st.success(f"Admin '{username}' criado! Faça login abaixo.")
                        st.rerun()


def _tela_login(engine):
    col1, col2, col3 = st.columns([1, 1.2, 1])
    with col2:
        if os.path.exists("logo.png"):
            st.image("logo.png", width=200)
        else:
            st.markdown("<h1 style='text-align:center; color:#d4af37;'>NALA</h1>",
                        unsafe_allow_html=True)

        st.title("Hub Nala - Login")

        with st.form("login"):
            username = st.text_input("Usuário")
            senha = st.text_input("Senha", type="password")

            if st.form_submit_button("Acessar", type="primary"):
                if not username or not senha:
                    st.error("Preencha usuário e senha.")
                else:
                    usuario = _autenticar_usuario(username, senha, engine)
                    if usuario:
                        st.session_state.logado = True
                        st.session_state.usuario = usuario
                        st.rerun()
                    else:
                        st.error("Acesso negado. Usuário ou senha incorretos.")


# ============================================================
# HELPERS DE MESES
# ============================================================

_MESES_PT = ['Janeiro', 'Fevereiro', 'Março', 'Abril', 'Maio', 'Junho',
             'Julho', 'Agosto', 'Setembro', 'Outubro', 'Novembro', 'Dezembro']


def _gerar_opcoes_meses(n=12):
    """Gera dict {label: 'YYYY-MM'} dos últimos N meses para selectbox."""
    hoje = date.today()
    opcoes = {}
    for i in range(n):
        ano = hoje.year
        mes = hoje.month - i
        while mes < 1:
            mes += 12
            ano -= 1
        label = f"{_MESES_PT[mes - 1]} {ano}"
        valor = f"{ano:04d}-{mes:02d}"
        opcoes[label] = valor
    return opcoes


def _ano_mes_para_datas(ano_mes):
    """Retorna (primeiro_dia, ultimo_dia) como date objects."""
    from calendar import monthrange
    ano, mes = int(ano_mes[:4]), int(ano_mes[5:7])
    primeiro = date(ano, mes, 1)
    _, dias = monthrange(ano, mes)
    ultimo = date(ano, mes, dias)
    return primeiro, ultimo


def _mes_anterior(ano_mes):
    """Retorna ano_mes string do mês anterior."""
    ano, mes = int(ano_mes[:4]), int(ano_mes[5:7])
    mes -= 1
    if mes < 1:
        mes = 12
        ano -= 1
    return f"{ano:04d}-{mes:02d}"


# ============================================================
# PAINEL DE INÍCIO — MÉTRICAS
# ============================================================

def _user_lojas_key():
    """Chave de cache estável para o filtro de lojas do usuário logado."""
    from permissoes import ve_todas_lojas, get_lojas_usuario
    if ve_todas_lojas():
        return ('ALL',)
    lojas = get_lojas_usuario()
    return tuple(sorted(lojas)) if lojas else ('NONE',)


@st.cache_data(ttl=180, show_spinner=False)
def _metricas_inicio_cached(ano_mes, lojas_key):
    """Versão cacheada (3 min) — chave: ano_mes + tupla de lojas do usuário."""
    from database_utils import get_engine
    engine = get_engine()

    primeiro_sel, ultimo_sel = _ano_mes_para_datas(ano_mes)
    mes_ant = _mes_anterior(ano_mes)
    primeiro_ant, ultimo_ant = _ano_mes_para_datas(mes_ant)

    # Sempre exclui lojas ocultas do painel; restringe por loja se usuário não vê tudo
    where_loja_base = ""
    params_loja = []
    if lojas_key and lojas_key != ('ALL',) and lojas_key != ('NONE',):
        placeholders = ', '.join(['%s'] * len(lojas_key))
        where_loja_base = f" AND loja IN ({placeholders})"
        params_loja = list(lojas_key)
    where_loja = (
        " AND loja_origem IN (SELECT loja FROM dim_lojas "
        f"WHERE visivel_no_painel IS DISTINCT FROM FALSE{where_loja_base})"
    )

    try:
        conn = engine.raw_connection()
        cursor = conn.cursor()

        cursor.execute(f"""
            SELECT COALESCE(SUM(valor_venda_efetivo), 0),
                   COALESCE(COUNT(*), 0),
                   COALESCE(SUM(margem_total) / NULLIF(SUM(valor_venda_efetivo), 0) * 100, 0)
            FROM fact_vendas_snapshot
            WHERE data_venda >= %s AND data_venda <= %s {where_loja}
        """, [primeiro_sel, ultimo_sel] + params_loja)
        fat_sel, ped_sel, margem_sel = cursor.fetchone()

        cursor.execute(f"""
            SELECT COALESCE(SUM(valor_venda_efetivo), 0),
                   COALESCE(COUNT(*), 0),
                   COALESCE(SUM(margem_total) / NULLIF(SUM(valor_venda_efetivo), 0) * 100, 0)
            FROM fact_vendas_snapshot
            WHERE data_venda >= %s AND data_venda <= %s {where_loja}
        """, [primeiro_ant, ultimo_ant] + params_loja)
        fat_ant, ped_ant, margem_ant = cursor.fetchone()

        cursor.execute("SELECT COUNT(*) FROM dim_produtos WHERE status = 'Ativo'")
        total_skus = cursor.fetchone()[0]

        cursor.close()
        conn.close()
        return (fat_sel, ped_sel, margem_sel, fat_ant, ped_ant, margem_ant, total_skus)
    except Exception:
        return None


def _buscar_metricas_inicio(engine, ano_mes=None):
    """Busca métricas do mês selecionado e anterior para o painel. (wrapper de cache)"""
    if ano_mes is None:
        ano_mes = date.today().strftime('%Y-%m')

    res = _metricas_inicio_cached(ano_mes, _user_lojas_key())

    try:
        if res is None:
            raise ValueError("query falhou")
        fat_sel, ped_sel, margem_sel, fat_ant, ped_ant, margem_ant, total_skus = res

        var_fat = ((float(fat_sel) / float(fat_ant) - 1) * 100) if fat_ant > 0 else 0
        var_ped = ((int(ped_sel) / int(ped_ant) - 1) * 100) if ped_ant > 0 else 0
        var_margem = float(margem_sel) - float(margem_ant)

        def fmt_brl(v):
            v = float(v)
            if v >= 1000:
                return f"R$ {v/1000:,.1f}k".replace(",", "X").replace(".", ",").replace("X", ".")
            return f"R$ {v:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")

        return {
            'faturamento': fmt_brl(fat_sel),
            'var_fat': f"{var_fat:+.1f}%",
            'pedidos': f"{int(ped_sel):,}".replace(",", "."),
            'var_ped': f"{var_ped:+.1f}%",
            'margem': f"{float(margem_sel):.1f}%",
            'var_margem': f"{var_margem:+.1f}%",
            'skus': str(total_skus),
        }
    except Exception:
        return {
            'faturamento': "—", 'var_fat': None,
            'pedidos': "—", 'var_ped': None,
            'margem': "—", 'var_margem': None,
            'skus': "—",
        }


# ============================================================
# PANORAMA DE VENDAS POR LOJA
# ============================================================

@st.cache_data(ttl=180, show_spinner=False)
def _buscar_metas_panorama_cached(ano_mes):
    """Meta de todas as lojas que vale para o mês: cadastrada ou herdada do
    último mês com meta (C60, regra única em performance_utils). Cache 3 min."""
    from database_utils import get_engine
    from performance_utils import buscar_metas_lojas_vigentes
    engine = get_engine()
    try:
        df = buscar_metas_lojas_vigentes(engine, ano_mes)
        return {
            r['loja_origem']: {'meta_receita': float(r['meta_receita'] or 0),
                               'modelo': r['modelo_projecao'] or 'Linear',
                               'mes_origem': r['mes_origem']}
            for _, r in df.iterrows()
        }
    except Exception:
        return {}


def _buscar_metas_panorama(engine, ano_mes):
    """Wrapper de compatibilidade — delega para versão cacheada."""
    return _buscar_metas_panorama_cached(ano_mes)


@st.cache_data(ttl=180, show_spinner=False)
def _panorama_lojas_cached(ano_mes, lojas_key):
    """
    Versão cacheada (3 min) do panorama de vendas por loja.
    v3.7: usa dim_lojas como base (mostra lojas sem vendas + respeita visivel_no_painel).
    Retorna rows: (loja, ult_att, max_mes_sel, vendas_sel, fat_sel,
                   fat_ant_total, fat_ant_prop, margem_pct_sel)
    """
    from database_utils import get_engine
    engine = get_engine()

    primeiro_sel, ultimo_sel = _ano_mes_para_datas(ano_mes)
    mes_ant = _mes_anterior(ano_mes)
    primeiro_ant, ultimo_ant = _ano_mes_para_datas(mes_ant)
    fallback_ant = primeiro_ant - timedelta(days=1)

    try:
        conn = engine.raw_connection()
        cursor = conn.cursor()

        # Filtro de lojas do usuário: incide sobre dim_lojas, não sobre fact
        where_loja_base = ""
        params_loja = []
        if lojas_key and lojas_key != ('ALL',) and lojas_key != ('NONE',):
            placeholders = ', '.join(['%s'] * len(lojas_key))
            where_loja_base = f" AND loja IN ({placeholders})"
            params_loja = list(lojas_key)

        query = f"""
            WITH lojas_visiveis AS (
                SELECT loja
                FROM dim_lojas
                WHERE visivel_no_painel IS DISTINCT FROM FALSE{where_loja_base}
            ),
            max_dates AS (
                SELECT loja_origem,
                       MAX(data_venda) FILTER (WHERE data_venda >= %s AND data_venda <= %s) AS max_mes_sel
                FROM fact_vendas_snapshot
                WHERE loja_origem IN (SELECT loja FROM lojas_visiveis)
                GROUP BY loja_origem
            )
            SELECT
                lv.loja                                                                                          AS loja_origem,
                MAX(f.data_venda)                                                                                AS ultima_att,
                md.max_mes_sel,
                COUNT(*) FILTER (WHERE f.data_venda >= %s AND f.data_venda <= %s)                                AS vendas_sel,
                COALESCE(SUM(f.valor_venda_efetivo) FILTER (WHERE f.data_venda >= %s AND f.data_venda <= %s), 0) AS fat_sel,
                COALESCE(SUM(f.valor_venda_efetivo) FILTER (WHERE f.data_venda >= %s AND f.data_venda <= %s), 0) AS fat_ant_total,
                COALESCE(SUM(f.valor_venda_efetivo) FILTER (
                    WHERE f.data_venda >= %s
                      AND f.data_venda <= COALESCE(md.max_mes_sel - INTERVAL '1 month', %s::date)
                ), 0)                                                                                            AS fat_ant_prop,
                SUM(f.margem_total) FILTER (WHERE f.data_venda >= %s AND f.data_venda <= %s) * 100
                    / NULLIF(SUM(f.valor_venda_efetivo) FILTER (WHERE f.data_venda >= %s AND f.data_venda <= %s), 0)  AS margem_pct_sel
            FROM lojas_visiveis lv
            LEFT JOIN fact_vendas_snapshot f ON f.loja_origem = lv.loja
            LEFT JOIN max_dates md ON md.loja_origem = lv.loja
            GROUP BY lv.loja, md.max_mes_sel
            ORDER BY lv.loja
        """

        params = params_loja + [
            primeiro_sel, ultimo_sel,
            primeiro_sel, ultimo_sel,
            primeiro_sel, ultimo_sel,
            primeiro_ant, ultimo_ant,
            primeiro_ant, fallback_ant,
            primeiro_sel, ultimo_sel,
            primeiro_sel, ultimo_sel,
        ]

        cursor.execute(query, params)
        rows = cursor.fetchall()
        cursor.close()
        conn.close()

        return rows

    except Exception as e:
        return ('ERROR', str(e))


def _buscar_panorama_lojas(engine, ano_mes=None):
    """Wrapper de compatibilidade — delega para versão cacheada."""
    if ano_mes is None:
        ano_mes = date.today().strftime('%Y-%m')
    res = _panorama_lojas_cached(ano_mes, _user_lojas_key())
    if isinstance(res, tuple) and len(res) == 2 and res[0] == 'ERROR':
        st.error(f"Erro ao buscar panorama: {res[1]}")
        return []
    return res


def _renderizar_panorama(rows, metas, ano_mes, engine):
    """Renderiza tabela HTML do panorama com Meta, Projetado e Performance."""
    from performance_utils import calcular_projecao, get_dias_vendas, rotulo_meta_herdada
    lojas_meta_herdada = []  # C60: lojas cuja meta veio de outro mês

    # Nomes dos meses
    ano_sel, mes_sel = int(ano_mes[:4]), int(ano_mes[5:7])
    nome_mes_sel = _MESES_PT[mes_sel - 1]
    mes_ant_str = _mes_anterior(ano_mes)
    mes_ant_num = int(mes_ant_str[5:7])
    nome_mes_ant = _MESES_PT[mes_ant_num - 1]

    _, ultimo_sel = _ano_mes_para_datas(ano_mes)
    dias_mes = ultimo_sel.day  # total de dias no mês

    def fmt_brl(v):
        v = float(v)
        formatted = f"{v:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
        return f"R$ {formatted}"

    def fmt_brl_short(v):
        v = float(v)
        if v >= 1000:
            return f"R$ {v/1000:,.1f}k".replace(",", "X").replace(".", ",").replace("X", ".")
        return fmt_brl(v)

    def fmt_int(v):
        return f"{int(v):,}".replace(",", ".")

    def fmt_pct_vs(fat_sel, fat_ant_prop, max_date_sel):
        fat_sel = float(fat_sel)
        fat_ant_prop = float(fat_ant_prop)
        if max_date_sel is None:
            return '<span class="pct-zero">—</span>'

        ref_str = f'<span style="color:#9aa5b4;font-size:0.72rem;display:block;margin-top:1px">até dia {max_date_sel.day:02d}</span>'

        if fat_ant_prop == 0:
            if fat_sel > 0:
                return f'<span class="pct-up">▲ novo</span>{ref_str}'
            return '<span class="pct-zero">—</span>'
        pct = (fat_sel / fat_ant_prop - 1) * 100
        if pct > 0:
            return f'<span class="pct-up">▲ +{pct:.1f}%</span>{ref_str}'
        elif pct < 0:
            return f'<span class="pct-down">▼ {pct:.1f}%</span>{ref_str}'
        return f'<span class="pct-zero">0,0%</span>{ref_str}'

    def fmt_perf(perf):
        if perf is None:
            return '<span class="pct-zero">—</span>'
        if perf >= 100:
            return f'<span class="pct-up">🟢 {perf:.1f}%</span>'
        elif perf >= 80:
            return f'<span style="color:#e67e22;font-weight:600">🟡 {perf:.1f}%</span>'
        else:
            return f'<span class="pct-down">🔴 {perf:.1f}%</span>'

    def fmt_margem(margem):
        if margem is None:
            return '<span class="pct-zero">—</span>'
        m = float(margem)
        if m >= 20:
            return f'<span class="pct-up">{m:.1f}%</span>'
        if m >= 10:
            return f'<span style="color:#e67e22;font-weight:600">{m:.1f}%</span>'
        if m > 0:
            return f'<span class="pct-down">{m:.1f}%</span>'
        return f'<span class="pct-down">{m:.1f}%</span>'

    # Header
    html = f'''<div class="panorama-container">
    <div class="panorama-title">Panorama de Vendas por Loja — {nome_mes_sel} {ano_sel}</div>
    <table class="panorama-table">
    <thead><tr>
        <th>Loja</th>
        <th>Últ. Att</th>
        <th style="text-align:right">Fat. {nome_mes_ant}</th>
        <th style="text-align:right">% vs {nome_mes_ant}</th>
        <th style="text-align:right">Meta {nome_mes_sel}</th>
        <th style="text-align:right">Vendas {nome_mes_sel}</th>
        <th style="text-align:right">Fat. {nome_mes_sel}</th>
        <th style="text-align:right">Margem</th>
        <th style="text-align:right">Projetado</th>
        <th style="text-align:right">Performance</th>
    </tr></thead><tbody>'''

    # Acumuladores para linha total
    tot_vendas = 0
    tot_fat_sel = 0.0
    tot_fat_ant = 0.0
    tot_fat_ant_prop = 0.0
    tot_meta = 0.0
    tot_projetado = 0.0
    tot_projetado_com_meta = 0.0  # apenas lojas COM meta — usado no cálculo de performance
    # Margem TOTAL ponderada pela receita: soma(margem% × faturamento) ÷ soma(faturamento)
    # = SUM(margem_total) ÷ SUM(valor_venda_efetivo) de todas as lojas
    soma_margem_x_fat = 0.0
    soma_fat_com_margem = 0.0

    for row in rows:
        # v3.6: tupla agora tem 8 colunas (8ª = margem_pct_sel)
        loja, ult_att, max_mes, vendas, fat_sel, fat_ant_t, fat_ant_p = row[:7]
        margem_pct = row[7] if len(row) > 7 else None

        ult_str = ult_att.strftime('%d/%m/%Y') if ult_att else '—'
        fat_sel_f = float(fat_sel)
        vendas_int = int(vendas)

        tot_vendas += vendas_int
        tot_fat_sel += fat_sel_f
        tot_fat_ant += float(fat_ant_t)
        tot_fat_ant_prop += float(fat_ant_p)

        if margem_pct is not None and fat_sel_f > 0:
            soma_margem_x_fat += float(margem_pct) * fat_sel_f
            soma_fat_com_margem += fat_sel_f

        # Meta e modelo da loja
        meta_info = metas.get(loja)
        meta_receita = meta_info['meta_receita'] if meta_info else 0
        modelo = meta_info['modelo'] if meta_info else 'Linear'

        # Projetado baseado na última data de vendas lançadas para ESTA loja
        projetado = 0.0
        if max_mes is not None and fat_sel_f > 0:
            max_date = max_mes
            if isinstance(max_date, datetime):
                max_date = max_date.date()
            dias_vendas, _ = get_dias_vendas(ano_mes, data_ref=max_date)
            projetado = calcular_projecao(fat_sel_f, dias_vendas, dias_mes, modelo)

        # Performance = projetado / meta
        perf = (projetado / meta_receita * 100) if meta_receita > 0 and projetado > 0 else None

        tot_meta += meta_receita
        tot_projetado += projetado
        if meta_receita > 0:
            tot_projetado_com_meta += projetado

        # Formatação
        meta_html = fmt_brl_short(meta_receita) if meta_receita > 0 else '<span class="pct-zero">—</span>'
        rotulo_herdada = rotulo_meta_herdada((meta_info or {}).get('mes_origem'), ano_mes)
        if meta_receita > 0 and rotulo_herdada:
            lojas_meta_herdada.append(f"{loja} ({rotulo_herdada})")
            meta_html += f'<span class="pct-zero" title="{rotulo_herdada}"> *</span>'
        proj_html = fmt_brl_short(projetado) if projetado > 0 else '<span class="pct-zero">—</span>'

        html += f'''<tr>
            <td><strong>{loja}</strong></td>
            <td>{ult_str}</td>
            <td style="text-align:right">{fmt_brl(fat_ant_t)}</td>
            <td style="text-align:right">{fmt_pct_vs(fat_sel, fat_ant_p, max_mes)}</td>
            <td style="text-align:right">{meta_html}</td>
            <td style="text-align:right">{fmt_int(vendas_int)}</td>
            <td style="text-align:right">{fmt_brl(fat_sel_f)}</td>
            <td style="text-align:right">{fmt_margem(margem_pct)}</td>
            <td style="text-align:right">{proj_html}</td>
            <td style="text-align:right">{fmt_perf(perf)}</td>
        </tr>'''

    # ─── Linha TOTAL ───
    tot_pct_html = '<span class="pct-zero">—</span>'
    if tot_fat_ant_prop > 0:
        tot_pct = (tot_fat_sel / tot_fat_ant_prop - 1) * 100
        if tot_pct > 0:
            tot_pct_html = f'<span class="pct-up">▲ +{tot_pct:.1f}%</span>'
        elif tot_pct < 0:
            tot_pct_html = f'<span class="pct-down">▼ {tot_pct:.1f}%</span>'
        else:
            tot_pct_html = '<span class="pct-zero">0,0%</span>'
    elif tot_fat_sel > 0:
        tot_pct_html = '<span class="pct-up">▲ novo</span>'

    tot_meta_html = fmt_brl_short(tot_meta) if tot_meta > 0 else '<span class="pct-zero">—</span>'
    tot_proj_html = fmt_brl_short(tot_projetado) if tot_projetado > 0 else '<span class="pct-zero">—</span>'
    # Performance total: considera APENAS projetado de lojas que têm meta cadastrada
    tot_perf = (tot_projetado_com_meta / tot_meta * 100) if tot_meta > 0 and tot_projetado_com_meta > 0 else None
    # Margem total: ponderada pelo faturamento de cada loja
    tot_margem = (soma_margem_x_fat / soma_fat_com_margem) if soma_fat_com_margem > 0 else None

    html += f'''<tr class="row-total">
        <td>TOTAL</td>
        <td></td>
        <td style="text-align:right">{fmt_brl(tot_fat_ant)}</td>
        <td style="text-align:right">{tot_pct_html}</td>
        <td style="text-align:right">{tot_meta_html}</td>
        <td style="text-align:right">{fmt_int(tot_vendas)}</td>
        <td style="text-align:right">{fmt_brl(tot_fat_sel)}</td>
        <td style="text-align:right">{fmt_margem(tot_margem)}</td>
        <td style="text-align:right">{tot_proj_html}</td>
        <td style="text-align:right">{fmt_perf(tot_perf)}</td>
    </tr>'''

    html += '</tbody></table></div>'

    st.markdown(html, unsafe_allow_html=True)

    # Nota explicativa
    lojas_com_meta = sum(1 for loja, *_ in rows if metas.get(loja, {}).get('meta_receita', 0) > 0)
    total_lojas = len(rows)
    if lojas_com_meta > 0 and lojas_com_meta < total_lojas:
        st.caption(f"ℹ️ Performance total calculada apenas sobre as {lojas_com_meta} loja(s) com meta cadastrada. "
                   f"Lojas sem meta contribuem para o faturamento e projetado geral, mas não entram no cálculo de performance.")
    if lojas_meta_herdada:
        st.caption("\\* Meta herdada (o mês não tem meta cadastrada; vale a do último mês com meta): "
                   + "; ".join(lojas_meta_herdada) + ". Para mudar, cadastre na aba Performance.")


# ============================================================
# ÁREA LOGADA — ROTEAMENTO
# ============================================================

def _area_logada(engine):
    """Área principal após login — sidebar + roteamento de módulos."""
    from permissoes import (
        get_opcoes_menu, get_modulo_do_menu,
        mostrar_badge_leitura, mostrar_badge_filtro_loja,
        eh_somente_leitura, pode_acessar,
    )

    usuario = st.session_state.get('usuario', {})
    role = usuario.get('role', '')
    nome = usuario.get('nome', usuario.get('username', ''))

    # ---- SIDEBAR ----
    with st.sidebar:
        if os.path.exists("logo.png"):
            st.image("logo.png", width=130)
        else:
            st.markdown("<h2 style='color: #d4af37; text-align: center; margin:0;'>NALA</h2>",
                        unsafe_allow_html=True)

        if _is_dev_environment():
            st.warning("⚠️ AMBIENTE DE DESENVOLVIMENTO (TESTES)")

        st.markdown("---")

        opcoes_menu = get_opcoes_menu()
        # F9: link salvo com ?tela=escritorio abre direto no Escritório (só na 1ª carga)
        _ini = 0
        if st.query_params.get("tela") == "escritorio" and "🏢 Escritório" in opcoes_menu:
            _ini = opcoes_menu.index("🏢 Escritório")
        aba = st.radio("Menu Principal:", opcoes_menu, index=_ini)

        st.markdown("---")
        st.caption(f"👤 {nome} ({role})")

        if st.button("🚪 Sair"):
            st.session_state.logado = False
            st.session_state.usuario = {}
            st.rerun()

        # v3.6: ferramentas de cache (úteis quando dev sobe nova versão sem reiniciar app)
        with st.expander("🔧 Cache & Reload", expanded=False):
            if st.button("♻️ Limpar cache de dados"):
                st.cache_data.clear()
                st.success("Cache limpo.")
                st.rerun()
            if st.button("🔄 Recarregar código dos módulos"):
                # Recarrega explicitamente os módulos utilitários que não passam por
                # carregar_modulo() (e portanto nunca são recarregados pelo flag normal).
                for _nome in ['processar_tiktok', 'processar_amazon', 'processar_shein',
                               'processar_magalu', 'database_utils']:
                    try:
                        importlib.reload(importlib.import_module(_nome))
                    except Exception:
                        pass
                st.session_state['_force_reload_modules'] = True
                st.success("Módulos recarregados.")
                st.rerun()
            else:
                # Reset do flag depois de usado
                if st.session_state.get('_force_reload_modules'):
                    st.session_state['_force_reload_modules'] = False

    # ---- ROTEAMENTO ----
    modulo = get_modulo_do_menu(aba)
    try:
        import cronometro
        cronometro.marcar_modulo(modulo)
    except Exception:
        pass

    if modulo == 'inicio':
        st.title("📊 Painel de Controle")

        mostrar_badge_filtro_loja()

        # ─── SELETOR DE MÊS ───
        opcoes_meses = _gerar_opcoes_meses(12)
        col_mes, col_space = st.columns([1, 3])
        with col_mes:
            mes_sel_label = st.selectbox("📅 Mês de referência:",
                                         list(opcoes_meses.keys()),
                                         key="painel_mes_ref")
        ano_mes = opcoes_meses[mes_sel_label]
        nome_mes = mes_sel_label.split()[0]  # ex: "Abril"
        mes_ant_num = int(_mes_anterior(ano_mes)[5:7])
        nome_mes_ant = _MESES_PT[mes_ant_num - 1]

        # ─── MÉTRICAS ───
        m = _buscar_metricas_inicio(engine, ano_mes)
        c1, c2, c3, c4 = st.columns(4)
        c1.metric(f"Faturamento {nome_mes}", m['faturamento'], m['var_fat'])
        c2.metric(f"Pedidos {nome_mes}", m['pedidos'], m['var_ped'])
        c3.metric("Margem Média", m['margem'], m['var_margem'])
        c4.metric("SKUs na Base", m['skus'])

        st.markdown("<div style='height:18px'></div>", unsafe_allow_html=True)

        # ─── PANORAMA ───
        rows = _buscar_panorama_lojas(engine, ano_mes)
        metas_pan = _buscar_metas_panorama(engine, ano_mes)

        if rows:
            _renderizar_panorama(rows, metas_pan, ano_mes, engine)
        else:
            st.info("Nenhuma venda encontrada para exibir o panorama.")

    elif modulo == 'performance':
        mostrar_badge_leitura('performance')
        mostrar_badge_filtro_loja()
        carregar_modulo("performance")

    elif modulo == 'skus':
        mostrar_badge_leitura('skus')
        carregar_modulo("gestao_skus")

    elif modulo == 'vendas':
        mostrar_badge_leitura('vendas')
        mostrar_badge_filtro_loja()
        carregar_modulo("central_uploads")

    elif modulo == 'tags':
        mostrar_badge_leitura('tags')
        mostrar_badge_filtro_loja()
        carregar_modulo("gestao_tags")

    elif modulo == 'analise_produtos':
        mostrar_badge_leitura('analise_produtos')
        mostrar_badge_filtro_loja()
        carregar_modulo("analise_produtos")

    elif modulo == 'compras':
        mostrar_badge_leitura('compras')
        carregar_modulo("app_compras")

    elif modulo == 'calculadora':
        carregar_modulo("calculadora")

    elif modulo == 'ia':
        mostrar_badge_filtro_loja()
        carregar_modulo("nala_ia")

    elif modulo == 'kanban':
        carregar_modulo("kanban_board")

    elif modulo == 'tabela_preco':
        from tabela_preco import tabela_preco_page
        tabela_preco_page()

    elif modulo == 'sinais':
        mostrar_badge_filtro_loja()
        import sinais_dia
        if _is_dev_environment() or st.session_state.get('_force_reload_modules', False):
            importlib.reload(sinais_dia)
            import full_por_loja
            importlib.reload(full_por_loja)
        sinais_dia.render(engine)

    elif modulo == 'plano_escala':
        mostrar_badge_leitura('plano_escala')
        mostrar_badge_filtro_loja()
        import plano_escala
        if _is_dev_environment() or st.session_state.get('_force_reload_modules', False):
            importlib.reload(plano_escala)
        plano_escala.render(engine)

    elif modulo == 'escritorio':
        import escritorio_virtual
        if _is_dev_environment() or st.session_state.get('_force_reload_modules', False):
            importlib.reload(escritorio_virtual)
        escritorio_virtual.render(engine)

    elif modulo == 'ads':
        mostrar_badge_filtro_loja()
        from analise_ads import modulo_ads
        modulo_ads(engine)

    elif modulo == 'config':
        mostrar_badge_leitura('config')
        carregar_modulo("configuracoes")


# ============================================================
# MAIN
# ============================================================

def main():
    if 'logado' not in st.session_state:
        st.session_state.logado = False
    if 'usuario' not in st.session_state:
        st.session_state.usuario = {}

    engine = get_engine()

    # Cronômetro (01/12/2026): mede cada tela; nunca derruba o app.
    import cronometro
    cronometro.instalar(engine)
    cronometro.comecar(primeira_da_sessao='_crono_sessao' not in st.session_state)
    st.session_state['_crono_sessao'] = True
    try:
        _garantir_schema(engine)

        if not st.session_state.logado:
            total = _contar_usuarios(engine)
            if total == 0:
                _tela_setup_inicial(engine)
            else:
                _tela_login(engine)
        else:
            _area_logada(engine)
    finally:
        _u = st.session_state.get('usuario') or {}
        cronometro.terminar(engine, 'dev' if _is_dev_environment() else 'producao',
                            _u.get('username') or _u.get('nome'))


# Tudo o que as _garantir_* abaixo criam. Se já existe, a abertura não tenta
# DDL: o usuário do app (app_nala) não tem CREATE/ALTER, e cada tentativa era
# uma ida ao banco perdida, falhando calada, a cada clique.
SQL_SCHEMA_EM_DIA = """
    SELECT to_regclass('public.dim_usuario_lojas') IS NOT NULL
       AND to_regclass('public.dim_estoque') IS NOT NULL
       AND to_regclass('public.ix_dim_estoque_data') IS NOT NULL
       AND to_regclass('public.fact_estoque_mensal') IS NOT NULL
       AND to_regclass('public.ix_estoque_mensal_ref') IS NOT NULL
       AND to_regclass('public.ix_estoque_mensal_loja') IS NOT NULL
       AND to_regclass('public.dim_tiktok_skus') IS NOT NULL
       AND to_regclass('public.ix_custos_extras_anuncio') IS NOT NULL
       AND to_regclass('public.ix_custos_extras_periodo') IS NOT NULL
       AND (SELECT count(*)
              FROM (VALUES ('dim_usuarios', 'nome'),
                           ('dim_lojas', 'visivel_no_painel'),
                           ('fact_custos_extras', 'sku'),
                           ('fact_custos_extras', 'codigo_anuncio'),
                           ('fact_custos_extras', 'arquivo_origem')) c(tabela, coluna)
              JOIN pg_attribute a
                ON a.attrelid = to_regclass('public.' || c.tabela)
               AND a.attname = c.coluna
               AND NOT a.attisdropped) = 5
"""


def _schema_em_dia(engine):
    try:
        conn = engine.raw_connection()
        cursor = conn.cursor()
        cursor.execute(SQL_SCHEMA_EM_DIA)
        em_dia = bool(cursor.fetchone()[0])
        cursor.close()
        conn.close()
        return em_dia
    except Exception:
        return False


@st.cache_resource(show_spinner=False)
def _garantir_schema(_engine):
    """Uma vez por processo; só roda a DDL se faltar alguma peça.
    visivel_no_painel NULL já conta como visível em todas as telas."""
    if _schema_em_dia(_engine):
        return
    _garantir_tabela_usuario_lojas(_engine)
    _garantir_tabela_estoque(_engine)
    _garantir_tabela_estoque_mensal(_engine)
    _garantir_coluna_visivel_painel(_engine)
    _garantir_tabela_tiktok_skus(_engine)
    _garantir_colunas_custos_extras(_engine)


def _garantir_tabela_usuario_lojas(engine):
    try:
        conn = engine.raw_connection()
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dim_usuario_lojas (
                id SERIAL PRIMARY KEY,
                id_usuario INTEGER NOT NULL REFERENCES dim_usuarios(id_usuario) ON DELETE CASCADE,
                id_loja INTEGER NOT NULL REFERENCES dim_lojas(id) ON DELETE CASCADE,
                created_at TIMESTAMP DEFAULT NOW(),
                UNIQUE(id_usuario, id_loja)
            )
        """)
        cursor.execute("""
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM information_schema.columns
                    WHERE table_name = 'dim_usuarios' AND column_name = 'nome'
                ) THEN
                    ALTER TABLE dim_usuarios ADD COLUMN nome VARCHAR(100);
                END IF;
            END $$;
        """)
        conn.commit()
        cursor.close()
        conn.close()
    except Exception:
        pass


def _garantir_tabela_estoque(engine):
    """v3.6: cria dim_estoque para receber saldos do relatório Upseller."""
    try:
        conn = engine.raw_connection()
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dim_estoque (
                sku VARCHAR(120) PRIMARY KEY,
                quantidade INTEGER NOT NULL DEFAULT 0,
                data_atualizacao TIMESTAMP DEFAULT NOW(),
                arquivo_origem VARCHAR(255)
            )
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS ix_dim_estoque_data
            ON dim_estoque(data_atualizacao)
        """)
        conn.commit()
        cursor.close()
        conn.close()
    except Exception:
        pass


def _garantir_tabela_estoque_mensal(engine):
    """
    v3.7: fact_estoque_mensal — fechamento mensal de estoque valorizado.

    Nao substitui a dim_estoque: aquela guarda o saldo corrente do galpao e
    alimenta a Cobertura de Estoque, que precisa da posicao de hoje. Esta e
    a foto do dia 1o, por local, que ninguem mais sobrescreve.

    A chave e (data_referencia, local_estoque, sku) porque o mesmo SKU existe
    em varios locais ao mesmo tempo — foi exatamente o que impediu de usar a
    dim_estoque, que tem PK so no sku e faria um Full apagar o outro.

    custo_unitario fica congelado na linha: um mes fechado nao pode mudar de
    valor porque alguem editou um custo depois.
    """
    try:
        conn = engine.raw_connection()
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS fact_estoque_mensal (
                data_referencia      DATE NOT NULL,
                local_estoque        VARCHAR(60) NOT NULL,
                sku                  VARCHAR(120) NOT NULL,
                marketplace          VARCHAR(40),
                loja                 VARCHAR(80),
                qtd_disponivel       INTEGER NOT NULL DEFAULT 0,
                qtd_indisponivel     INTEGER NOT NULL DEFAULT 0,
                qtd_transito         INTEGER NOT NULL DEFAULT 0,
                transito_tipo        VARCHAR(20),
                motivos_indisponivel JSONB,
                motivos_transito     JSONB,
                custo_unitario       NUMERIC(12,2),
                valor_disponivel     NUMERIC(14,2) NOT NULL DEFAULT 0,
                valor_indisponivel   NUMERIC(14,2) NOT NULL DEFAULT 0,
                valor_transito       NUMERIC(14,2) NOT NULL DEFAULT 0,
                sku_cadastrado       BOOLEAN NOT NULL DEFAULT FALSE,
                arquivo_origem       VARCHAR(255),
                data_upload          TIMESTAMP DEFAULT NOW(),
                PRIMARY KEY (data_referencia, local_estoque, sku)
            )
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS ix_estoque_mensal_ref
            ON fact_estoque_mensal(data_referencia)
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS ix_estoque_mensal_loja
            ON fact_estoque_mensal(loja)
        """)
        conn.commit()
        cursor.close()
        conn.close()
    except Exception:
        pass


def _garantir_colunas_custos_extras(engine):
    """
    Acrescenta sku, codigo_anuncio e arquivo_origem a fact_custos_extras.

    A tabela foi criada para custo agregado com rateio, mas os relatorios de
    Full e de Ads trazem o custo ja identificado por anuncio. Sem essas
    colunas o sistema teria que jogar essa precisao fora e ratear.

    Quem tem anuncio preenche; quem nao tem (rateio por receita, por exemplo)
    deixa nulo. arquivo_origem permite reprocessar/excluir um upload inteiro,
    no mesmo padrao das demais tabelas de fato.
    """
    try:
        conn = engine.raw_connection()
        cursor = conn.cursor()
        cursor.execute("""
            ALTER TABLE fact_custos_extras
                ADD COLUMN IF NOT EXISTS sku VARCHAR(120),
                ADD COLUMN IF NOT EXISTS codigo_anuncio VARCHAR(60),
                ADD COLUMN IF NOT EXISTS arquivo_origem VARCHAR(255)
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS ix_custos_extras_anuncio
            ON fact_custos_extras(codigo_anuncio)
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS ix_custos_extras_periodo
            ON fact_custos_extras(tipo, loja, periodo_inicio)
        """)
        conn.commit()
        cursor.close()
        conn.close()
    except Exception:
        pass


def _garantir_coluna_visivel_painel(engine):
    """Adiciona visivel_no_painel a dim_lojas e inicializa defaults na primeira execução.
    AMZ-Innovare(CPF) começa oculta; todas as demais ficam visíveis."""
    try:
        conn = engine.raw_connection()
        cursor = conn.cursor()
        cursor.execute("ALTER TABLE dim_lojas ADD COLUMN IF NOT EXISTS visivel_no_painel BOOLEAN")
        # Idempotente: só toca linhas NULL (primeira execução, coluna recém-criada)
        cursor.execute("""
            UPDATE dim_lojas
            SET visivel_no_painel = CASE WHEN loja = 'AMZ-Innovare(CPF)' THEN FALSE ELSE TRUE END
            WHERE visivel_no_painel IS NULL
        """)
        conn.commit()
        cursor.close()
        conn.close()
    except Exception:
        pass


def _garantir_tabela_tiktok_skus(engine):
    """Garante existência de dim_tiktok_skus para mapeamento de SKUs TikTok."""
    try:
        conn = engine.raw_connection()
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dim_tiktok_skus (
                id_sku_tiktok     VARCHAR(50) PRIMARY KEY,
                nome_produto      TEXT,
                nome_sku_variante TEXT,
                sku_interno       VARCHAR(120),
                atualizado_em     TIMESTAMP DEFAULT NOW()
            )
        """)
        conn.commit()
        cursor.close()
        conn.close()
    except Exception:
        pass


if __name__ == "__main__":
    main()
