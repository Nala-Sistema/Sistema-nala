"""
MÓDULO: Escritório virtual (F9 v2, 14/12/2026)
==============================================
A empresa inteira numa tela: as 3 gerências (Comercial, Operacional, Crescimento) e a
Diretoria, cada sala com os seus vigias (ligado x em sombra) e a lista completa de
alarmes com filtro por loja. Funciona no PC e no celular (colunas empilham).

De onde vem o dado: a "foto" do dia em agentes.escritorio_foto, gravada pelo robô das
08:00 (escritorio.py --gravar, repositório Nala-Analises). A regra de sala, o filtro do
assunto confidencial e as contas ficam lá, numa fonte só; esta página só LÊ a última foto
(SELECT numa transação READ ONLY) e não grava nada.

Preferência de tela: a gerência e a loja escolhidas vão para o endereço da página
(?tela=escritorio&ger=comercial&loja=ML-LPT). Salvar o link nos favoritos = abrir sempre
ali. Nada é gravado no banco.
"""

import html
import json

import pandas as pd
import streamlit as st

VISTAS = {            # chave -> rótulo do seletor
    "empresa": "🏢 Empresa",
    "diretoria": "🧭 Diretoria",
    "comercial": "🛡️ Comercial",
    "operacional": "📦 Operacional",
    "crescimento": "🚀 Crescimento",
    "todos": "📋 Todos os alarmes",
}
GERENCIAS = ("comercial", "operacional", "crescimento")
TODAS = "Todas as lojas"
STATUS_TXT = {"esperando_thiago": "esperando o Thiago", "em_construcao": "em construção",
              "falta": "falta", "pausado": "pausado"}


# ----------------------------------------------------------------------------
# puro (testado em tests/test_escritorio_virtual.py)
# ----------------------------------------------------------------------------
def esc(t):
    """Texto do banco dentro de HTML: escapa tag/aspas e o $ (o st.markdown faz fórmula com $...$)."""
    return html.escape(" ".join(str(t if t is not None else "").split()), quote=True).replace("$", "&#36;")


def brl(v):
    return "R$ " + f"{float(v or 0):,.0f}".replace(",", ".")


def alarmes(foto, gerencia=None, sala=None, loja=None, modos=("ligado", "sombra"), vigias=None):
    """Lista plana de alarmes da foto (abertos = 'ligado', da sombra = 'sombra'), com a sala e a
    gerência de cada um, já filtrada. Ordem: vermelho primeiro, depois o maior R$ em jogo."""
    out = []
    for sid, s in (foto.get("salas") or {}).items():
        if sala and sid != sala:
            continue
        if gerencia and s.get("gerencia") != gerencia:
            continue
        for chave, modo in (("alarmes", "ligado"), ("sombra", "sombra")):
            if modo not in modos:
                continue
            for a in s.get(chave) or []:
                if loja and a.get("loja") != loja:
                    continue
                if vigias and a.get("vigia") not in vigias:
                    continue
                out.append(dict(a, modo=modo, sala_id=sid, sala_nome=s.get("nome"), gerencia=s.get("gerencia")))
    out.sort(key=lambda a: (a.get("cor") != "vermelho", -float(a.get("em_jogo") or 0)))
    return out


def resumo(lista):
    lig = [a for a in lista if a["modo"] == "ligado"]
    return {"abertos": len(lig), "vermelhos": sum(a.get("cor") == "vermelho" for a in lig),
            "em_jogo": round(sum(float(a.get("em_jogo") or 0) for a in lig), 2),
            "sombra": sum(a["modo"] == "sombra" for a in lista)}


def tabela(lista):
    """DataFrame da lista de alarmes para st.dataframe (texto puro, nada de HTML)."""
    linhas = [{
        "": "🔴" if a.get("cor") == "vermelho" else "🟡",
        "Vigia": a.get("vigia_nome") or a.get("vigia"),
        "Modo": "ligado" if a["modo"] == "ligado" else "sombra (só mede)",
        "Loja": a.get("loja"), "SKU": a.get("sku"), "Anúncio": a.get("anuncio"),
        "Produto": a.get("titulo"), "R$ em jogo": float(a.get("em_jogo") or 0),
        "Dona": a.get("dono_nome") or a.get("dono"),
        "Sala": a.get("sala_nome"),
        "Desde": a.get("aberto_dia") or "",
        "Situação": (a.get("ultima_resposta") or a.get("status") or "") if a["modo"] == "ligado"
                    else (a.get("resumo") or ""),
    } for a in lista]
    return pd.DataFrame(linhas, columns=["", "Vigia", "Modo", "Loja", "SKU", "Anúncio", "Produto", "R$ em jogo",
                                         "Dona", "Sala", "Desde", "Situação"])


def chips(vigias):
    """Etiquetas dos vigias de uma sala. Borda contínua = ligado; tracejada = sombra."""
    partes = []
    for v in vigias or []:
        n = int(v.get("vermelho") or 0) + int(v.get("amarelo") or 0)
        cor = "#d64545" if v.get("vermelho") else "#e0a400" if v.get("amarelo") else (
            "#3aa76d" if v.get("modo") == "ligado" else "#b5bbc8")
        borda = "1px solid #3aa76d" if v.get("modo") == "ligado" else "1px dashed #9aa1b1"
        rot = esc(v.get("nome")) + ("" if v.get("modo") == "ligado" else " · sombra")
        partes.append(
            f'<span style="display:inline-block;border:{borda};border-radius:12px;padding:2px 9px;'
            f'margin:2px 4px 2px 0;font-size:12px;white-space:nowrap">'
            f'<span style="display:inline-block;width:8px;height:8px;border-radius:50%;background:{cor};'
            f'margin-right:5px"></span>{rot}{f" <b>{n}</b>" if n else ""}</span>')
    return '<div style="line-height:1.9">' + "".join(partes) + "</div>" if partes else ""


def preferencia(foto, params):
    """(vista, loja) a partir do endereço (?ger=...&loja=...), só com valores que existem na foto."""
    ger = (params.get("ger") or "").lower()
    vista = ger if ger in VISTAS else "empresa"
    loja = params.get("loja")
    return vista, (loja if loja in (foto.get("lojas") or []) else None)


# ----------------------------------------------------------------------------
# banco (só leitura)
# ----------------------------------------------------------------------------
SQL_FOTO = """SELECT foto, (criado_em AT TIME ZONE 'America/Sao_Paulo') AS criado
                FROM agentes.escritorio_foto ORDER BY id DESC LIMIT 1"""


def ler_foto(engine):
    """Última foto, ou (None, motivo). Transação READ ONLY: esta página nunca grava."""
    conn = engine.raw_connection()
    try:
        cur = conn.cursor()
        cur.execute("SET TRANSACTION READ ONLY")
        cur.execute("SELECT to_regclass('agentes.escritorio_foto') IS NOT NULL")
        if not cur.fetchone()[0]:
            return None, "sem_tabela"
        cur.execute(SQL_FOTO)
        r = cur.fetchone()
        if not r:
            return None, "sem_foto"
        foto = r[0] if isinstance(r[0], dict) else json.loads(r[0])
        foto["_criado"] = r[1].strftime("%d/%m %H:%M") if r[1] else ""
        return foto, None
    except Exception as e:  # sem permissão no schema agentes etc.: a página avisa, o app segue
        return None, type(e).__name__
    finally:
        try:
            conn.rollback()
        finally:
            conn.close()


@st.cache_data(ttl=300, show_spinner=False)
def _foto_cache(_engine):
    return ler_foto(_engine)


# ----------------------------------------------------------------------------
# tela
# ----------------------------------------------------------------------------
def _ir(vista, sala=None):
    st.session_state["esc_vista"] = vista
    st.session_state["esc_sala"] = sala


def _metricas(r, cobrancas=None):
    c = st.columns(4)
    c[0].metric("Alarmes abertos", r["abertos"], help="Vigias ligados: abre alarme e o supervisor cobra.")
    c[1].metric("🔴 Vermelhos", r["vermelhos"])
    c[2].metric("R$ em jogo", brl(r["em_jogo"]), help="Soma do R$ em jogo de cada alarme aberto.")
    if cobrancas is None:
        c[3].metric("Em sombra hoje", r["sombra"], help="O que os vigias em teste TERIAM alarmado hoje. Ninguém é avisado.")
    else:
        c[3].metric("Cobranças hoje", cobrancas)


def _card_gerencia(foto, g, loja):
    ger = next((x for x in foto["gerencias"] if x["id"] == g), None)
    if not ger:
        return
    lista = alarmes(foto, gerencia=g, loja=loja)
    r = resumo(lista)
    with st.container(border=True):
        st.markdown(f"### {VISTAS[g]}")
        st.caption(f"{ger.get('desc', '')} · quem decide: {ger.get('diretor', '—')}")
        st.markdown(f"**{r['abertos']}** alarme(s) aberto(s) · 🔴 {r['vermelhos']} · **{brl(r['em_jogo'])}** "
                    f"em jogo · {r['sombra']} em sombra".replace("$", "\\$"))
        top = [a for a in lista if a["modo"] == "ligado"][:3]
        if top:
            st.markdown("".join(
                f'<div style="font-size:13px;padding:2px 0">{"🔴" if a.get("cor") == "vermelho" else "🟡"} '
                f'{esc((a.get("titulo") or "")[:55])} <span style="color:#7a8193">· {esc(a.get("loja"))} · '
                f'{esc(brl(a.get("em_jogo")))} · {esc(a.get("dono_nome"))}</span></div>' for a in top),
                unsafe_allow_html=True)
        st.button("Abrir a gerência", key=f"abrir_{g}", on_click=_ir, args=(g,), width="stretch")


def _card_diretoria(foto):
    d = foto.get("diretoria") or {}
    with st.container(border=True):
        st.markdown(f"### {VISTAS['diretoria']}")
        st.caption(f"Cronograma: {d.get('cron_prontos', 0)} de {d.get('cron_total', 0)} itens prontos")
        st.markdown(f"**{len(d.get('esperando') or [])}** na construção do sistema esperando o Thiago · "
                    f"**{len(d.get('construcao') or [])}** em construção · "
                    f"**{len(d.get('cobrancas') or [])}** cobrança(s) do supervisor hoje")
        st.button("Abrir a diretoria", key="abrir_diretoria", on_click=_ir, args=("diretoria",),
                  width="stretch")


def _vista_empresa(foto, loja):
    lista = alarmes(foto, loja=loja)
    r = resumo(lista)
    k = foto.get("kpis") or {}
    if not loja and k.get("em_jogo") is not None:   # sem filtro: o total oficial (o mesmo anúncio não conta 2x)
        r["em_jogo"] = float(k["em_jogo"])
    _metricas(r)
    st.caption(f"Vigias: {k.get('ligados', 0)} ligados · {k.get('sombra', 0)} em sombra (só medem, ninguém é avisado).")
    a, b = st.columns(2)
    with a:
        _card_diretoria(foto)
        _card_gerencia(foto, "operacional", loja)
    with b:
        _card_gerencia(foto, "comercial", loja)
        _card_gerencia(foto, "crescimento", loja)


def _lista_completa(lista, chave):
    if not lista:
        st.info("Nenhum alarme com esse filtro.")
        return
    st.dataframe(tabela(lista), hide_index=True, width="stretch", key=chave,
                 column_config={"R$ em jogo": st.column_config.NumberColumn(format="R$ %.0f"),
                                "Produto": st.column_config.TextColumn(width="large"),
                                "Situação": st.column_config.TextColumn(width="large")})


def _detalhe_sala(foto, sid, loja):
    s = foto["salas"][sid]
    st.button("← voltar para a gerência", key="voltar_sala", on_click=_ir, args=(s["gerencia"],))
    st.subheader(f"Sala {s['nome']}")
    st.markdown(chips(s.get("vigias")), unsafe_allow_html=True)
    nomes = {v["vigia"]: v["nome"] for v in s.get("vigias") or []}
    c1, c2 = st.columns([2, 1])
    with c1:
        escolhidos = st.multiselect("Vigias", list(nomes), format_func=lambda v: nomes.get(v, v),
                                    key=f"vig_{sid}", placeholder="todos")
    with c2:
        somb = st.toggle("Mostrar o que está em sombra", value=True, key=f"somb_{sid}")
    lista = alarmes(foto, sala=sid, loja=loja, vigias=escolhidos or None,
                    modos=("ligado", "sombra") if somb else ("ligado",))
    _metricas(resumo(lista))
    _lista_completa(lista, f"tab_{sid}")
    for c in s.get("cron") or []:
        st.caption(f"Cronograma {c['item']} · {c['titulo']} · {STATUS_TXT.get(c['status'], c['status'])}")


def _vista_gerencia(foto, g, loja):
    sid = st.session_state.get("esc_sala")
    if sid and foto["salas"].get(sid, {}).get("gerencia") == g:
        _detalhe_sala(foto, sid, loja)
        return
    ger = next(x for x in foto["gerencias"] if x["id"] == g)
    st.caption(f"{ger.get('desc', '')} · quem decide: {ger.get('diretor', '—')}"
               + (f" · leitura semanal de IA: {ger['leitura_dia']}" if ger.get("leitura_dia") else ""))
    _metricas(resumo(alarmes(foto, gerencia=g, loja=loja)))
    gp = ger.get("gerente")
    if gp:
        with st.expander(f"Último relatório do gerente: {gp['assunto']} (mural #{gp['id']})"):
            for l in gp.get("linhas") or []:
                st.markdown(f"- {esc(l)}", unsafe_allow_html=True)
    cols = st.columns(2)
    for i, sid in enumerate(ger["salas"]):
        s = foto["salas"][sid]
        r = resumo(alarmes(foto, sala=sid, loja=loja))
        with cols[i % 2]:
            with st.container(border=True):
                st.markdown(f"#### {s['nome']}")
                st.markdown(f"{r['abertos']} aberto(s) · 🔴 {r['vermelhos']} · {brl(r['em_jogo'])} · "
                            f"{r['sombra']} em sombra".replace("$", "\\$"))
                st.markdown(chips(s.get("vigias")) or "<span style='color:#7a8193'>sem vigia ainda</span>",
                            unsafe_allow_html=True)
                st.button("Ver os alarmes da sala", key=f"sala_{sid}", on_click=_ir, args=(g, sid),
                          width="stretch")
    for c in ger.get("cron") or []:
        st.caption(f"Cronograma {c['item']} · {c['titulo']} · {STATUS_TXT.get(c['status'], c['status'])}")


def _vista_diretoria(foto):
    d = foto.get("diretoria") or {}
    a, b = st.columns(2)
    with a:
        with st.container(border=True):
            st.markdown("#### Construção do sistema: esperando o Thiago")
            for c in d.get("esperando") or []:
                st.markdown(f"- **{esc(c['item'])}** {esc(c['titulo'])}", unsafe_allow_html=True)
            if not d.get("esperando"):
                st.caption("Nada esperando.")
    with b:
        with st.container(border=True):
            st.markdown("#### Em construção")
            for c in d.get("construcao") or []:
                prazo = f" · prazo {c['prazo'][8:10]}/{c['prazo'][5:7]}" if c.get("prazo") else ""
                st.markdown(f"- **{esc(c['item'])}** {esc(c['titulo'])}{prazo}", unsafe_allow_html=True)
            st.caption(f"Cronograma: {d.get('cron_prontos', 0)} de {d.get('cron_total', 0)} itens prontos.")
    with st.container(border=True):
        st.markdown("#### Supervisor cobrou hoje")
        cob = d.get("cobrancas") or []
        if cob:
            st.dataframe(pd.DataFrame([{"#": c["id"], "Quem": c.get("dono_nome"), "Produto": c.get("titulo"),
                                        "Loja": c.get("loja"), "SKU": c.get("sku"),
                                        "R$ em jogo": float(c.get("em_jogo") or 0)} for c in cob]),
                         hide_index=True, width="stretch",
                         column_config={"R$ em jogo": st.column_config.NumberColumn(format="R$ %.0f")})
        else:
            st.caption("Nenhuma cobrança hoje.")
    with st.expander("Agenda da semana"):
        for dia in foto.get("agenda") or []:
            its = " · ".join(f"{t['hora']} {t['quem']}" + ("" if t.get("liga") else " (desligada)")
                             for t in dia.get("tarefas") or [])
            st.markdown(f"**{dia['dia'][8:10]}/{dia['dia'][5:7]}** — {esc(its) or '—'}", unsafe_allow_html=True)


def _vista_todos(foto, loja):
    c1, c2, c3 = st.columns(3)
    with c1:
        g = st.selectbox("Gerência", ["todas", *GERENCIAS], key="todos_ger",
                         format_func=lambda x: "Todas" if x == "todas" else VISTAS[x])
    salas = {sid: s["nome"] for sid, s in foto["salas"].items() if g == "todas" or s["gerencia"] == g}
    with c2:
        sid = st.selectbox("Sala", ["todas", *salas], key="todos_sala",
                           format_func=lambda x: "Todas" if x == "todas" else salas[x])
    with c3:
        modo = st.selectbox("Vigias", ["ligado", "sombra", "os dois"], key="todos_modo",
                            format_func=lambda x: {"ligado": "Só ligados (alarme aberto)",
                                                   "sombra": "Só em sombra", "os dois": "Os dois"}[x])
    lista = alarmes(foto, gerencia=None if g == "todas" else g, sala=None if sid == "todas" else sid, loja=loja,
                    modos=("ligado", "sombra") if modo == "os dois" else (modo,))
    _metricas(resumo(lista))
    _lista_completa(lista, "tab_todos")


def render(engine):
    st.title("🏢 Escritório Nala")
    foto, motivo = _foto_cache(engine)
    if foto is None:
        if motivo == "sem_tabela":
            st.info("A foto do escritório ainda não existe no banco: falta rodar o SQL sql/escritorio_foto.sql.")
        elif motivo == "sem_foto":
            st.info("A tabela existe, mas o robô ainda não gravou nenhuma foto. A primeira sai às 08:00.")
        else:
            st.warning(f"Não consegui ler a foto do escritório ({motivo}).")
        return

    params = st.query_params
    if "esc_vista" not in st.session_state:          # 1ª vez: a preferência do endereço
        v, l = preferencia(foto, params)
        st.session_state["esc_vista"], st.session_state["esc_loja"] = v, (l or TODAS)
        st.session_state["esc_sala"] = None

    st.caption(f"Foto de {foto.get('_criado') or foto.get('dia')} (robô das 08:00). "
               "Vigia **ligado** abre alarme e o supervisor cobra; **em sombra** só mede, ninguém é avisado.")

    c1, c2 = st.columns([3, 1])
    with c1:
        st.radio("Ver", list(VISTAS), key="esc_vista", horizontal=True, format_func=VISTAS.get,
                 label_visibility="collapsed", on_change=lambda: st.session_state.update(esc_sala=None))
    with c2:
        st.selectbox("Loja", [TODAS, *(foto.get("lojas") or [])], key="esc_loja", label_visibility="collapsed")
    vista = st.session_state["esc_vista"]
    loja = None if st.session_state["esc_loja"] == TODAS else st.session_state["esc_loja"]

    if vista == "empresa":
        _vista_empresa(foto, loja)
    elif vista == "diretoria":
        _vista_diretoria(foto)
    elif vista in GERENCIAS:
        _vista_gerencia(foto, vista, loja)
    else:
        _vista_todos(foto, loja)

    st.divider()
    if st.button("⭐ Abrir sempre nesta tela", help="Guarda a gerência e a loja no endereço da página. "
                 "Salve o link nos favoritos (no celular: 'Adicionar à tela inicial')."):
        params.clear()
        params["tela"] = "escritorio"
        if vista != "empresa":
            params["ger"] = vista
        if loja:
            params["loja"] = loja
        st.success("Pronto. Agora salve este endereço nos favoritos: ele abre direto aqui.")
