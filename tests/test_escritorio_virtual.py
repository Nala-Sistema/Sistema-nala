"""
Testa a página Escritório (escritorio_virtual.py, F9 v2, 14/12/2026): filtro dos alarmes por
gerência/sala/loja/modo, escape do texto do banco, preferência pelo endereço, leitura só com
SELECT numa transação READ ONLY, permissão em todos os perfis e a página inteira rodando
(streamlit.testing) com uma foto falsa, em cada vista.

Rodar:  python -m pytest tests/test_escritorio_virtual.py
"""

import os
import sys
import unittest

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, RAIZ)

import escritorio_virtual as ev  # noqa: E402


def foto():
    al = lambda **k: dict(dict(id=1, vigia="margem", vigia_nome="Margem e preço", regra="margem_final",
                               cor="amarelo", loja="ML-LPT", sku="L-1", anuncio="MLB1", titulo="Pote",
                               em_jogo=100.0, dono="larissa", dono_nome="Larissa", status="aberto",
                               aberto_dia="2026-12-10", ultima_resposta=None, resumo=None), **k)
    return {
        "versao": 1, "dia": "2026-12-14", "gerado": "08:05",
        "kpis": {"abertos": 3, "em_jogo": 400, "cobrancas": 1, "ligados": 2, "sombra": 1},
        "lojas": ["ML-LPT", "Shopee-LPT"],
        "gerencias": [
            {"id": "comercial", "titulo": "Gerência Comercial", "desc": "defesa", "diretor": "Larissa (ML)",
             "leitura_dia": "segunda 09:30", "salas": ["anuncio"], "abertos": 1, "vermelhos": 1, "em_jogo": 200,
             "sombra": 1, "gerente": {"id": 376, "assunto": "Gerente Comercial", "dia": "2026-12-14",
                                       "linhas": ["linha com <b>tag</b> e R$ 5 e R$ 6"]}, "cron": []},
            {"id": "operacional", "titulo": "Gerência Operacional", "desc": "estoque", "diretor": "Patricia",
             "leitura_dia": None, "salas": ["dinheiro"], "abertos": 2, "vermelhos": 0, "em_jogo": 200,
             "sombra": 0, "gerente": None, "cron": []},
            {"id": "crescimento", "titulo": "Gerência Crescimento", "desc": "ataque", "diretor": "Thiago",
             "leitura_dia": None, "salas": ["mercado"], "abertos": 0, "vermelhos": 0, "em_jogo": 0,
             "sombra": 0, "gerente": None,
             "cron": [{"item": "C31", "titulo": "Ferramenta", "status": "falta", "gerencia": "crescimento",
                       "sala": None, "prazo": None}]},
        ],
        "salas": {
            "anuncio": {"nome": "Anúncio", "gerencia": "comercial",
                        "vigias": [{"vigia": "venda_caiu", "nome": "Venda caiu", "modo": "sombra", "rodou": True,
                                    "vermelho": 0, "amarelo": 1, "em_jogo": 50},
                                   {"vigia": "promo", "nome": "Promoção <x>", "modo": "ligado", "rodou": True,
                                    "vermelho": 1, "amarelo": 0, "em_jogo": 200}],
                        "alarmes": [al(id=2, vigia="promo", vigia_nome="Promoção", cor="vermelho", em_jogo=200.0,
                                       titulo="Escova <script>")],
                        "sombra": [al(id=None, vigia="venda_caiu", vigia_nome="Venda caiu", loja="Shopee-LPT",
                                      em_jogo=50.0, status="sombra", resumo="caiu 30%")],
                        "cron": []},
            "dinheiro": {"nome": "Dinheiro", "gerencia": "operacional", "vigias": [],
                         "alarmes": [al(), al(id=3, loja="Shopee-LPT", em_jogo=100.0)], "sombra": [], "cron": []},
            "mercado": {"nome": "Mercado", "gerencia": "crescimento", "vigias": [], "alarmes": [], "sombra": [],
                        "cron": []},
        },
        "diretoria": {"esperando": [{"item": "C37", "titulo": "André", "status": "esperando_thiago",
                                     "gerencia": "comercial", "sala": None, "prazo": None}],
                      "construcao": [{"item": "F9", "titulo": "Escritório", "status": "em_construcao",
                                      "gerencia": "base", "sala": None, "prazo": "2027-01-15"}],
                      "cobrancas": [{"id": 6, "dono": "patricia", "dono_nome": "Patricia", "titulo": "Kit",
                                     "loja": "Shopee-LPT", "sku": "K2", "em_jogo": 146.0}],
                      "cron_prontos": 50, "cron_total": 69},
        "agenda": [{"dia": "2026-12-14", "tarefas": [{"hora": "08:00", "quem": "Robô", "liga": True}]}],
        "_criado": "14/12 08:05",
    }


class TestPuro(unittest.TestCase):
    def test_alarmes_filtra_e_ordena(self):
        f = foto()
        todos = ev.alarmes(f)
        self.assertEqual(len(todos), 4)
        self.assertEqual(todos[0]["cor"], "vermelho")                 # vermelho primeiro
        self.assertEqual({a["modo"] for a in todos}, {"ligado", "sombra"})
        self.assertEqual(len(ev.alarmes(f, gerencia="operacional")), 2)
        self.assertEqual(len(ev.alarmes(f, loja="Shopee-LPT")), 2)
        self.assertEqual(len(ev.alarmes(f, modos=("ligado",))), 3)
        self.assertEqual([a["vigia"] for a in ev.alarmes(f, sala="anuncio", vigias=["venda_caiu"])], ["venda_caiu"])
        self.assertEqual(todos[0]["sala_nome"], "Anúncio")

    def test_resumo_conta_so_ligado_no_em_jogo(self):
        r = ev.resumo(ev.alarmes(foto()))
        self.assertEqual(r, {"abertos": 3, "vermelhos": 1, "em_jogo": 400.0, "sombra": 1})

    def test_esc_tira_html_e_cifrao(self):
        t = ev.esc('<img src=x onerror="a()"> R$ 5 e R$ 6\nlinha')
        self.assertNotIn("<", t)
        self.assertNotIn('"', t)
        self.assertNotIn("$", t)
        self.assertNotIn("\n", t)

    def test_chips_escapam_o_nome_e_marcam_sombra(self):
        h = ev.chips(foto()["salas"]["anuncio"]["vigias"])
        self.assertIn("Promoção &lt;x&gt;", h)
        self.assertIn("dashed", h)                                   # sombra = tracejada
        self.assertIn("Venda caiu · sombra", h)

    def test_tabela_tem_as_colunas_e_texto_puro(self):
        df = ev.tabela(ev.alarmes(foto()))
        self.assertIn("R$ em jogo", df.columns)
        self.assertIn("sombra (só mede)", set(df["Modo"]))
        self.assertIn("caiu 30%", set(df["Situação"]))

    def test_preferencia_so_aceita_o_que_existe(self):
        f = foto()
        self.assertEqual(ev.preferencia(f, {"ger": "comercial", "loja": "ML-LPT"}), ("comercial", "ML-LPT"))
        self.assertEqual(ev.preferencia(f, {"ger": "<x>", "loja": "Loja que não existe"}), ("empresa", None))
        self.assertEqual(ev.preferencia(f, {}), ("empresa", None))


class _Cur:
    def __init__(self, existe=True, linha=None):
        self.existe, self.linha, self.sql = existe, linha, []

    def execute(self, sql, args=None):
        self.sql.append(" ".join(sql.split()))

    def fetchone(self):
        if self.sql[-1].startswith("SELECT to_regclass"):
            return (self.existe,)
        return self.linha


class _Conn:
    def __init__(self, cur):
        self.cur, self.rollbacks, self.fechou = cur, 0, False

    def cursor(self):
        return self.cur

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.fechou = True


class _Engine:
    def __init__(self, conn):
        self.conn = conn

    def raw_connection(self):
        return self.conn


class TestBanco(unittest.TestCase):
    def test_le_so_com_select_em_transacao_read_only(self):
        from datetime import datetime
        c = _Conn(_Cur(linha=({"versao": 1, "dia": "2026-12-14"}, datetime(2026, 12, 14, 8, 5))))
        f, motivo = ev.ler_foto(_Engine(c))
        self.assertIsNone(motivo)
        self.assertEqual(f["_criado"], "14/12 08:05")
        self.assertEqual(c.cur.sql[0], "SET TRANSACTION READ ONLY")
        for s in c.cur.sql[1:]:
            self.assertTrue(s.startswith("SELECT"), s)
        self.assertEqual((c.rollbacks, c.fechou), (1, True))

    def test_sem_tabela_e_sem_foto(self):
        self.assertEqual(ev.ler_foto(_Engine(_Conn(_Cur(existe=False))))[1], "sem_tabela")
        self.assertEqual(ev.ler_foto(_Engine(_Conn(_Cur(linha=None))))[1], "sem_foto")

    def test_erro_do_banco_vira_aviso_e_fecha(self):
        class Quebra(_Cur):
            def execute(self, sql, args=None):
                raise PermissionError("sem schema")
        c = _Conn(Quebra())
        self.assertEqual(ev.ler_foto(_Engine(c)), (None, "PermissionError"))
        self.assertTrue(c.fechou)


class TestPermissao(unittest.TestCase):
    def test_todos_os_perfis_veem_o_escritorio_so_leitura(self):
        import permissoes as p
        self.assertIn("escritorio", p.MODULOS)
        self.assertEqual(p.MENU_MODULOS["🏢 Escritório"], "escritorio")
        for perfil, mods in p.PERMISSOES.items():
            self.assertEqual(mods.get("escritorio"), "leitura", perfil)


SCRIPT = """
import sys
sys.path.insert(0, {raiz!r})
sys.path.insert(0, {testes!r})
import streamlit as st
import escritorio_virtual as ev
from test_escritorio_virtual import foto
ev._foto_cache = lambda _e: (foto(), None)
for k, v in {estado!r}.items():
    st.session_state.setdefault(k, v)
ev.render(None)
"""


class TestTela(unittest.TestCase):
    def _rodar(self, **estado):
        from streamlit.testing.v1 import AppTest
        at = AppTest.from_string(SCRIPT.format(raiz=RAIZ, testes=os.path.join(RAIZ, "tests"), estado=estado))
        at.run(timeout=30)
        self.assertFalse(at.exception, [e.value for e in at.exception])
        return at

    def test_cada_vista_roda_sem_erro(self):
        for v in ev.VISTAS:
            with self.subTest(vista=v):
                at = self._rodar(esc_vista=v, esc_loja=ev.TODAS, esc_sala=None)
                self.assertTrue(at.title and "Escritório" in at.title[0].value)

    def test_sala_aberta_mostra_a_lista_e_filtra_loja(self):
        at = self._rodar(esc_vista="comercial", esc_loja="Shopee-LPT", esc_sala="anuncio")
        self.assertEqual(len(at.dataframe), 1)
        self.assertEqual(list(at.dataframe[0].value["Loja"]), ["Shopee-LPT"])

    def test_botao_abre_a_gerencia(self):
        at = self._rodar()
        at.button(key="abrir_comercial").click().run(timeout=30)
        self.assertEqual(at.session_state["esc_vista"], "comercial")
        at.button(key="sala_anuncio").click().run(timeout=30)
        self.assertEqual(at.session_state["esc_sala"], "anuncio")
        self.assertEqual(len(at.dataframe), 1)

    def test_sem_foto_avisa(self):
        from streamlit.testing.v1 import AppTest
        s = SCRIPT.replace("(foto(), None)", "(None, 'sem_tabela')")
        at = AppTest.from_string(s.format(raiz=RAIZ, testes=os.path.join(RAIZ, "tests"), estado={}))
        at.run(timeout=30)
        self.assertFalse(at.exception)
        self.assertIn("SQL", at.info[0].value)


if __name__ == "__main__":
    unittest.main()
