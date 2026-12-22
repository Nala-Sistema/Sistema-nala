"""C60 — meta herdada: mês sem meta usa a do último mês com meta (loja e anúncio).

Números fictícios (nada de meta real aqui: o repo é público).
"""
import os
import sys
import unittest
from datetime import date
from unittest import mock

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import performance_utils as pu  # noqa: E402
import sinais_dia as sd  # noqa: E402


class MesVigente(unittest.TestCase):
    def test_mes_com_meta_usa_a_propria(self):
        self.assertEqual(pu.mes_meta_vigente('2026-12', ['2026-10', '2026-11', '2026-12']),
                         '2026-12')

    def test_mes_sem_meta_herda_o_anterior(self):
        self.assertEqual(pu.mes_meta_vigente('2026-12', ['2026-10', '2026-11']), '2026-11')

    def test_herda_do_ultimo_com_meta_mesmo_com_buraco(self):
        # nov sem meta: dezembro herda de outubro, não fica sem meta
        self.assertEqual(pu.mes_meta_vigente('2026-12', ['2026-09', '2026-10']), '2026-10')

    def test_virada_de_ano(self):
        self.assertEqual(pu.mes_meta_vigente('2027-01', ['2026-11', '2026-12']), '2026-12')

    def test_nenhum_mes_anterior(self):
        # só há meta DEPOIS do mês pedido: não vale para trás
        self.assertIsNone(pu.mes_meta_vigente('2026-10', ['2026-11', '2026-12']))

    def test_loja_nova_sem_meta_nenhuma(self):
        self.assertIsNone(pu.mes_meta_vigente('2026-12', []))
        self.assertIsNone(pu.mes_meta_vigente('2026-12', [None, '']))


class Rotulos(unittest.TestCase):
    def test_rotulo_mes(self):
        self.assertEqual(pu.rotulo_mes('2026-11'), 'nov/2026')
        self.assertEqual(pu.rotulo_mes('2027-01'), 'jan/2027')

    def test_rotulo_herdada(self):
        self.assertEqual(pu.rotulo_meta_herdada('2026-11', '2026-12'),
                         'meta de nov/2026, herdada')
        self.assertEqual(pu.rotulo_meta_herdada('2026-12', '2026-12'), '')
        self.assertEqual(pu.rotulo_meta_herdada(None, '2026-12'), '')


def _linha_loja(ano_mes, meta, modelo='Linear'):
    return pd.DataFrame([{'loja_origem': 'LOJA-X', 'marketplace': 'MKT', 'ano_mes': ano_mes,
                          'meta_receita': meta, 'modelo_projecao': modelo}])


class MetaLoja(unittest.TestCase):
    def test_cadastrada_no_mes(self):
        with mock.patch.object(pu, '_raw_query', return_value=_linha_loja('2026-12', 1000)) as q:
            m = pu.buscar_meta_loja_vigente(object(), 'LOJA-X', '2026-12')
        self.assertEqual(m['meta_receita'], 1000)
        self.assertEqual(m['mes_origem'], '2026-12')
        self.assertFalse(m['herdada'])
        sql, params = q.call_args[0][1], q.call_args[0][2]
        self.assertIn('ano_mes <= %s', sql)
        self.assertIn('meta_receita > 0', sql)
        self.assertIn('ORDER BY ano_mes DESC LIMIT 1', sql)
        self.assertEqual(params, ('LOJA-X', '2026-12'))

    def test_herdada_diz_de_qual_mes_veio(self):
        with mock.patch.object(pu, '_raw_query',
                               return_value=_linha_loja('2026-11', 1200, 'Início Forte')):
            m = pu.buscar_meta_loja_vigente(object(), 'LOJA-X', '2026-12')
        self.assertEqual(m['meta_receita'], 1200)
        self.assertEqual(m['modelo_projecao'], 'Início Forte')
        self.assertEqual(m['mes_origem'], '2026-11')
        self.assertTrue(m['herdada'])

    def test_loja_nova_sem_meta(self):
        with mock.patch.object(pu, '_raw_query', return_value=pd.DataFrame()):
            self.assertIsNone(pu.buscar_meta_loja_vigente(object(), 'LOJA-NOVA', '2026-12'))

    def test_todas_as_lojas_usa_a_mesma_regra(self):
        sql = pu.SQL_METAS_LOJA_VIGENTES
        self.assertIn('DISTINCT ON (loja_origem)', sql)
        self.assertIn('ano_mes <= %s', sql)
        self.assertIn('meta_receita > 0', sql)
        self.assertIn('ano_mes AS mes_origem', sql)
        # sinais_dia repete a regra em SQL próprio: tem que ser a mesma
        for trecho in ('DISTINCT ON (loja_origem)', 'meta_receita > 0',
                       'ano_mes AS mes_origem', 'ORDER BY loja_origem, ano_mes DESC'):
            self.assertIn(trecho, sd.SQL_METAS)
        self.assertIn('ano_mes <= %(ano_mes)s', sd.SQL_METAS)


def _metas_anuncio(ano_mes, linhas):
    return pd.DataFrame([{'loja_origem': 'LOJA-X', 'marketplace': 'MKT', 'codigo_anuncio': c,
                          'logistica': None, 'ano_mes': ano_mes, 'meta_quantidade': q,
                          'observacao': 'obs', 'preco_medio_manual': pm}
                         for c, q, pm in linhas])


class MetaAnuncio(unittest.TestCase):
    def test_mes_com_meta_devolve_tudo_do_mes(self):
        df = _metas_anuncio('2026-12', [('A1', 10, 9.9), ('A2', 0, None)])
        with mock.patch.object(pu, '_raw_query', return_value=df) as q:
            out, origem = pu.buscar_metas_anuncio_vigentes(object(), 'LOJA-X', '2026-12')
        self.assertEqual(origem, '2026-12')
        self.assertEqual(len(out), 2)                       # como antes: todas as linhas
        self.assertEqual(out.iloc[0]['preco_medio_manual'], 9.9)
        sql = q.call_args[0][1]
        self.assertIn('MAX(ano_mes)', sql)
        self.assertIn('meta_quantidade > 0', sql)

    def test_mes_sem_meta_herda_e_limpa_preco_manual(self):
        df = _metas_anuncio('2026-10', [('A1', 10, 9.9), ('A2', 0, None), ('A3', 5, None)])
        with mock.patch.object(pu, '_raw_query', return_value=df):
            out, origem = pu.buscar_metas_anuncio_vigentes(object(), 'LOJA-X', '2026-12')
        self.assertEqual(origem, '2026-10')
        self.assertEqual(list(out['codigo_anuncio']), ['A1', 'A3'])   # só meta > 0
        self.assertTrue(out['preco_medio_manual'].isna().all())
        self.assertEqual(set(out['ano_mes']), {'2026-12'})

    def test_loja_nova_sem_meta_de_anuncio(self):
        with mock.patch.object(pu, '_raw_query', return_value=pd.DataFrame()):
            out, origem = pu.buscar_metas_anuncio_vigentes(object(), 'LOJA-NOVA', '2026-12')
        self.assertTrue(out.empty)
        self.assertIsNone(origem)


class Materializar(unittest.TestCase):
    def test_grava_a_heranca_no_mes(self):
        df = _metas_anuncio('2026-12', [('A1', 10, None)])
        with mock.patch.object(pu, 'buscar_metas_anuncio_vigentes', return_value=(df, '2026-11')), \
             mock.patch.object(pu, 'salvar_metas_anuncio_lote', return_value=1) as s:
            self.assertTrue(pu.materializar_metas_herdadas(object(), 'LOJA-X', 'MKT', '2026-12'))
        metas = s.call_args[0][1]
        self.assertEqual([(m['codigo_anuncio'], m['ano_mes'], m['meta_quantidade'])
                          for m in metas], [('A1', '2026-12', 10)])

    def test_mes_com_meta_propria_nao_grava(self):
        df = _metas_anuncio('2026-12', [('A1', 10, None)])
        with mock.patch.object(pu, 'buscar_metas_anuncio_vigentes', return_value=(df, '2026-12')), \
             mock.patch.object(pu, 'salvar_metas_anuncio_lote') as s:
            self.assertFalse(pu.materializar_metas_herdadas(object(), 'LOJA-X', 'MKT', '2026-12'))
        s.assert_not_called()

    def test_sem_meta_nenhuma_nao_grava(self):
        with mock.patch.object(pu, 'buscar_metas_anuncio_vigentes',
                               return_value=(pd.DataFrame(), None)), \
             mock.patch.object(pu, 'salvar_metas_anuncio_lote') as s:
            self.assertFalse(pu.materializar_metas_herdadas(object(), 'LOJA-X', 'MKT', '2026-12'))
        s.assert_not_called()


class SinaisDoDia(unittest.TestCase):
    HOJE = date(2026, 12, 11)  # ontem = 10/12

    def test_resumo_guarda_o_mes_de_origem(self):
        r = sd.resumo_lojas([], [('LOJA-X', 1000, '2026-11'), ('LOJA-Y', 500, '2026-12')],
                            ['LOJA-X', 'LOJA-Y', 'LOJA-Z'], self.HOJE)
        self.assertEqual(r['LOJA-X']['meta'], 1000)
        self.assertEqual(r['LOJA-X']['meta_mes'], '2026-11')
        self.assertEqual(r['LOJA-Y']['meta_mes'], '2026-12')
        self.assertIsNone(r['LOJA-Z']['meta'])                 # loja nova: sem meta
        self.assertEqual(sd._rotulo_meta(r['LOJA-X'], date(2026, 12, 10)),
                         'Meta do mês (meta de nov/2026, herdada)')
        self.assertEqual(sd._rotulo_meta(r['LOJA-Y'], date(2026, 12, 10)), 'Meta do mês')

    def test_resumo_aceita_linha_antiga_sem_origem(self):
        r = sd.resumo_lojas([], [('LOJA-X', 1000)], ['LOJA-X'], self.HOJE)
        self.assertEqual(r['LOJA-X']['meta'], 1000)
        self.assertIsNone(r['LOJA-X']['meta_mes'])
        self.assertEqual(sd._rotulo_meta(r['LOJA-X'], date(2026, 12, 10)), 'Meta do mês')


if __name__ == '__main__':
    unittest.main()
