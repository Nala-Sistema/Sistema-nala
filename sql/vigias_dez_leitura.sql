-- =============================================================================
-- BASE VIGIAS (11/12/2026) — LEITURA DOS VIGIAS NOVOS PELO ROBÔ agentes_vigia
-- (frente [BASE VIGIAS], mural #179/#178/#177/#254/#170; Thiago aprovou
--  construir em 11/12/2026, mural #261)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\vigias_dez_leitura.sql
--          (vem na branch feat/vigias-sql; na worktree:
--           C:\Users\thiag\Sistema-nala-vigias\sql\vigias_dez_leitura.sql)
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez (o bloco DO $$
--             tem ';' dentro). A última linha mostra "ok = 6 de 6".
-- QUANDO: fora da janela dos coletores (04:00 a 06:30, Brasília). ANTES do
--         merge do Nala-Analises (feat/vigias-dez): sem este SQL os vigias
--         novos falham no robô (o de margem segue na leitura antiga).
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\vigias_dez_leitura_DESFAZER.sql
--
-- O QUE FAZ
--   Só GRANT SELECT por COLUNA para o robô dos vigias (agentes_vigia), nas
--   colunas que cada vigia lê. Nenhuma tabela, visão ou dado novo. Nenhuma
--   escrita nova. Nenhuma coluna com dado de comprador.
--     1. vigia_full.py (E1 Full acabando): fact_estoque_diario (foto do Full e
--        do galpão) e a logística da venda (FULL/FBA) em fact_vendas_snapshot.
--     2. vigia_promo.py (A1/A2): fact_preco_anuncio (foto diária de preço) e
--        dim_tags_anuncio (curva A).
--     3. vigia_saldo_ads.py (T9): fact_ads_diario_loja (gasto do dia e o saldo
--        da carteira de ads, que fica em detalhe->>'saldo_carteira_na_coleta').
--     4. vigia_margem.py (consertos #254 e #170) e vigia_promo.py:
--        desconto_parceiro e numero_pedido em fact_vendas_snapshot, e o anúncio
--        do pedido (id_anuncio_plataforma) em fact_pedidos_itens_marketplace.
--   Conferência no fim: desvio => ERRO => nada fica gravado.
--
-- TAMANHO: só permissões. Instantâneo.
-- É SEGURO RODAR DE NOVO (GRANT repetido não muda nada).
-- =============================================================================

BEGIN;

SET LOCAL lock_timeout = '5s';

-- 0. Pré-condições
DO $$
DECLARE
    t TEXT;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentes_vigia') THEN
        RAISE EXCEPTION 'papel agentes_vigia não existe. Nada foi aplicado.';
    END IF;
    FOREACH t IN ARRAY ARRAY['public.fact_estoque_diario', 'public.fact_vendas_snapshot',
                             'public.fact_pedidos_itens_marketplace', 'public.fact_preco_anuncio',
                             'public.dim_tags_anuncio', 'public.fact_ads_diario_loja'] LOOP
        IF to_regclass(t) IS NULL THEN
            RAISE EXCEPTION 'tabela % não existe. Nada foi aplicado.', t;
        END IF;
    END LOOP;
END
$$;

-- 1. E1 Full acabando
GRANT SELECT (marketplace, loja, estoque_id, data, full_disponivel, full_em_transferencia,
              galpao_disponivel)
    ON public.fact_estoque_diario TO agentes_vigia;

-- 1+4. fact_vendas_snapshot: o robô já lê marketplace_origem, loja_origem,
--      data_venda, sku, codigo_anuncio, quantidade, valor_venda_efetivo,
--      custo_total, comissao, frete, margem_total. Entram 3 colunas:
GRANT SELECT (logistica, numero_pedido, desconto_parceiro)
    ON public.fact_vendas_snapshot TO agentes_vigia;

-- 2. A1/A2 promoção
GRANT SELECT (marketplace, loja, anuncio_id, variacao_id, data, capturado_em, sku,
              preco_cheio, preco_final, promo_tipo, promo_fim, todas_promocoes)
    ON public.fact_preco_anuncio TO agentes_vigia;
GRANT SELECT (marketplace, codigo_anuncio, sku, tag_curva)
    ON public.dim_tags_anuncio TO agentes_vigia;

-- 3. T9 saldo de ads Shopee
GRANT SELECT (marketplace, loja, data, gasto_ads, receita_ads, detalhe, data_importacao)
    ON public.fact_ads_diario_loja TO agentes_vigia;

-- 4. anúncio da venda Shopee (pedido -> item_id)
GRANT SELECT (marketplace, loja, numero_pedido, sku, id_anuncio_plataforma, data_venda)
    ON public.fact_pedidos_itens_marketplace TO agentes_vigia;

-- 5. Conferência
DO $$
DECLARE
    r RECORD;
    t TEXT;
    p TEXT;
BEGIN
    -- 5a. cada coluna nova é legível pelo robô
    FOR r IN SELECT * FROM (VALUES
        ('public.fact_estoque_diario', 'full_em_transferencia'),
        ('public.fact_estoque_diario', 'galpao_disponivel'),
        ('public.fact_vendas_snapshot', 'logistica'),
        ('public.fact_vendas_snapshot', 'desconto_parceiro'),
        ('public.fact_vendas_snapshot', 'numero_pedido'),
        ('public.fact_preco_anuncio', 'todas_promocoes'),
        ('public.dim_tags_anuncio', 'tag_curva'),
        ('public.fact_ads_diario_loja', 'detalhe'),
        ('public.fact_ads_diario_loja', 'data_importacao'),
        ('public.fact_pedidos_itens_marketplace', 'id_anuncio_plataforma')) v(tab, col)
    LOOP
        IF NOT has_column_privilege('agentes_vigia', r.tab, r.col, 'SELECT') THEN
            RAISE EXCEPTION 'agentes_vigia não lê %.%. Nada foi gravado.', r.tab, r.col;
        END IF;
    END LOOP;

    -- 5b. o robô continua SEM escrita nessas tabelas
    FOREACH t IN ARRAY ARRAY['public.fact_estoque_diario', 'public.fact_vendas_snapshot',
                             'public.fact_pedidos_itens_marketplace', 'public.fact_preco_anuncio',
                             'public.dim_tags_anuncio', 'public.fact_ads_diario_loja'] LOOP
        FOREACH p IN ARRAY ARRAY['INSERT', 'UPDATE', 'DELETE', 'TRUNCATE'] LOOP
            IF has_table_privilege('agentes_vigia', t, p) THEN
                RAISE EXCEPTION 'agentes_vigia tem % em %. Nada foi gravado.', p, t;
            END IF;
        END LOOP;
        IF has_table_privilege('public', t, 'SELECT') THEN
            RAISE EXCEPTION 'PUBLIC lê %. Nada foi gravado.', t;
        END IF;
    END LOOP;

    -- 5c. nenhuma coluna de fora da lista em fact_pedidos_itens_marketplace
    --     (ex.: valores do pedido) ficou legível pelo robô
    IF has_column_privilege('agentes_vigia', 'public.fact_pedidos_itens_marketplace', 'valor_liquido', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.fact_pedidos_itens_marketplace', 'titulo', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia lê coluna a mais em fact_pedidos_itens_marketplace. Nada foi gravado.';
    END IF;
END
$$;

COMMIT;

-- 6. Prova (só leitura): 6 de 6 tabelas com a leitura nova
SELECT count(*) FILTER (WHERE ok) || ' de ' || count(*) AS ok
  FROM (VALUES
    (has_column_privilege('agentes_vigia', 'public.fact_estoque_diario', 'full_disponivel', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.fact_vendas_snapshot', 'desconto_parceiro', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.fact_pedidos_itens_marketplace', 'id_anuncio_plataforma', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.fact_preco_anuncio', 'preco_final', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.dim_tags_anuncio', 'tag_curva', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.fact_ads_diario_loja', 'gasto_ads', 'SELECT'))
  ) v(ok);
