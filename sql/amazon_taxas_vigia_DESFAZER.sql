-- =============================================================================
-- DESFAZER da TAXA REAL POR ITEM + LEITURA DO VIGIA "CANAL TROCADO"
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\amazon_taxas_vigia_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- SÓ SE O MESTRE PEDIR.
--
-- ATENÇÃO: APAGA a taxa real gravada nos itens (a Amazon devolve de novo pela
-- API de Finanças, até 180 dias para trás).
-- ANTES: tirar o passo do vigia canal Amazon do vigia_diario.yml
-- (Nala-Analises) e voltar o coletor para a versão sem taxa real (ou rodar
-- com dias_taxas=0). Se não fizer, nada quebra no painel: o coletor só falha
-- na tarefa taxas_reais_amazon e o vigia falha com "relation does not exist".
-- Não mexe no que a fase 1 deu ao coletor_vendas.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

DROP VIEW IF EXISTS agentes.vw_amazon_itens_canal;

REVOKE SELECT (loja, numero_pedido, item_id, data_venda, comprado_em, status_pedido,
               canal, sku_amz, asin, titulo, quantidade, preco_item, coletado_em)
    ON public.fact_pedidos_itens_amazon FROM agentes_vigia;
REVOKE SELECT ON public.fact_pedidos_itens_amazon FROM agentes_leitura;
REVOKE SELECT (id, marketplace, asin, sku, logistica, ativo)
    ON public.dim_config_marketplace FROM agentes_vigia;
REVOKE SELECT (status, preco_a_ser_considerado)
    ON public.dim_produtos FROM agentes_vigia;          -- sku e nome já eram dele antes
REVOKE SELECT (sku, preco_compra, embalagem, mdo, custo_ads)
    ON public.dim_produtos_custos FROM agentes_vigia;
REVOKE SELECT (sku_errado, sku_correto)
    ON public.dim_sku_mapeamento FROM agentes_vigia;

ALTER TABLE public.fact_pedidos_itens_amazon
    DROP CONSTRAINT IF EXISTS ck_pedidos_itens_amazon_taxa_origem,
    DROP COLUMN IF EXISTS taxa_comissao,       -- leva os GRANTs de coluna junto
    DROP COLUMN IF EXISTS taxa_fba,
    DROP COLUMN IF EXISTS taxa_outras,
    DROP COLUMN IF EXISTS taxa_envio,
    DROP COLUMN IF EXISTS taxa_origem,
    DROP COLUMN IF EXISTS taxa_postada_em;

DO $$
BEGIN
    IF to_regclass('agentes.vw_amazon_itens_canal') IS NOT NULL THEN
        RAISE EXCEPTION 'a visão continua lá. Nada foi desfeito.';
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = 'fact_pedidos_itens_amazon'
                  AND column_name LIKE 'taxa\_%') THEN
        RAISE EXCEPTION 'sobrou coluna de taxa na tabela bruta. Nada foi desfeito.';
    END IF;
    IF has_column_privilege('agentes_vigia', 'public.fact_pedidos_itens_amazon', 'loja', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.dim_config_marketplace', 'asin', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.dim_produtos_custos', 'preco_compra', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.dim_sku_mapeamento', 'sku_errado', 'SELECT')
       OR has_table_privilege('agentes_leitura', 'public.fact_pedidos_itens_amazon', 'SELECT') THEN
        RAISE EXCEPTION 'sobrou leitura do vigia/leitura nas tabelas. Nada foi desfeito.';
    END IF;
    IF NOT has_column_privilege('agentes_vigia', 'public.dim_produtos', 'nome', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia perdeu dim_produtos.nome (era dele antes). Nada foi desfeito.';
    END IF;
    RAISE NOTICE 'Taxa real + visão do vigia desfeitas (tabela bruta volta à fase 1).';
END
$$;

COMMIT;
