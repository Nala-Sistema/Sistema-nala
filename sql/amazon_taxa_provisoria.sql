-- =============================================================================
-- COLETOR AMAZON — ORIGEM DA TAXA PROVISÓRIA POR ITEM
-- (Thiago, 11/12/2026, frente [COLETOR AMAZON], mural #219)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\amazon_taxa_provisoria.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez.
-- ORDEM: ESTE SQL ANTES do merge da branch feat/amazon-taxa-provisoria do
--        nala-coletor-ml (o coletor novo grava esta coluna; sem ela a
--        sincronização do painel da Amazon falha e o painel fica parado).
-- QUANDO: fora da janela dos coletores (04:00 a 06:30, Brasília).
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\amazon_taxa_provisoria_DESFAZER.sql
--
-- POR QUÊ
--   O cadastro de TAXA da Amazon deixa de ser a fonte principal. Ordem da taxa
--   do painel: real (Finanças) > estimada pela média real de 60 dias do ASIN
--   > estimada pela média da loja > cadastro > cadastro do outro canal. O
--   coletor grava em cada item a origem que o painel usou.
--
-- O QUE FAZ
--   1. fact_pedidos_itens_amazon.origem_taxa_painel (NULO = item fora de
--      venda ou fora da janela do painel), CHECK com as 5 origens.
--   2. A visão agentes.vw_amazon_itens_canal ganha a coluna no fim.
--   3. agentes_vigia lê a coluna (agentes_leitura já lê a tabela inteira).
--      coletor_vendas já tem UPDATE na tabela inteira: nada novo para ele.
--   4. Confere tudo. Desvio => ERRO => nada fica gravado.
-- É SEGURO RODAR DE NOVO.
-- =============================================================================

BEGIN;

SET LOCAL lock_timeout = '5s';

DO $$
BEGIN
    IF to_regclass('agentes.vw_amazon_itens_canal') IS NULL THEN
        RAISE EXCEPTION 'rode antes o amazon_taxas_vigia.sql. Nada foi aplicado.';
    END IF;
END
$$;

-- 1. Coluna
ALTER TABLE public.fact_pedidos_itens_amazon
    ADD COLUMN IF NOT EXISTS origem_taxa_painel VARCHAR(15);
ALTER TABLE public.fact_pedidos_itens_amazon
    DROP CONSTRAINT IF EXISTS ck_pedidos_itens_amazon_origem_painel;
ALTER TABLE public.fact_pedidos_itens_amazon
    ADD CONSTRAINT ck_pedidos_itens_amazon_origem_painel
    CHECK (origem_taxa_painel IS NULL OR origem_taxa_painel IN
           ('real', 'estimada_asin', 'estimada_loja', 'cadastro', 'outro_canal'));
COMMENT ON COLUMN public.fact_pedidos_itens_amazon.origem_taxa_painel IS
    'Origem da taxa que o painel usou para este item: real (Finanças), estimada_asin / estimada_loja (média real de 60 dias), cadastro, outro_canal (cadastro do outro canal do ASIN). Grava: coletor_vendas na sincronização.';

-- 2. Visão (mesma de amazon_taxas_vigia.sql + a coluna no fim)
CREATE OR REPLACE VIEW agentes.vw_amazon_itens_canal
WITH (security_invoker = true) AS
WITH cfg AS (
    SELECT DISTINCT ON (btrim(asin), btrim(logistica))
           btrim(asin) AS asin, btrim(logistica) AS logistica, btrim(sku) AS sku
      FROM public.dim_config_marketplace
     WHERE marketplace = 'AMAZON' AND ativo = true
       AND coalesce(btrim(asin), '') <> '' AND coalesce(btrim(sku), '') <> ''
     ORDER BY btrim(asin), btrim(logistica), id DESC
), cfg_asin AS (
    SELECT DISTINCT ON (asin) asin, sku
      FROM cfg
     ORDER BY asin, (logistica = 'FBA') DESC
), custo AS (
    SELECT p.sku, p.nome,
           COALESCE(NULLIF(p.preco_a_ser_considerado, 0),
                    NULLIF(pc.preco_compra + pc.embalagem + pc.mdo + pc.custo_ads, 0),
                    pc.preco_compra, 0) AS custo_unit
      FROM public.dim_produtos p
      LEFT JOIN public.dim_produtos_custos pc ON pc.sku = p.sku
     WHERE p.status = 'Ativo'
)
SELECT b.loja, b.numero_pedido, b.item_id, b.data_venda, b.comprado_em,
       b.status_pedido, b.canal, b.sku_amz, b.asin, b.titulo, b.quantidade,
       b.preco_item, b.taxa_comissao, b.taxa_fba, b.taxa_outras, b.taxa_envio,
       b.taxa_origem, b.taxa_postada_em, b.coletado_em,
       s.sku_interno AS sku, c.nome, c.custo_unit,
       b.origem_taxa_painel
  FROM public.fact_pedidos_itens_amazon b
  LEFT JOIN cfg c1 ON c1.asin = b.asin AND c1.logistica = b.canal
  LEFT JOIN cfg_asin c2 ON c2.asin = b.asin
  CROSS JOIN LATERAL (SELECT COALESCE(c1.sku, c2.sku,
                                      regexp_replace(b.sku_amz, '-(FBA|DBA)$', '')) AS bruto) x
  LEFT JOIN public.dim_sku_mapeamento m1 ON m1.sku_errado = x.bruto
  LEFT JOIN public.dim_sku_mapeamento m2 ON m2.sku_errado = b.sku_amz
  CROSS JOIN LATERAL (SELECT COALESCE(m1.sku_correto, m2.sku_correto, x.bruto) AS sku_interno) s
  LEFT JOIN custo c ON c.sku = s.sku_interno;

-- 3. Leitura do robô vigia
GRANT SELECT (origem_taxa_painel) ON public.fact_pedidos_itens_amazon TO agentes_vigia;

-- 4. Conferência
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                    WHERE table_schema = 'agentes' AND table_name = 'vw_amazon_itens_canal'
                      AND column_name = 'origem_taxa_painel') THEN
        RAISE EXCEPTION 'a visão não ganhou a coluna. Nada foi gravado.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class
                    WHERE oid = 'agentes.vw_amazon_itens_canal'::regclass
                      AND 'security_invoker=true' = ANY (reloptions)) THEN
        RAISE EXCEPTION 'a visão deixou de ser security_invoker. Nada foi gravado.';
    END IF;
    IF NOT has_column_privilege('coletor_vendas', 'public.fact_pedidos_itens_amazon', 'origem_taxa_painel', 'UPDATE')
       OR NOT has_column_privilege('agentes_vigia', 'public.fact_pedidos_itens_amazon', 'origem_taxa_painel', 'SELECT')
       OR NOT has_table_privilege('agentes_vigia', 'agentes.vw_amazon_itens_canal', 'SELECT')
       OR NOT has_table_privilege('agentes_leitura', 'agentes.vw_amazon_itens_canal', 'SELECT') THEN
        RAISE EXCEPTION 'permissão faltando (coletor UPDATE / vigia e leitura SELECT). Nada foi gravado.';
    END IF;
    IF has_table_privilege('public', 'agentes.vw_amazon_itens_canal', 'SELECT')
       OR has_table_privilege('coletor_vendas', 'public.fact_pedidos_itens_amazon', 'DELETE') THEN
        RAISE EXCEPTION 'PUBLIC lê a visão ou o coletor apaga a tabela bruta. Nada foi gravado.';
    END IF;
    RAISE NOTICE 'Origem da taxa provisória conferida: coluna origem_taxa_painel + visão + leitura do vigia.';
END
$$;

COMMIT;

-- CONFERÊNCIA DEPOIS DA 1ª RODADA DO COLETOR NOVO (só leitura):
--   SELECT loja, origem_taxa_painel, count(*) itens, sum(preco_item) receita
--     FROM fact_pedidos_itens_amazon
--    WHERE data_venda >= DATE '2026-12-09'
--    GROUP BY 1, 2 ORDER BY 1, 2;
