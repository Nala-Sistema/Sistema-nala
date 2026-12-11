-- =============================================================================
-- DESFAZER da ORIGEM DA TAXA PROVISÓRIA POR ITEM
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\amazon_taxa_provisoria_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- SÓ SE O MESTRE PEDIR.
-- ANTES: voltar o coletor da Amazon para a versão sem a coluna (reverter o
-- merge de feat/amazon-taxa-provisoria). Se não voltar, a sincronização do
-- painel da Amazon falha (o painel fica parado no último dia bom; nada some).
-- A visão volta EXATAMENTE como em amazon_taxas_vigia.sql (DROP e CREATE,
-- porque o Postgres não tira coluna de visão com CREATE OR REPLACE).
-- =============================================================================

BEGIN;

SET LOCAL lock_timeout = '5s';

DROP VIEW IF EXISTS agentes.vw_amazon_itens_canal;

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
       s.sku_interno AS sku, c.nome, c.custo_unit
  FROM public.fact_pedidos_itens_amazon b
  LEFT JOIN cfg c1 ON c1.asin = b.asin AND c1.logistica = b.canal
  LEFT JOIN cfg_asin c2 ON c2.asin = b.asin
  CROSS JOIN LATERAL (SELECT COALESCE(c1.sku, c2.sku,
                                      regexp_replace(b.sku_amz, '-(FBA|DBA)$', '')) AS bruto) x
  LEFT JOIN public.dim_sku_mapeamento m1 ON m1.sku_errado = x.bruto
  LEFT JOIN public.dim_sku_mapeamento m2 ON m2.sku_errado = b.sku_amz
  CROSS JOIN LATERAL (SELECT COALESCE(m1.sku_correto, m2.sku_correto, x.bruto) AS sku_interno) s
  LEFT JOIN custo c ON c.sku = s.sku_interno;

REVOKE ALL ON agentes.vw_amazon_itens_canal FROM PUBLIC;
GRANT SELECT ON agentes.vw_amazon_itens_canal TO agentes_vigia, agentes_leitura;

ALTER TABLE public.fact_pedidos_itens_amazon
    DROP CONSTRAINT IF EXISTS ck_pedidos_itens_amazon_origem_painel,
    DROP COLUMN IF EXISTS origem_taxa_painel;          -- leva o GRANT de coluna junto

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = 'fact_pedidos_itens_amazon'
                  AND column_name = 'origem_taxa_painel') THEN
        RAISE EXCEPTION 'a coluna continua lá. Nada foi desfeito.';
    END IF;
    IF NOT has_table_privilege('agentes_vigia', 'agentes.vw_amazon_itens_canal', 'SELECT')
       OR NOT has_table_privilege('agentes_leitura', 'agentes.vw_amazon_itens_canal', 'SELECT')
       OR has_table_privilege('public', 'agentes.vw_amazon_itens_canal', 'SELECT') THEN
        RAISE EXCEPTION 'a visão voltou com permissão errada. Nada foi desfeito.';
    END IF;
    RAISE NOTICE 'Origem da taxa provisória desfeita (visão como em amazon_taxas_vigia.sql).';
END
$$;

COMMIT;
