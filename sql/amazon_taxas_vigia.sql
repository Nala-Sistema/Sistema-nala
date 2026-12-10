-- =============================================================================
-- COLETOR AMAZON — TAXA REAL POR ITEM + LEITURA DO VIGIA "CANAL TROCADO"
-- (aprovado pelo Thiago em 10/12/2026, frente [COLETOR AMAZON], mural #219/#229)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\amazon_taxas_vigia.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez (os blocos DO $$
--             têm ';' dentro).
-- QUANDO: fora da janela dos coletores (04:00 a 06:30, Brasília).
-- ANTES DE RODAR: passar pelo auditor-tecnico. Depende de
--             amazon_vendas_fase1.sql (já aplicado em 10/12/2026).
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\amazon_taxas_vigia_DESFAZER.sql
--
-- POR QUÊ
--   A sonda de 10/12/2026 mostrou que a taxa REAL da Amazon (API de Finanças)
--   fica 3 a 5 pontos acima do cadastro, e que o frete do envio próprio (DBA)
--   vem separado, por pedido. O coletor (coletar_vendas_amazon.py) passa a
--   gravar a taxa real em cada item da tabela bruta. O vigia "canal trocado"
--   (Nala-Analises\vigia_canal_amazon.py, robô agentes_vigia) compara a margem
--   do SKU -FBA vendido pelo envio próprio com a margem do mesmo ASIN no FBA,
--   pela taxa real.
--
-- O QUE FAZ
--   1. fact_pedidos_itens_amazon ganha 6 colunas, todas NULAS até a Amazon
--      lançar a taxa (~12 dias depois da compra). CUSTO POSITIVO, em R$, do
--      item inteiro (todas as unidades da linha):
--        taxa_comissao   Commission
--        taxa_fba        FBA* (tarifa de envio do FBA por unidade etc.)
--        taxa_outras     resto das taxas do item (AmazonForAllFee,
--                        ShippingChargeback...)
--        taxa_envio      taxas do PEDIDO (frete do envio próprio:
--                        MFNPostageFee + MFNShippingChargeback), rateadas
--                        entre os itens do pedido pela quantidade
--        taxa_origem     'real' (Finanças); 'estimada' e 'cadastro' ficam
--                        reservadas para a fase da taxa estimada
--        taxa_postada_em data do lançamento em Finanças
--      O coletor_vendas já tem UPDATE na tabela inteira (fase 1): nenhuma
--      permissão nova para ele.
--   2. agentes.vw_amazon_itens_canal: cada item com o SKU interno (mesma regra
--      do coletor: configuração do ASIN no canal, senão a do ASIN em qualquer
--      canal, senão o SKU sem -FBA/-DBA; depois dim_sku_mapeamento), o nome
--      e o custo unitário (mesma regra dos uploads: preco_a_ser_considerado,
--      senão compra+embalagem+mdo+ads, senão compra). security_invoker, como
--      as outras visões do schema agentes.
--   3. agentes_vigia (robô do vigia diário): SELECT na visão e SÓ nas colunas
--      de que ela precisa nas tabelas de baixo. Nenhuma escrita nova.
--      agentes_leitura (Mestre e analistas, só leitura): SELECT na visão e na
--      tabela bruta (que não tem dado de comprador).
--   4. Confere tudo no fim. Desvio => ERRO => nada fica gravado.
--
-- TAMANHO: 6 colunas numéricas em ~2.500 itens/mês. Desprezível.
-- É SEGURO RODAR DE NOVO (IF NOT EXISTS / CREATE OR REPLACE / GRANT).
-- =============================================================================

BEGIN;

SET LOCAL lock_timeout = '5s';

-- 0. Pré-condições
DO $$
BEGIN
    IF to_regclass('public.fact_pedidos_itens_amazon') IS NULL THEN
        RAISE EXCEPTION 'falta a tabela da fase 1 (amazon_vendas_fase1.sql). Nada foi aplicado.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentes_vigia')
       OR NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentes_leitura') THEN
        RAISE EXCEPTION 'papel agentes_vigia ou agentes_leitura não existe. Nada foi aplicado.';
    END IF;
END
$$;

-- 1. Colunas da taxa real
ALTER TABLE public.fact_pedidos_itens_amazon
    ADD COLUMN IF NOT EXISTS taxa_comissao   NUMERIC(12,2),
    ADD COLUMN IF NOT EXISTS taxa_fba        NUMERIC(12,2),
    ADD COLUMN IF NOT EXISTS taxa_outras     NUMERIC(12,2),
    ADD COLUMN IF NOT EXISTS taxa_envio      NUMERIC(12,2),
    ADD COLUMN IF NOT EXISTS taxa_origem     VARCHAR(10),
    ADD COLUMN IF NOT EXISTS taxa_postada_em TIMESTAMPTZ;

ALTER TABLE public.fact_pedidos_itens_amazon
    DROP CONSTRAINT IF EXISTS ck_pedidos_itens_amazon_taxa_origem;
ALTER TABLE public.fact_pedidos_itens_amazon
    ADD CONSTRAINT ck_pedidos_itens_amazon_taxa_origem
    CHECK (taxa_origem IS NULL OR taxa_origem IN ('real', 'estimada', 'cadastro'));

COMMENT ON COLUMN public.fact_pedidos_itens_amazon.taxa_comissao IS
    'Comissão REAL (Finanças, Commission), custo positivo em R$ da linha inteira. NULO = Amazon ainda não lançou (~12 dias).';
COMMENT ON COLUMN public.fact_pedidos_itens_amazon.taxa_fba IS
    'Taxas FBA* reais do item (tarifa de envio do FBA por unidade etc.), custo positivo em R$.';
COMMENT ON COLUMN public.fact_pedidos_itens_amazon.taxa_outras IS
    'Demais taxas reais do item (AmazonForAllFee, ShippingChargeback...), custo positivo em R$.';
COMMENT ON COLUMN public.fact_pedidos_itens_amazon.taxa_envio IS
    'Taxas do PEDIDO (frete do envio próprio: MFNPostageFee + MFNShippingChargeback), rateadas entre os itens pela quantidade, custo positivo em R$.';
COMMENT ON COLUMN public.fact_pedidos_itens_amazon.taxa_origem IS
    'real = API de Finanças; estimada/cadastro reservadas para a fase da taxa estimada.';

-- 2. Visão do vigia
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

COMMENT ON VIEW agentes.vw_amazon_itens_canal IS
    'Itens de pedido da Amazon com canal real, taxa real (quando lançada), SKU interno e custo unitário. '
    'Lida pelo vigia "canal trocado" (vigia_canal_amazon.py). security_invoker.';

-- 3. Permissões (só leitura)
REVOKE ALL ON agentes.vw_amazon_itens_canal FROM PUBLIC;
GRANT SELECT ON agentes.vw_amazon_itens_canal TO agentes_vigia, agentes_leitura;

GRANT SELECT (loja, numero_pedido, item_id, data_venda, comprado_em, status_pedido,
              canal, sku_amz, asin, titulo, quantidade, preco_item, taxa_comissao,
              taxa_fba, taxa_outras, taxa_envio, taxa_origem, taxa_postada_em, coletado_em)
    ON public.fact_pedidos_itens_amazon TO agentes_vigia;
GRANT SELECT ON public.fact_pedidos_itens_amazon TO agentes_leitura;
GRANT SELECT (id, marketplace, asin, sku, logistica, ativo)
    ON public.dim_config_marketplace TO agentes_vigia;
GRANT SELECT (sku, nome, status, preco_a_ser_considerado)
    ON public.dim_produtos TO agentes_vigia;
GRANT SELECT (sku, preco_compra, embalagem, mdo, custo_ads)
    ON public.dim_produtos_custos TO agentes_vigia;
GRANT SELECT (sku_errado, sku_correto)
    ON public.dim_sku_mapeamento TO agentes_vigia;

-- 4. Conferência
DO $$
DECLARE
    c TEXT;
    r TEXT;
BEGIN
    -- 4a. as 6 colunas existem
    FOREACH c IN ARRAY ARRAY['taxa_comissao', 'taxa_fba', 'taxa_outras', 'taxa_envio',
                             'taxa_origem', 'taxa_postada_em'] LOOP
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'public' AND table_name = 'fact_pedidos_itens_amazon'
                          AND column_name = c) THEN
            RAISE EXCEPTION 'coluna % não foi criada. Nada foi gravado.', c;
        END IF;
    END LOOP;

    -- 4b. o coletor continua sem apagar a tabela bruta, e grava as colunas novas
    IF has_table_privilege('coletor_vendas', 'public.fact_pedidos_itens_amazon', 'DELETE')
       OR has_table_privilege('coletor_vendas', 'public.fact_pedidos_itens_amazon', 'TRUNCATE') THEN
        RAISE EXCEPTION 'coletor_vendas pode apagar a tabela bruta. Nada foi gravado.';
    END IF;
    IF NOT has_column_privilege('coletor_vendas', 'public.fact_pedidos_itens_amazon', 'taxa_envio', 'UPDATE') THEN
        RAISE EXCEPTION 'coletor_vendas não consegue gravar a taxa real. Nada foi gravado.';
    END IF;

    -- 4c. a visão é security_invoker e os dois papéis leem
    IF NOT EXISTS (SELECT 1 FROM pg_class
                    WHERE oid = 'agentes.vw_amazon_itens_canal'::regclass
                      AND 'security_invoker=true' = ANY (reloptions)) THEN
        RAISE EXCEPTION 'a visão não é security_invoker. Nada foi gravado.';
    END IF;
    FOREACH r IN ARRAY ARRAY['agentes_vigia', 'agentes_leitura'] LOOP
        IF NOT has_table_privilege(r, 'agentes.vw_amazon_itens_canal', 'SELECT') THEN
            RAISE EXCEPTION '% não lê a visão. Nada foi gravado.', r;
        END IF;
    END LOOP;
    IF has_table_privilege('public', 'agentes.vw_amazon_itens_canal', 'SELECT')
       OR has_table_privilege('public', 'public.fact_pedidos_itens_amazon', 'SELECT') THEN
        RAISE EXCEPTION 'PUBLIC lê a visão ou a tabela bruta. Nada foi gravado.';
    END IF;

    -- 4d. o robô vigia só LÊ o que é novo para ele (nenhuma escrita fora do schema agentes)
    IF has_table_privilege('agentes_vigia', 'public.fact_pedidos_itens_amazon', 'INSERT')
       OR has_table_privilege('agentes_vigia', 'public.fact_pedidos_itens_amazon', 'UPDATE')
       OR has_table_privilege('agentes_vigia', 'public.fact_pedidos_itens_amazon', 'DELETE')
       OR has_table_privilege('agentes_vigia', 'public.dim_config_marketplace', 'UPDATE')
       OR has_table_privilege('agentes_vigia', 'public.dim_produtos', 'UPDATE')
       OR has_table_privilege('agentes_vigia', 'public.dim_produtos_custos', 'UPDATE')
       OR has_table_privilege('agentes_vigia', 'public.dim_sku_mapeamento', 'UPDATE') THEN
        RAISE EXCEPTION 'agentes_vigia ganhou escrita fora do schema agentes. Nada foi gravado.';
    END IF;

    -- 4e. a visão roda com as permissões do robô (prova de fogo: consulta como ele)
    --     (só se o dono puder ASSUMIR o papel — no Neon o neondb_owner é membro sem
    --     SET: R1 do auditor 10/12; senão fica a conferência 4c)
    IF pg_has_role(current_user, 'agentes_vigia', 'SET') THEN
        EXECUTE 'SET LOCAL ROLE agentes_vigia';
        PERFORM count(*) FROM agentes.vw_amazon_itens_canal;
        EXECUTE 'RESET ROLE';
    ELSE
        RAISE NOTICE 'prova de leitura como agentes_vigia pulada (o dono não pode assumir o papel; conferir com a chave do robô).';
    END IF;

    RAISE NOTICE 'Amazon taxa real + visão do vigia conferidas: 6 colunas, vw_amazon_itens_canal lida por agentes_vigia e agentes_leitura.';
END
$$;

COMMIT;

-- =============================================================================
-- CONFERÊNCIA DEPOIS DA 1ª CARGA DA TAXA REAL (rodar à parte, só leitura):
--   SELECT loja, canal, count(*) itens,
--          count(*) FILTER (WHERE taxa_origem = 'real') com_taxa_real,
--          round(100.0 * sum(coalesce(taxa_comissao,0) + coalesce(taxa_fba,0)
--                + coalesce(taxa_outras,0) + coalesce(taxa_envio,0))
--                FILTER (WHERE taxa_origem = 'real')
--                / nullif(sum(preco_item) FILTER (WHERE taxa_origem = 'real'), 0), 1) pct_taxa
--     FROM fact_pedidos_itens_amazon
--    WHERE status_pedido <> 'Cancelled'
--    GROUP BY 1, 2 ORDER BY 1, 2;
-- (esperado pela sonda de 10/12: ~27-30% no FBA e ~30-33% no DBA)
-- =============================================================================
