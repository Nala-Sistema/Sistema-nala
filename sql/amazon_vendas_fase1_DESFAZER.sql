-- =============================================================================
-- DESFAZER do COLETOR AMAZON — FASE 1 (tabela bruta dos pedidos)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\amazon_vendas_fase1_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- SÓ SE O MESTRE PEDIR.
--
-- ATENÇÃO: APAGA os itens de pedido da Amazon guardados (a Amazon devolve de
-- novo pelo relatório, até ~2 anos para trás).
-- NÃO RODAR depois da virada (fonte='api' em alguma loja Amazon): o painel
-- passaria a depender desta tabela. Este arquivo RECUSA nesse caso.
-- ANTES: parar o workflow coletar_vendas_amazon (tirar o job do cron-job.org e
-- a linha do reserva.yml). Se não parar, nada quebra no painel: o coletor só
-- falha com "relation does not exist".
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM dim_fonte_dados
                WHERE marketplace = 'AMAZON' AND assunto = 'vendas' AND fonte = 'api') THEN
        RAISE EXCEPTION 'há loja Amazon com fonte=api: desfazer a virada antes. Nada foi desfeito.';
    END IF;
END
$$;

REVOKE SELECT (marketplace, asin, sku, logistica, comissao_percentual,
               taxa_fixa, frete_estimado, ativo)
    ON public.dim_config_marketplace FROM coletor_vendas;

DELETE FROM dim_fonte_dados
 WHERE marketplace = 'AMAZON' AND assunto = 'vendas' AND fonte = 'upload'
   AND loja IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni');

DROP TABLE IF EXISTS public.fact_pedidos_itens_amazon;   -- leva índice e GRANTs

DO $$
BEGIN
    IF to_regclass('public.fact_pedidos_itens_amazon') IS NOT NULL THEN
        RAISE EXCEPTION 'a tabela continua lá. Nada foi desfeito.';
    END IF;
    IF has_column_privilege('coletor_vendas', 'public.dim_config_marketplace', 'asin', 'SELECT') THEN
        RAISE EXCEPTION 'coletor_vendas ainda lê dim_config_marketplace. Nada foi desfeito.';
    END IF;
    IF EXISTS (SELECT 1 FROM dim_fonte_dados WHERE marketplace = 'AMAZON' AND assunto = 'vendas') THEN
        RAISE EXCEPTION 'sobrou linha Amazon em dim_fonte_dados. Nada foi desfeito.';
    END IF;
    RAISE NOTICE 'Amazon fase 1 desfeita (coletor_vendas segue com o que tinha antes).';
END
$$;

COMMIT;
