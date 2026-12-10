-- =============================================================================
-- DESFAZER da FASE 3c-1 (foto diária de preço)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_fase3c1_preco_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- SÓ SE O MESTRE PEDIR.
--
-- ATENÇÃO: APAGA o histórico de preço guardado (não há outra cópia tratada; o
-- bruto continua no banco do coletor, ml_bruto, recursos preco_ml e
-- shopee_item_base_info/shopee_model_list/shopee_item_promotion).
-- ANTES: tirar o preço dos coletores (reverter o merge de feat/preco-anuncio no
-- nala-coletor-ml). Se não tirar, nada quebra: o coletor só avisa "preço não
-- gravado" todo dia e o estoque segue normal.
-- Se a 3c-3 já estiver no ar, desfazer a 3c-3 antes (o vigia dos testes lê daqui).
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

DROP VIEW IF EXISTS public.vw_preco_atual;
DROP TABLE IF EXISTS public.fact_preco_anuncio;          -- leva o gatilho, o índice e os GRANTs
DROP FUNCTION IF EXISTS public.fn_preco_anuncio_guarda();

DO $$
BEGIN
    IF to_regclass('public.fact_preco_anuncio') IS NOT NULL
       OR to_regclass('public.vw_preco_atual') IS NOT NULL
       OR to_regprocedure('public.fn_preco_anuncio_guarda()') IS NOT NULL THEN
        RAISE EXCEPTION 'sobrou objeto da 3c-1. Nada foi desfeito.';
    END IF;
    RAISE NOTICE 'Fase 3c-1 desfeita (os papéis dos coletores e dos leitores continuam como antes).';
END
$$;

COMMIT;
