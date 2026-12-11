-- =============================================================================
-- CORREÇÃO DE CADASTRO AMAZON: LKE-9945-FBA (AMZ-Nala) -> LKE-9945
-- (Thiago, 11/12/2026, frente [COLETOR AMAZON], mural #219)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\amazon_config_lke9945.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\amazon_config_lke9945_DESFAZER.sql
--
-- A configuração id 502 (ASIN B0DLLKZ25N, FBA, ativa) aponta para o SKU
-- 'LKE-9945-FBA', que não existe em dim_produtos; o produto é 'LKE-9945'
-- (Organizador em acrílico multiuso 4 andares com rodinhas), o mesmo da
-- configuração DBA desse ASIN (id 158). Por isso as vendas FBA do anúncio
-- vão para pendente "SKU não cadastrado" (2 itens na Nala em 30 dias).
-- Muda só o SKU dessa linha. A próxima rodada do coletor tira a venda de
-- 09/12 em diante da pendente e põe no painel; as pendentes do upload antes
-- de 09/12 continuam para revisão no app.
-- =============================================================================

BEGIN;

SET LOCAL lock_timeout = '5s';

DO $$
DECLARE
    n INT;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM dim_produtos WHERE sku = 'LKE-9945' AND status = 'Ativo') THEN
        RAISE EXCEPTION 'o produto LKE-9945 não está ativo em dim_produtos. Nada foi alterado.';
    END IF;
    UPDATE dim_config_marketplace
       SET sku = 'LKE-9945'
     WHERE id = 502 AND marketplace = 'AMAZON' AND asin = 'B0DLLKZ25N'
       AND logistica = 'FBA' AND sku = 'LKE-9945-FBA';
    GET DIAGNOSTICS n = ROW_COUNT;
    IF n <> 1 THEN
        RAISE EXCEPTION 'esperava 1 linha (id 502 com LKE-9945-FBA), achei %. Nada foi alterado.', n;
    END IF;
    RAISE NOTICE 'Configuração 502 (B0DLLKZ25N FBA) agora aponta para LKE-9945.';
END
$$;

COMMIT;
