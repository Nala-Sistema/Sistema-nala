-- =============================================================================
-- DESFAZER da CORREÇÃO LKE-9945-FBA -> LKE-9945 (configuração id 502)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\amazon_config_lke9945_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- SÓ SE O MESTRE PEDIR. As vendas FBA desse anúncio voltam para pendente
-- "SKU não cadastrado" na próxima rodada do coletor.
-- =============================================================================

BEGIN;

SET LOCAL lock_timeout = '5s';

DO $$
DECLARE
    n INT;
BEGIN
    UPDATE dim_config_marketplace
       SET sku = 'LKE-9945-FBA'
     WHERE id = 502 AND marketplace = 'AMAZON' AND asin = 'B0DLLKZ25N'
       AND logistica = 'FBA' AND sku = 'LKE-9945';
    GET DIAGNOSTICS n = ROW_COUNT;
    IF n <> 1 THEN
        RAISE EXCEPTION 'esperava 1 linha (id 502 com LKE-9945), achei %. Nada foi desfeito.', n;
    END IF;
    RAISE NOTICE 'Configuração 502 voltou para LKE-9945-FBA.';
END
$$;

COMMIT;
