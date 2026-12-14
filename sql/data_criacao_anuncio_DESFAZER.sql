-- =============================================================================
-- DESFAZER: data de criação do anúncio (frente #41, 14/12/2026)
-- =============================================================================
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb", como neondb_owner
--             (SQL Editor do Neon). Mesmas janelas proibidas do arquivo de ida.
-- ANTES: se o código do coletor já estiver na main, não precisa voltar ele:
--        ele confere se a coluna existe e, sem ela, grava como antes.
-- PERDE: as datas já gravadas (voltam na próxima coleta se a coluna voltar).
-- =============================================================================

BEGIN;
ALTER TABLE dim_estoque_anuncio DROP COLUMN IF EXISTS anuncio_criado_em;
COMMIT;
