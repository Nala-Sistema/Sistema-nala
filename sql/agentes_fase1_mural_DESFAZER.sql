-- =============================================================================
-- DESFAZ a Fase 1 do mural (C:\Users\thiag\Sistema-nala\sql\agentes_fase1_mural.sql)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_fase1_mural_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
--
-- ATENÇÃO: APAGA TODAS AS MENSAGENS do mural, sem volta. Se o mural já estiver
-- em uso, exporte antes (SELECT * FROM agentes.mural ORDER BY id).
-- Não mexe em usuário nem em permissão do public.
-- =============================================================================
BEGIN;
SET LOCAL lock_timeout = '5s';
DROP SCHEMA IF EXISTS agentes CASCADE;
COMMIT;
