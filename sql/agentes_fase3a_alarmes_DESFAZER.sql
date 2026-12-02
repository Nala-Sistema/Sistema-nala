-- =============================================================================
-- DESFAZ a Fase 3a (C:\Users\thiag\Sistema-nala\sql\agentes_fase3a_alarmes.sql)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_fase3a_alarmes_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
--
-- ATENÇÃO: só roda se NÃO houver alarme gravado. Se houver, para com erro e
-- nada muda (alarme com resposta da gestora é histórico; fale com o Mestre).
-- Não toca no mural nem na classificação.
-- =============================================================================
BEGIN;
SET LOCAL lock_timeout = '5s';
LOCK TABLE agentes.alarme, agentes.alarme_evento IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM agentes.alarme) OR EXISTS (SELECT 1 FROM agentes.alarme_evento) THEN
        RAISE EXCEPTION 'Já há alarme gravado. Nada foi desfeito.';
    END IF;
END
$$;

DROP VIEW IF EXISTS agentes.vw_alarme_resumo;
DROP VIEW IF EXISTS agentes.vw_alarme_aberto;
DROP VIEW IF EXISTS agentes.vw_alarme_status;
DROP TABLE IF EXISTS agentes.alarme_evento;
DROP TABLE IF EXISTS agentes.alarme;
DROP FUNCTION IF EXISTS agentes.alarme_carimbar();
DROP FUNCTION IF EXISTS agentes.alarme_evento_carimbar();
COMMIT;
