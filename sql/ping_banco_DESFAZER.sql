-- =============================================================================
-- DESFAZER: usuário ping_banco (vigia do banco acordado, B3)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\ping_banco_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb". DONO (neondb_owner), SQL Editor.
-- SÓ SE O MESTRE PEDIR.
-- ANTES: desligar (ou apagar) o job "Vigia banco acordado (B3)" no cron-job.org;
-- senão ele começa a falhar e manda e-mail de hora em hora.
-- O ping_banco não grava nada: não há linha para guardar.
-- Se der erro de permissão no pg_terminate_backend (ping em andamento), rode de novo.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ping_banco') THEN
        ALTER ROLE ping_banco NOLOGIN;
        PERFORM pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'ping_banco';
        REVOKE ALL ON ALL TABLES IN SCHEMA public FROM ping_banco;
        REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM ping_banco;
        REVOKE ALL ON ALL FUNCTIONS IN SCHEMA public FROM ping_banco;
        REVOKE ALL ON SCHEMA public FROM ping_banco;
        REVOKE ALL ON SCHEMA agentes FROM ping_banco;
        DROP ROLE ping_banco;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ping_banco') THEN
        RAISE EXCEPTION 'ping_banco ainda existe. Nada foi desfeito.';
    END IF;
    RAISE NOTICE 'ping_banco removida.';
END
$$;

COMMIT;
