-- =============================================================================
-- DESFAZER: usuário patricia_ciclo (gravação do ciclo de ads da Shopee no PC da Patricia)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\patricia_ciclo_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb". DONO (neondb_owner), SQL Editor.
-- SÓ SE O MESTRE PEDIR.
--
-- O que ela já gravou FICA (ads_log_estrategico e ads_acao só acrescentam;
-- gravado_por = 'patricia_ciclo' mostra quais linhas foram dela; é texto, então
-- não impede apagar o papel).
-- Depois: apagar a variável de usuário NALA_CICLO_DB_URL no PC dela.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'patricia_ciclo') THEN
        ALTER ROLE patricia_ciclo NOLOGIN;
        -- derruba conexão aberta dela, se houver
        PERFORM pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'patricia_ciclo';
        REVOKE ALL ON ALL TABLES IN SCHEMA public FROM patricia_ciclo;
        REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM patricia_ciclo;
        REVOKE ALL ON SCHEMA public FROM patricia_ciclo;
        DROP ROLE patricia_ciclo;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'patricia_ciclo') THEN
        RAISE EXCEPTION 'patricia_ciclo ainda existe. Nada foi desfeito.';
    END IF;
    RAISE NOTICE 'patricia_ciclo removida. As linhas que ela gravou continuam (só acrescenta).';
END
$$;

COMMIT;
