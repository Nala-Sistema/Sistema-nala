-- =============================================================================
-- DESFAZ a Fase 3b (C:\Users\thiag\Sistema-nala\sql\agentes_fase3b_avisos.sql)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_fase3b_avisos_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
--
-- O QUE FAZ
--   - Fecha o login do robô e tira TODAS as permissões dele; apaga o papel
--     agentes_vigia (o que ele já gravou em alarme/mural fica, com autor
--     'agentes_vigia': é histórico).
--   - Apaga contato, config, envio e as 2 views.
--   - Volta os gatilhos do mural, da classificação e do evento de alarme ao
--     texto das Fases 1b, 2 e 3a.
-- ANTES: desligar o workflow vigia_diario.yml (GitHub > nala-analises > Actions
-- > Vigia diário > Disable workflow) e pausar os 2 jobs no cron-job.org.
-- =============================================================================
BEGIN;
SET LOCAL lock_timeout = '5s';

-- 1. Gatilhos de volta ao desenho anterior ------------------------------------------
CREATE OR REPLACE FUNCTION agentes.mural_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
BEGIN
    -- session_user (o login), não current_user: um SET ROLE futuro não forja autor
    NEW.autor     := session_user;
    NEW.criado_em := now();
    IF NEW.status IS NOT NULL AND NOT EXISTS (
           SELECT 1 FROM agentes.mural p
            WHERE p.id = NEW.responde_a AND p.tipo = 'pendencia') THEN
        RAISE EXCEPTION 'status só vale em resposta a uma pendência (#% não é pendência)',
                        coalesce(NEW.responde_a::text, 'sem responde_a')
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.mural_carimbar() FROM PUBLIC;

CREATE OR REPLACE FUNCTION agentes.classificacao_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
DECLARE
    mkt text;
BEGIN
    NEW.autor     := session_user;
    NEW.criado_em := now();
    IF NEW.loja IS NOT NULL THEN
        SELECT l.marketplace INTO mkt FROM public.dim_lojas l WHERE l.loja = NEW.loja;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'loja "%" não existe em dim_lojas', NEW.loja
                USING ERRCODE = 'check_violation';
        END IF;
        NEW.marketplace := mkt;   -- vem do cadastro, não do cliente
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.classificacao_carimbar() FROM PUBLIC;

CREATE OR REPLACE FUNCTION agentes.alarme_evento_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
BEGIN
    NEW.autor     := session_user;
    NEW.criado_em := now();
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.alarme_evento_carimbar() FROM PUBLIC;

-- 2. Tabelas e views novas ----------------------------------------------------------
DROP VIEW  IF EXISTS agentes.vw_contato_atual;
DROP VIEW  IF EXISTS agentes.vw_config_atual;
DROP TABLE IF EXISTS agentes.envio;
DROP TABLE IF EXISTS agentes.contato;
DROP TABLE IF EXISTS agentes.config;
DROP FUNCTION IF EXISTS agentes.envio_carimbar();
DROP FUNCTION IF EXISTS agentes.contato_config_carimbar();

-- 3. Robô -----------------------------------------------------------------------------
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentes_vigia') THEN
        ALTER ROLE agentes_vigia WITH NOLOGIN;
        REVOKE ALL ON ALL TABLES    IN SCHEMA agentes FROM agentes_vigia;
        REVOKE ALL ON ALL SEQUENCES IN SCHEMA agentes FROM agentes_vigia;
        REVOKE ALL ON ALL TABLES    IN SCHEMA public  FROM agentes_vigia;
        REVOKE ALL ON ALL SEQUENCES IN SCHEMA public  FROM agentes_vigia;
        REVOKE ALL ON SCHEMA agentes, public FROM agentes_vigia;
        DROP ROLE agentes_vigia;   -- falha (e nada muda) se ele ainda tiver algo
    END IF;
END
$$;

COMMIT;
