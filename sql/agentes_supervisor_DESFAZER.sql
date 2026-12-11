-- =============================================================================
-- DESFAZ o supervisor (C:\Users\thiag\Sistema-nala\sql\agentes_supervisor.sql)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_supervisor_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez.
--
-- ANTES: desligar o supervisor para ele não gravar de novo no meio:
--   python C:\Users\thiag\Nala-Analises\mural.py config --chave supervisor_ligado --valor nao --confirmar
--   (ou tirar o passo "Supervisor dos alarmes" do vigia_diario.yml).
--
-- O QUE FAZ
--   - APAGA os eventos do supervisor (cobranca, escalado, instavel). É a
--     ÚNICA exceção ao append-only, e só porque a regra antiga de tipos não
--     aceitaria essas linhas. São recalculáveis: o supervisor refaz a partir
--     dos alarmes. Os avisos que ele já pôs no mural FICAM (histórico).
--   - Volta a regra de tipos aos 4 de antes, tira a coluna destino e volta o
--     gatilho ao texto da Fase 3b.
--   - Confere no fim.
-- =============================================================================
BEGIN;
SET LOCAL lock_timeout = '5s';

-- 1. Eventos do supervisor (mostra quantos antes de apagar) ------------------------
DO $$
DECLARE n bigint;
BEGIN
    SELECT count(*) INTO n FROM agentes.alarme_evento WHERE tipo IN ('cobranca','escalado','instavel');
    RAISE NOTICE 'Apagando % evento(s) do supervisor.', n;
END
$$;
DELETE FROM agentes.alarme_evento WHERE tipo IN ('cobranca','escalado','instavel');

-- 2. Regras e coluna -----------------------------------------------------------------
ALTER TABLE agentes.alarme_evento DROP CONSTRAINT IF EXISTS alarme_ev_destino_so_supervisor;
ALTER TABLE agentes.alarme_evento DROP CONSTRAINT IF EXISTS alarme_ev_destino_formato;
ALTER TABLE agentes.alarme_evento DROP COLUMN IF EXISTS destino;
ALTER TABLE agentes.alarme_evento DROP CONSTRAINT IF EXISTS alarme_evento_tipo_check;
ALTER TABLE agentes.alarme_evento ADD CONSTRAINT alarme_evento_tipo_check
    CHECK (tipo IN ('aberto','resposta','checagem','fechado'));

-- 3. Gatilho de volta ao texto da Fase 3b --------------------------------------------
CREATE OR REPLACE FUNCTION agentes.alarme_evento_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
BEGIN
    NEW.autor     := session_user;
    NEW.criado_em := now();
    IF session_user = 'agentes_vigia' AND (NEW.tipo = 'resposta' OR NEW.responde_a IS NOT NULL) THEN
        RAISE EXCEPTION 'o robô não responde alarme (resposta é da gestora)'
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.alarme_evento_carimbar() FROM PUBLIC;

-- 4. Conferência --------------------------------------------------------------------
DO $$
DECLARE def text;
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'agentes' AND table_name = 'alarme_evento' AND column_name = 'destino') THEN
        RAISE EXCEPTION 'coluna destino ainda existe. Nada foi desfeito.';
    END IF;
    SELECT pg_get_constraintdef(oid) INTO def FROM pg_constraint
     WHERE conrelid = 'agentes.alarme_evento'::regclass AND conname = 'alarme_evento_tipo_check';
    IF def IS NULL OR def LIKE '%cobranca%' OR def NOT LIKE '%''fechado''%' THEN
        RAISE EXCEPTION 'regra de tipos não voltou: %. Nada foi desfeito.', def;
    END IF;
    SELECT pg_get_functiondef('agentes.alarme_evento_carimbar()'::regprocedure) INTO def;
    IF def LIKE '%é do supervisor%' OR def NOT LIKE '%o robô não responde alarme%' THEN
        RAISE EXCEPTION 'gatilho não voltou ao texto da Fase 3b. Nada foi desfeito.';
    END IF;
    RAISE NOTICE 'OK: supervisor desfeito (eventos apagados, 4 tipos, sem coluna destino, gatilho da Fase 3b).';
END
$$;

COMMIT;
