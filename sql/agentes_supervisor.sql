-- =============================================================================
-- BASE DOS AGENTES — SUPERVISOR AUTOMÁTICO DOS ALARMES
-- (aprovado pelo Thiago em 11/12/2026 via [MESTRE]; frente [BASE SUPERVISOR];
--  desenho no mural #264)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_supervisor.sql
--          (até o merge: C:\Users\thiag\Sistema-nala-supervisor\sql\agentes_supervisor.sql)
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez (os blocos DO $$
--             têm ';' dentro).
-- QUANDO: fora da janela dos coletores (04:00 a 06:30) e fora do robô do
--         vigia (08:00 a 08:15 e 10:00 a 10:15), horário de Brasília.
-- PRÉ-REQUISITO: Fases 3a e 3b já rodadas (alarme, alarme_evento, agentes_vigia).
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\agentes_supervisor_DESFAZER.sql
-- DEPOIS (PC do Thiago, chave agentes_leitura):
--     python C:\Users\thiag\Nala-Analises\mural.py provar
--   e no GitHub: Actions > Vigia diário > Run workflow > modo "provar" (chave do robô).
-- ATENÇÃO: se um dia a Fase 3a ou 3b (ou o DESFAZER da 3b) for rodada de novo,
--   ela volta o gatilho do evento de alarme ao texto dela E tira o
--   INSERT(destino) (o REVOKE ALL do schema inteiro); o supervisor passa a
--   falhar. Rode ESTE arquivo de novo logo depois.
--
-- POR QUÊ
--   Os vigias abrem alarmes, mas ninguém acompanha a resposta (em 11/12/2026:
--   38 abertos, 29 sem resposta). O supervisor (Nala-Analises\supervisor.py,
--   robô agentes_vigia) cobra o dono quando o prazo de resposta vence e escala
--   para a diretoria quando a cobrança também vence. O schema agentes é
--   append-only: o supervisor só ACRESCENTA eventos, nunca altera linha.
--
-- O QUE FAZ
--   1. agentes.alarme_evento aceita 3 tipos novos de evento:
--        cobranca  (nível 1: prazo de resposta vencido, cobra quem recebe)
--        escalado  (nível 2: cobrado e sem resposta; vai ao gerente/diretoria)
--        instavel  (abre e fecha demais: não cobra ninguém, calibrar o vigia)
--      Os 4 tipos de antes continuam iguais. Nenhuma view muda: status,
--      prazo e prazo_vencido continuam vindo de 'resposta' e 'fechado'.
--   2. Coluna nova alarme_evento.destino (texto curto, ex.: 'thiago',
--      'diretoria'): para quem foi a cobrança/escala. Só vale nesses 2 tipos.
--   3. Gatilho do evento: além da regra da Fase 3b (o robô não responde
--      alarme), evento de supervisor só pelo robô (agentes_vigia) ou pelo
--      Mestre (agentes_leitura, para rodar à mão). As sócias não gravam.
--   4. Permissão: INSERT na coluna destino para agentes_vigia e
--      agentes_leitura. Nada de UPDATE/DELETE para ninguém. Nada novo de leitura.
--   5. Confere tudo no fim. Desvio => ERRO => nada fica gravado.
--
-- O QUE NÃO FAZ: não grava configuração (os padrões estão no supervisor.py;
-- o Mestre calibra com mural.py config --chave supervisor_...); não mexe nas
-- views; não mexe em login/senha.
--
-- É SEGURO RODAR DE NOVO.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- 0. Pré-condições ------------------------------------------------------------------
DO $$
BEGIN
    IF to_regclass('agentes.alarme_evento') IS NULL THEN
        RAISE EXCEPTION 'agentes.alarme_evento não existe (falta a Fase 3a). Nada foi aplicado.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentes_vigia')
       OR NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentes_leitura') THEN
        RAISE EXCEPTION 'papel agentes_vigia ou agentes_leitura não existe (falta a Fase 3b). Nada foi aplicado.';
    END IF;
END
$$;

-- 1. Tipos de evento novos ----------------------------------------------------------
ALTER TABLE agentes.alarme_evento DROP CONSTRAINT IF EXISTS alarme_evento_tipo_check;
ALTER TABLE agentes.alarme_evento ADD CONSTRAINT alarme_evento_tipo_check
    CHECK (tipo IN ('aberto','resposta','checagem','fechado','cobranca','escalado','instavel'));

-- 2. Coluna destino -----------------------------------------------------------------
ALTER TABLE agentes.alarme_evento ADD COLUMN IF NOT EXISTS destino text;
ALTER TABLE agentes.alarme_evento DROP CONSTRAINT IF EXISTS alarme_ev_destino_formato;
ALTER TABLE agentes.alarme_evento ADD CONSTRAINT alarme_ev_destino_formato
    CHECK (destino IS NULL OR destino ~ '^[a-z][a-z0-9_]{2,40}$');
ALTER TABLE agentes.alarme_evento DROP CONSTRAINT IF EXISTS alarme_ev_destino_so_supervisor;
ALTER TABLE agentes.alarme_evento ADD CONSTRAINT alarme_ev_destino_so_supervisor
    CHECK (destino IS NULL OR tipo IN ('cobranca','escalado'));

-- 3. Gatilho do evento (Fase 3b + regra do supervisor) --------------------------------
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
    -- cobrança/escala/instável: só o robô do supervisor ou o Mestre (à mão)
    IF NEW.tipo IN ('cobranca','escalado','instavel')
       AND session_user NOT IN ('agentes_vigia','agentes_leitura') THEN
        RAISE EXCEPTION 'evento % é do supervisor (robô ou Mestre)', NEW.tipo
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.alarme_evento_carimbar() FROM PUBLIC;

-- 4. Permissão: só a coluna nova -----------------------------------------------------
GRANT INSERT (destino) ON agentes.alarme_evento TO agentes_vigia, agentes_leitura;

-- 5. Conferência --------------------------------------------------------------------
DO $$
DECLARE
    r    text;
    def  text;
BEGIN
    -- 5a. tipos: exatamente os 4 antigos + os 3 novos (a definição inteira)
    SELECT pg_get_constraintdef(oid) INTO def FROM pg_constraint
     WHERE conrelid = 'agentes.alarme_evento'::regclass AND conname = 'alarme_evento_tipo_check';
    IF def IS DISTINCT FROM 'CHECK ((tipo = ANY (ARRAY[''aberto''::text, ''resposta''::text, ''checagem''::text, ''fechado''::text, ''cobranca''::text, ''escalado''::text, ''instavel''::text])))' THEN
        RAISE EXCEPTION 'tipos do evento de alarme errados: %. Nada foi gravado.', def;
    END IF;
    IF (SELECT count(*) FROM pg_constraint
         WHERE conrelid = 'agentes.alarme_evento'::regclass
           AND conname IN ('alarme_ev_destino_formato','alarme_ev_destino_so_supervisor')) <> 2 THEN
        RAISE EXCEPTION 'regras da coluna destino faltando. Nada foi gravado.';
    END IF;

    -- 5b. gatilho com as 2 regras
    SELECT pg_get_functiondef('agentes.alarme_evento_carimbar()'::regprocedure) INTO def;
    IF def NOT LIKE '%o robô não responde alarme%' OR def NOT LIKE '%é do supervisor%' THEN
        RAISE EXCEPTION 'gatilho do evento de alarme sem as regras. Nada foi gravado.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_trigger
                    WHERE tgrelid = 'agentes.alarme_evento'::regclass
                      AND tgname = 'tg_alarme_evento_carimbar' AND tgenabled = 'O') THEN
        RAISE EXCEPTION 'gatilho tg_alarme_evento_carimbar ausente ou desligado. Nada foi gravado.';
    END IF;

    -- 5c. destino: robô e Mestre gravam; sócias não; ninguém altera/apaga
    FOREACH r IN ARRAY ARRAY['agentes_vigia','agentes_leitura'] LOOP
        IF NOT has_column_privilege(r, 'agentes.alarme_evento', 'destino', 'INSERT')
           OR NOT has_column_privilege(r, 'agentes.alarme_evento', 'tipo', 'INSERT') THEN
            RAISE EXCEPTION '% sem INSERT em destino/tipo. Nada foi gravado.', r;
        END IF;
    END LOOP;
    FOREACH r IN ARRAY ARRAY['patricia_leitura','larissa_leitura'] LOOP
        IF has_column_privilege(r, 'agentes.alarme_evento', 'destino', 'INSERT') THEN
            RAISE EXCEPTION '% pode gravar destino. Nada foi gravado.', r;
        END IF;
    END LOOP;
    FOREACH r IN ARRAY ARRAY['agentes_vigia','agentes_leitura','patricia_leitura','larissa_leitura'] LOOP
        IF has_table_privilege(r, 'agentes.alarme_evento', 'UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN')
           OR has_any_column_privilege(r, 'agentes.alarme_evento', 'UPDATE, REFERENCES')
           OR has_column_privilege(r, 'agentes.alarme_evento', 'id', 'INSERT') THEN
            RAISE EXCEPTION '% pode alterar/apagar evento de alarme ou escolher o id. Nada foi gravado.', r;
        END IF;
    END LOOP;
    -- o robô continua sem poder responder alarme
    IF has_column_privilege('agentes_vigia', 'agentes.alarme_evento', 'resposta', 'INSERT')
       OR has_column_privilege('agentes_vigia', 'agentes.alarme_evento', 'prazo', 'INSERT')
       OR has_column_privilege('agentes_vigia', 'agentes.alarme_evento', 'responde_a', 'INSERT') THEN
        RAISE EXCEPTION 'agentes_vigia pode gravar coluna de resposta. Nada foi gravado.';
    END IF;

    -- 5d. o histórico continua válido (nenhuma linha fora das regras novas)
    IF EXISTS (SELECT 1 FROM agentes.alarme_evento
                WHERE destino IS NOT NULL AND tipo NOT IN ('cobranca','escalado')) THEN
        RAISE EXCEPTION 'evento antigo com destino fora do desenho. Nada foi gravado.';
    END IF;

    RAISE NOTICE 'OK supervisor: 3 tipos de evento novos (cobranca, escalado, instavel), coluna destino, gatilho com a regra do supervisor; ninguém altera/apaga.';
END
$$;

COMMIT;

-- =============================================================================
-- CONFERÊNCIA À PARTE (só leitura; pode rodar a qualquer hora, inclusive pela
-- chave agentes_leitura com nala_sql.py):
--   SELECT tipo, count(*) FROM agentes.alarme_evento GROUP BY 1 ORDER BY 1;
--   -- depois do 1º dia útil com o robô: as cobranças do dia, por destino
--   SELECT destino, count(*) FROM agentes.alarme_evento
--    WHERE tipo = 'cobranca'
--      AND (criado_em AT TIME ZONE 'America/Sao_Paulo')::date = (now() AT TIME ZONE 'America/Sao_Paulo')::date
--    GROUP BY 1;
-- PASSO SEGUINTE, no PC do Thiago (chave agentes_leitura):
--     python C:\Users\thiag\Nala-Analises\mural.py provar
-- =============================================================================
