-- =============================================================================
-- BASE DOS AGENTES — GERENTES AUTOMÁTICOS (Comercial, Operacional, Crescimento)
-- (aprovado pelo Thiago em 11/12/2026 via [MESTRE]; frente [BASE GERENTES];
--  3 gerências: decisão no mural #283)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_gerentes.sql
--          (até o merge: C:\Users\thiag\Sistema-nala-gerentes\sql\agentes_gerentes.sql)
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez (os blocos DO $$
--             têm ';' dentro).
-- QUANDO: DEPOIS do agentes_supervisor.sql (aplicado em 11/12/2026) e ANTES do
--         merge do gerentes.py na main. Fora da janela dos coletores (04:00 a
--         06:30) e do robô do vigia (08:00 a 08:15 e 10:00 a 10:15), horário de
--         Brasília.
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\agentes_gerentes_DESFAZER.sql
-- ATENÇÃO: se um dia a Fase 1b ou a 3b (ou o DESFAZER delas) for rodada de novo,
--   ela volta o gatilho do mural e/ou tira o INSERT das 3 colunas. Rode o
--   agentes_supervisor.sql e depois ESTE arquivo de novo.
--
-- POR QUÊ
--   Hoje o robô (agentes_vigia) só escreve 'aviso' no mural, sempre como
--   'Vigia'. O gerentes.py leva a pauta da diretoria como PENDÊNCIA no mural,
--   atualiza quando piora e fecha quando os alarmes foram respondidos.
--
-- O QUE FAZ
--   1. Gatilho agentes.mural_carimbar: tudo igual à Fase 3b, e o robô passa a poder,
--      SÓ com de = 'Gerente Comercial', 'Gerente Operacional' ou
--      'Gerente Crescimento':
--        a) abrir pendência com dono (sem prazo, sem responder a ninguém);
--        b) responder a uma pendência DO MESMO gerente aberta pelo robô ou pelo
--           Mestre, sem status (atualização) ou com status 'feita' (fechar);
--        c) mandar aviso com o nome do gerente.
--      Com qualquer outro nome continua só 'aviso', carimbado como 'Vigia'.
--   2. INSERT nas colunas dono, responde_a e status do mural para
--      agentes_vigia. NÃO ganha prazo. Nada de UPDATE/DELETE. Nada novo de leitura.
--   3. Confere tudo no fim. Desvio => ERRO => nada fica gravado.
--
-- O QUE NÃO FAZ: não muda nada para as pessoas (Thiago, Patricia, Larissa); não
-- grava mensagem nem configuração; não mexe em login/senha.
--
-- É SEGURO RODAR DE NOVO.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- 0. Pré-condições ------------------------------------------------------------------
DO $$
BEGIN
    IF to_regclass('agentes.mural') IS NULL
       OR to_regprocedure('agentes.mural_carimbar()') IS NULL THEN
        RAISE EXCEPTION 'agentes.mural ou o gatilho dele não existe (faltam as Fases 1b/3b). Nada foi aplicado.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentes_vigia')
       OR NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentes_leitura') THEN
        RAISE EXCEPTION 'papel agentes_vigia ou agentes_leitura não existe (falta a Fase 3b). Nada foi aplicado.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                    WHERE table_schema = 'agentes' AND table_name = 'alarme_evento'
                      AND column_name = 'destino') THEN
        RAISE EXCEPTION 'falta o agentes_supervisor.sql (roda antes deste). Nada foi aplicado.';
    END IF;
END
$$;

-- 1. Gatilho do mural (Fase 3b + regra dos gerentes) ----------------------------------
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
    IF session_user = 'agentes_vigia' THEN
        IF NEW.prazo IS NOT NULL THEN
            RAISE EXCEPTION 'o robô não dá prazo no mural' USING ERRCODE = 'check_violation';
        END IF;
        IF coalesce(NEW.de, '') IN ('Gerente Comercial','Gerente Operacional','Gerente Crescimento') THEN
            -- gerentes.py: pauta da diretoria
            IF NEW.tipo = 'pendencia' AND NEW.dono IS NOT NULL
               AND NEW.responde_a IS NULL AND NEW.status IS NULL THEN
                NULL;   -- pauta nova
            ELSIF NEW.tipo = 'resposta' AND NEW.dono IS NULL
                  AND (NEW.status IS NULL OR NEW.status = 'feita')
                  AND EXISTS (SELECT 1 FROM agentes.mural p
                               WHERE p.id = NEW.responde_a AND p.tipo = 'pendencia' AND p.de = NEW.de
                                 AND p.autor IN ('agentes_vigia','agentes_leitura')) THEN
                NULL;   -- atualiza ou fecha a própria pauta
            ELSIF NEW.tipo = 'aviso' AND NEW.responde_a IS NULL
                  AND NEW.status IS NULL AND NEW.dono IS NULL THEN
                NULL;   -- aviso do dia / semanal
            ELSE
                RAISE EXCEPTION 'o gerente só abre, atualiza ou fecha a própria pauta, ou manda aviso'
                    USING ERRCODE = 'check_violation';
            END IF;
        ELSE
            IF NEW.tipo <> 'aviso' OR NEW.responde_a IS NOT NULL
               OR NEW.status IS NOT NULL OR NEW.dono IS NOT NULL THEN
                RAISE EXCEPTION 'o robô só escreve aviso no mural' USING ERRCODE = 'check_violation';
            END IF;
            NEW.de := 'Vigia';
        END IF;
    END IF;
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

-- 2. Permissão: só as 3 colunas novas do robô ------------------------------------------
GRANT INSERT (dono, responde_a, status) ON agentes.mural TO agentes_vigia;

-- 3. Conferência --------------------------------------------------------------------
DO $$
DECLARE
    r     text;
    c     text;
    def   text;
    cols  text;
BEGIN
    -- 3a. gatilho com as regras novas e as antigas, ligado
    SELECT pg_get_functiondef('agentes.mural_carimbar()'::regprocedure) INTO def;
    IF def NOT LIKE '%Gerente Crescimento%' OR def NOT LIKE '%o robô só escreve aviso no mural%'
       OR def NOT LIKE '%o robô não dá prazo no mural%'
       OR def NOT LIKE '%status só vale em resposta a uma pendência%'
       OR def NOT LIKE '%session_user%' THEN
        RAISE EXCEPTION 'gatilho do mural sem as regras. Nada foi gravado.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_trigger t
                    WHERE t.tgrelid = 'agentes.mural'::regclass AND NOT t.tgisinternal
                      AND t.tgfoid = 'agentes.mural_carimbar()'::regprocedure AND t.tgenabled = 'O') THEN
        RAISE EXCEPTION 'gatilho do mural ausente ou desligado. Nada foi gravado.';
    END IF;

    -- 3b. o robô grava EXATAMENTE estas colunas no mural (sem id e sem prazo)
    SELECT string_agg(a.attname, ',' ORDER BY a.attname) INTO cols
      FROM pg_attribute a
     WHERE a.attrelid = 'agentes.mural'::regclass AND a.attnum > 0 AND NOT a.attisdropped
       AND has_column_privilege('agentes_vigia', 'agentes.mural', a.attname, 'INSERT');
    IF cols IS DISTINCT FROM
       'anuncio,assunto,autor,criado_em,de,dono,loja,marketplace,para,responde_a,sku,status,texto,tipo' THEN
        RAISE EXCEPTION 'colunas do robô no mural fora do desenho: %. Nada foi gravado.', cols;
    END IF;

    -- 3c. as pessoas continuam gravando pendência; ninguém altera nem apaga
    FOREACH r IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura'] LOOP
        FOREACH c IN ARRAY ARRAY['dono','responde_a','status','prazo'] LOOP
            IF NOT has_column_privilege(r, 'agentes.mural', c, 'INSERT') THEN
                RAISE EXCEPTION '% perdeu o INSERT em %. Nada foi gravado.', r, c;
            END IF;
        END LOOP;
    END LOOP;
    FOREACH r IN ARRAY ARRAY['agentes_vigia','agentes_leitura','patricia_leitura','larissa_leitura'] LOOP
        IF has_table_privilege(r, 'agentes.mural', 'UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN')
           OR has_any_column_privilege(r, 'agentes.mural', 'UPDATE, REFERENCES')
           OR has_column_privilege(r, 'agentes.mural', 'id', 'INSERT') THEN
            RAISE EXCEPTION '% pode alterar/apagar o mural ou escolher o id. Nada foi gravado.', r;
        END IF;
    END LOOP;

    RAISE NOTICE 'OK gerentes: o robô abre, atualiza e fecha só a pauta dos 3 gerentes, sem prazo; ninguém altera/apaga.';
END
$$;

COMMIT;

-- =============================================================================
-- CONFERÊNCIA À PARTE (só leitura; nala_sql.py, chave agentes_leitura):
--   SELECT has_column_privilege('agentes_vigia','agentes.mural','dono','INSERT')  AS dono_sim,
--          has_column_privilege('agentes_vigia','agentes.mural','prazo','INSERT') AS prazo_nao;
--   -- esperado: true, false
--   -- depois da 1ª rodada com escalado:
--   SELECT id, de, dono, assunto FROM agentes.mural
--    WHERE tipo = 'pendencia' AND de LIKE 'Gerente %' ORDER BY id;
-- PASSO SEGUINTE, depois do merge, no GitHub do nala-analises:
--   Actions > Vigia diário > Run workflow > modo "provar" (chave do robô): PROVA OK.
--   Entre este SQL e o merge, o "provar" antigo acusa 1 teste ERRADO ("mural:
--   responder mensagem": a recusa passa a vir do gatilho). É esperado.
-- =============================================================================
