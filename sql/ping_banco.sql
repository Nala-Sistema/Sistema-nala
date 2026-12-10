-- =============================================================================
-- VIGIA DO BANCO ACORDADO (vigia B3, sala Base): usuário ping_banco
-- (Mestre 07/12/2026: em 05/12 o compute dormiu ~09h BRT e não acordou nas conexões
--  da Patricia até as 19h; ninguém ficou sabendo)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\ping_banco.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\ping_banco_DESFAZER.sql
-- DEPOIS: o Thiago roda no PC dele
--           python C:\Users\thiag\Nala-Analises-dev\definir_senha_ping.py
--         (até o merge dev->main o script só existe no Nala-Analises-dev; depois, Nala-Analises)
--         e cola a URL que fica na área de transferência SÓ no cabeçalho
--         Neon-Connection-String do job do cron-job.org.
--
-- O QUE FAZ: cria ping_banco NOLOGIN (a senha e o login vêm pelo script) que só
-- serve para o cron-job.org mandar "SELECT 1" pelo HTTP do Neon, de hora em hora,
-- das 07h às 22h BRT. Se falhar, o cron-job.org manda e-mail ao Thiago.
--   - NENHUM GRANT. SELECT 1 não precisa de nada. O que ela herda de PUBLIC:
--     CONNECT/TEMP no neondb e USAGE no schema public (ver nomes, não dados).
--   - CONNECTION LIMIT 2 (auditor R2: o proxy HTTP do Neon guarda conexão ociosa
--     por alguns minutos; com 1 poderia dar falso alarme), só leitura por padrão,
--     statement_timeout 5s.
--   - RISCO ACEITO (auditor R1): ela mesma pode mudar esses padrões, criar tabela
--     TEMP e trocar a própria senha. Com a credencial vazada dá para gastar compute
--     e ver o catálogo (nomes, código de função), NUNCA dado de tabela. Trocar a
--     senha derruba o ping, e isso vira e-mail.
--   - A conferência no fim para se ela puder ler tabela/view, chamar função
--     SECURITY DEFINER que não seja de gatilho, ou criar objeto.
--
-- É SEGURO RODAR DE NOVO, antes ou depois do script (REVOKE ALL e confere no fim;
-- o login que o script liga não trava a conferência).
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ping_banco') THEN
        CREATE ROLE ping_banco NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
                               NOREPLICATION NOBYPASSRLS NOINHERIT;
    END IF;
END
$$;
ALTER ROLE ping_banco CONNECTION LIMIT 2;
ALTER ROLE ping_banco SET default_transaction_read_only = on;
ALTER ROLE ping_banco SET statement_timeout = '5s';
ALTER ROLE ping_banco SET idle_in_transaction_session_timeout = '10s';

-- nada além do que PUBLIC já tem
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM ping_banco;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM ping_banco;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA public FROM ping_banco;
REVOKE ALL ON SCHEMA public FROM ping_banco;
REVOKE ALL ON SCHEMA agentes FROM ping_banco;
REVOKE ALL ON ALL TABLES IN SCHEMA agentes FROM ping_banco;

-- Conferência -------------------------------------------------------------------------
DO $$
DECLARE qtd int; lista text;   -- "qtd", não "n": n é o apelido do pg_namespace nas consultas abaixo
BEGIN
    -- o login NÃO entra aqui: depois do script ele fica ligado e rodar de novo tem de passar (auditor R4)
    IF (SELECT rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls
          FROM pg_roles WHERE rolname = 'ping_banco') THEN
        RAISE EXCEPTION 'ping_banco com poder a mais. Nada foi gravado.';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.member
                WHERE r.rolname = 'ping_banco') THEN
        RAISE EXCEPTION 'ping_banco pertence a algum grupo. Nada foi gravado.';
    END IF;
    -- nenhuma tabela, view ou sequência legível/gravável (inclusive o que vier de PUBLIC)
    -- (auditor R3: inclui grant por coluna, TRUNCATE/TRIGGER/REFERENCES e USAGE de sequência)
    SELECT count(*), string_agg(n.nspname || '.' || c.relname, ', ') INTO qtd, lista
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE c.relkind IN ('r', 'v', 'm', 'p', 'f', 'S')
       AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname NOT LIKE 'pg_toast%'
       AND (has_table_privilege('ping_banco', c.oid, 'SELECT')
            OR has_table_privilege('ping_banco', c.oid, 'INSERT')
            OR has_table_privilege('ping_banco', c.oid, 'UPDATE')
            OR has_table_privilege('ping_banco', c.oid, 'DELETE')
            OR has_table_privilege('ping_banco', c.oid, 'TRUNCATE')
            OR has_table_privilege('ping_banco', c.oid, 'TRIGGER')
            OR has_table_privilege('ping_banco', c.oid, 'REFERENCES')
            OR (c.relkind <> 'S' AND has_any_column_privilege('ping_banco', c.oid, 'SELECT'))
            OR (c.relkind <> 'S' AND has_any_column_privilege('ping_banco', c.oid, 'INSERT'))
            OR (c.relkind <> 'S' AND has_any_column_privilege('ping_banco', c.oid, 'UPDATE'))
            OR (c.relkind = 'S' AND has_sequence_privilege('ping_banco', c.oid, 'USAGE')));
    IF qtd > 0 THEN
        RAISE EXCEPTION 'ping_banco alcança % tabela(s)/view(s)/sequência(s): %. Nada foi gravado.', qtd, lista;
    END IF;
    -- nenhuma função SECURITY DEFINER chamável (as de gatilho não se chamam direto)
    SELECT count(*), string_agg(n.nspname || '.' || p.proname, ', ') INTO qtd, lista
      FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
     WHERE p.prosecdef AND p.prorettype <> 'trigger'::regtype
       AND n.nspname NOT IN ('pg_catalog', 'information_schema')
       AND has_function_privilege('ping_banco', p.oid, 'EXECUTE');
    IF qtd > 0 THEN
        RAISE EXCEPTION 'ping_banco pode chamar função SECURITY DEFINER: %. Nada foi gravado.', lista;
    END IF;
    IF has_schema_privilege('ping_banco', 'public', 'CREATE')
       OR has_schema_privilege('ping_banco', 'agentes', 'USAGE') THEN
        RAISE EXCEPTION 'ping_banco pode criar no public ou entrar no agentes. Nada foi gravado.';
    END IF;
    RAISE NOTICE 'ping_banco conferida: sem tabela, sem view, sem função SECURITY DEFINER, sem CREATE.';
END
$$;

COMMIT;
