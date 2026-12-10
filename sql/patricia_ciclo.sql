-- =============================================================================
-- CHAVE DE GRAVAÇÃO DA PATRICIA PARA O CICLO DE ADS DA SHOPEE: usuário patricia_ciclo
-- (decisão do Thiago 04/12/2026, mural #175: o ciclo semanal de ads da Shopee
--  passa a rodar no PC da Patricia, na assinatura dela; ela valida e grava)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\patricia_ciclo.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- QUANDO: DEPOIS do teste de 07/12 aprovado (ordem do Mestre, 04/12). Antes
--         disso o ciclo dela roda com --teste e não grava nada.
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\patricia_ciclo_DESFAZER.sql
-- DEPOIS: o Thiago, PRESENCIAL no PC da Patricia (entre 08 e 11/12), roda
--           python C:\Nala\Nala-Analises\definir_senha_ciclo.py patricia_ciclo
--         e guarda a URL na variável de USUÁRIO NALA_CICLO_DB_URL dela.
--
-- O QUE FAZ: cria patricia_ciclo NOLOGIN com EXATAMENTE o que o ciclo grava:
--   - INSERT só nas colunas que o log_ads_banco.py e o acoes_ads_banco.py
--     mandam (sem id, gravado_em, gravado_por: os gatilhos ads_log_entrada /
--     ads_acao_entrada carimbam quem e quando; a loja é conferida contra
--     dim_lojas pelo próprio gatilho);
--   - USAGE nas duas sequências (o id vem do DEFAULT);
--   - NADA de SELECT, UPDATE, DELETE, TRUNCATE, em tabela nenhuma.
--     A leitura do ciclo (inclusive a trava "semana já gravada") é pela chave
--     de LEITURA dela, patricia_leitura (NALA_AGENTES_DB_URL).
--   - CONNECTION LIMIT 2, statement_timeout 60s.
-- As views v_ads_log_vigente / v_ads_acao_vigente não filtram por quem gravou:
-- o que ela gravar aparece no Sinais do Dia igual ao do ciclo_ads.
--
-- É SEGURO RODAR DE NOVO (REVOKE ALL e GRANT de novo; confere no fim).
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'patricia_ciclo') THEN
        CREATE ROLE patricia_ciclo NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
                                   NOREPLICATION NOBYPASSRLS NOINHERIT;
    END IF;
END
$$;
ALTER ROLE patricia_ciclo CONNECTION LIMIT 2;
ALTER ROLE patricia_ciclo SET statement_timeout = '60s';
ALTER ROLE patricia_ciclo SET idle_in_transaction_session_timeout = '60s';

REVOKE ALL ON ALL TABLES IN SCHEMA public FROM patricia_ciclo;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM patricia_ciclo;
GRANT USAGE ON SCHEMA public TO patricia_ciclo;

GRANT INSERT (serie, marketplace, loja, ciclo, periodo_ini, periodo_fim, tipo_linha, objeto,
              codigo_anuncio, codigo_inferido, tipo, descricao, linha_original, arquivo_origem,
              linha_no_arquivo, rodada, rodada_em)
    ON public.ads_log_estrategico TO patricia_ciclo;
GRANT INSERT (marketplace, loja, serie, ciclo, periodo_ini, periodo_fim, ordem, objeto, codigo_anuncio,
              sku, nome_produto, acao, dono, numero_esperado, checar_em, linha_original, arquivo_origem,
              rodada, rodada_em)
    ON public.ads_acao TO patricia_ciclo;
GRANT USAGE ON SEQUENCE public.ads_log_estrategico_id_seq, public.ads_acao_id_seq TO patricia_ciclo;

-- Conferência -------------------------------------------------------------------------
DO $$
DECLARE t text; n int;
BEGIN
    IF (SELECT rolcanlogin OR rolsuper OR rolcreaterole OR rolcreatedb OR rolbypassrls
          FROM pg_roles WHERE rolname = 'patricia_ciclo') THEN
        RAISE EXCEPTION 'patricia_ciclo com login ou poder a mais (a senha é pelo script). Nada foi gravado.';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.member
                WHERE r.rolname = 'patricia_ciclo') THEN
        RAISE EXCEPTION 'patricia_ciclo pertence a algum grupo. Nada foi gravado.';
    END IF;
    FOREACH t IN ARRAY ARRAY['public.ads_log_estrategico', 'public.ads_acao'] LOOP
        IF NOT has_any_column_privilege('patricia_ciclo', t, 'INSERT') THEN
            RAISE EXCEPTION 'patricia_ciclo sem INSERT em %. Nada foi gravado.', t;
        END IF;
        IF has_column_privilege('patricia_ciclo', t, 'id', 'INSERT')
           OR has_column_privilege('patricia_ciclo', t, 'gravado_por', 'INSERT')
           OR has_column_privilege('patricia_ciclo', t, 'gravado_em', 'INSERT') THEN
            RAISE EXCEPTION 'patricia_ciclo pode escolher id/gravado_por/gravado_em em %. Nada foi gravado.', t;
        END IF;
    END LOOP;
    -- nada além disso, em schema nenhum
    SELECT count(*) INTO n FROM information_schema.role_table_grants
     WHERE grantee = 'patricia_ciclo';
    IF n > 0 THEN
        RAISE EXCEPTION 'patricia_ciclo tem % privilégio(s) de tabela inteira (deveria ser só por coluna). Nada foi gravado.', n;
    END IF;
    SELECT count(*) INTO n FROM information_schema.column_privileges
     WHERE grantee = 'patricia_ciclo'
       AND (privilege_type <> 'INSERT' OR table_name NOT IN ('ads_log_estrategico', 'ads_acao'));
    IF n > 0 THEN
        RAISE EXCEPTION 'patricia_ciclo tem % privilégio(s) de coluna fora do desenho. Nada foi gravado.', n;
    END IF;
    IF NOT has_sequence_privilege('patricia_ciclo', 'public.ads_log_estrategico_id_seq', 'USAGE')
       OR NOT has_sequence_privilege('patricia_ciclo', 'public.ads_acao_id_seq', 'USAGE') THEN
        RAISE EXCEPTION 'patricia_ciclo sem USAGE nas sequências. Nada foi gravado.';
    END IF;
    IF has_sequence_privilege('patricia_ciclo', 'public.ads_log_estrategico_id_seq', 'UPDATE')
       OR has_sequence_privilege('patricia_ciclo', 'public.ads_acao_id_seq', 'UPDATE') THEN
        RAISE EXCEPTION 'patricia_ciclo pode mexer nas sequências (setval). Nada foi gravado.';
    END IF;
    IF has_schema_privilege('patricia_ciclo', 'public', 'CREATE') THEN
        RAISE EXCEPTION 'patricia_ciclo pode criar objeto no public. Nada foi gravado.';
    END IF;
    RAISE NOTICE 'patricia_ciclo conferida: só INSERT por coluna em ads_log_estrategico e ads_acao.';
END
$$;

COMMIT;
