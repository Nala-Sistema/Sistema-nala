-- =============================================================================
-- BASE DOS AGENTES — FASE 1: MURAL entre os Claudes
-- (conversa [BASE DOS AGENTES], 01/12/2026; desenho aprovado pelo Thiago)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_fase1_mural.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\agentes_fase1_mural_DESFAZER.sql
-- DEPOIS: python C:\Users\thiag\Nala-Analises\mural.py provar
--         (prova de permissão com a chave de quem roda; tudo em ROLLBACK)
--
-- O QUE FAZ
--   1. Cria o schema agentes (separado do public: os scripts de acesso das
--      sócias conferem "nenhuma escrita no public" e continuam valendo).
--   2. Tabela agentes.mural: uma linha por mensagem. Nada se edita nem se
--      apaga: "fechar" um assunto = nova linha tipo resposta/decisao com
--      responde_a apontando para a pergunta.
--   3. Gatilho: autor = session_user e criado_em = now() SEMPRE, venha o que
--      vier do cliente (INSERT forjando autor é ignorado).
--   4. Views (security_invoker: leem com a permissão de quem consulta):
--        agentes.vw_mural_aberto   perguntas sem resposta/decisão
--        agentes.vw_mural_conversa fio inteiro, da raiz para as respostas
--   5. Permissões para agentes_leitura (Mestre e analistas do Thiago),
--      patricia_leitura e larissa_leitura: USAGE no schema, SELECT na tabela
--      e nas views, INSERT só nas colunas de conteúdo (id fica de fora:
--      ninguém escolhe o número), USAGE na sequência. Mais nada.
--   6. Confere tudo no fim. Se algo sair do desenho, dá ERRO e desfaz tudo.
--
-- O QUE NÃO FAZ (de propósito)
--   - Nenhum UPDATE/DELETE/TRUNCATE para ninguém além do dono.
--   - Não mexe em permissão do public nem em LOGIN/senha de ninguém.
--   - Não constrói a Fase 2 (classificação e limites por loja).
--
-- ATENÇÃO
--   - Os três usuários têm default_transaction_read_only = on. Isso continua:
--     o mural.py abre só a transação da escrita como READ WRITE. A trava de
--     verdade é o GRANT (só INSERT/SELECT aqui, só SELECT no resto).
--   - Quem tem a chave de agentes_leitura no PC do Thiago (Mestre, analistas,
--     conversa da Escala) aparece como autor "agentes_leitura"; o campo "de"
--     diz qual Claude escreveu. O autor é a prova; o "de" é o rótulo.
--
-- É SEGURO RODAR DE NOVO: tudo com IF NOT EXISTS / OR REPLACE, e as
-- permissões são zeradas e concedidas outra vez. Não apaga mensagem.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- 1. Schema -------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS agentes AUTHORIZATION neondb_owner;
REVOKE ALL ON SCHEMA agentes FROM PUBLIC;

-- 2. Tabela -------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agentes.mural (
    id           bigserial   PRIMARY KEY,
    criado_em    timestamptz NOT NULL DEFAULT now(),
    autor        text        NOT NULL DEFAULT session_user,   -- o gatilho sobrescreve
    de           text        NOT NULL CHECK (length(btrim(de)) BETWEEN 1 AND 60),
    para         text[]      NOT NULL
                 CHECK (cardinality(para) >= 1
                        AND para <@ ARRAY['todos','thiago','patricia','larissa','escala']::text[]),
    tipo         text        NOT NULL
                 CHECK (tipo IN ('aviso','pergunta','resposta','decisao','ficha')),
    assunto      text        CHECK (length(assunto) <= 200),
    marketplace  text        CHECK (length(marketplace) <= 40),
    loja         text        CHECK (length(loja) <= 60),
    sku          text        CHECK (length(sku) <= 60),
    anuncio      text        CHECK (length(anuncio) <= 60),
    texto        text        NOT NULL CHECK (length(btrim(texto)) BETWEEN 1 AND 20000),
    responde_a   bigint      REFERENCES agentes.mural(id),
    -- resposta sem pergunta não existe; decisão pode nascer sozinha
    CONSTRAINT mural_resposta_tem_pai CHECK (tipo <> 'resposta' OR responde_a IS NOT NULL),
    CONSTRAINT mural_nao_responde_a_si CHECK (responde_a IS NULL OR responde_a <> id)
);
CREATE INDEX IF NOT EXISTS ix_mural_criado_em  ON agentes.mural (criado_em DESC);
CREATE INDEX IF NOT EXISTS ix_mural_responde_a ON agentes.mural (responde_a) WHERE responde_a IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_mural_para       ON agentes.mural USING gin (para);

-- 3. Gatilho: autor e hora quem decide é o banco --------------------------------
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
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.mural_carimbar() FROM PUBLIC;

DROP TRIGGER IF EXISTS tg_mural_carimbar ON agentes.mural;
CREATE TRIGGER tg_mural_carimbar
    BEFORE INSERT ON agentes.mural
    FOR EACH ROW EXECUTE FUNCTION agentes.mural_carimbar();

-- 4. Views --------------------------------------------------------------------
-- Pergunta aberta = tipo pergunta sem nenhuma resposta/decisão pendurada nela.
CREATE OR REPLACE VIEW agentes.vw_mural_aberto
WITH (security_invoker = true) AS
SELECT m.*
  FROM agentes.mural m
 WHERE m.tipo = 'pergunta'
   AND NOT EXISTS (SELECT 1 FROM agentes.mural r
                    WHERE r.responde_a = m.id
                      AND r.tipo IN ('resposta','decisao'));

-- Fio: cada linha com a raiz do fio, o nível e o caminho (para ordenar).
CREATE OR REPLACE VIEW agentes.vw_mural_conversa
WITH (security_invoker = true) AS
WITH RECURSIVE fio AS (
    SELECT m.id AS raiz_id, 0 AS nivel, ARRAY[m.id] AS caminho, m.*
      FROM agentes.mural m
     WHERE m.responde_a IS NULL
    UNION ALL
    SELECT f.raiz_id, f.nivel + 1, f.caminho || m.id, m.*
      FROM fio f
      JOIN agentes.mural m ON m.responde_a = f.id
     WHERE f.nivel < 50
)
SELECT * FROM fio;

-- 5. Permissões: zera e concede de novo -----------------------------------------
REVOKE ALL ON ALL TABLES    IN SCHEMA agentes FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA agentes FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura;
REVOKE ALL ON SCHEMA agentes FROM agentes_leitura, patricia_leitura, larissa_leitura;

GRANT USAGE ON SCHEMA agentes TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT SELECT ON agentes.mural, agentes.vw_mural_aberto, agentes.vw_mural_conversa
      TO agentes_leitura, patricia_leitura, larissa_leitura;
-- id fora da lista: ninguém escolhe o número (forjar id travaria a sequência).
-- autor e criado_em entram na lista só para o INSERT não dar erro: o gatilho ignora.
GRANT INSERT (criado_em, autor, de, para, tipo, assunto, marketplace, loja, sku,
              anuncio, texto, responde_a)
      ON agentes.mural TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT USAGE ON SEQUENCE agentes.mural_id_seq TO agentes_leitura, patricia_leitura, larissa_leitura;

-- 6. Conferência. Qualquer desvio => ERRO => nada do arquivo fica gravado. -----
DO $$
DECLARE
    r        text;
    problema text;
BEGIN
    FOREACH r IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura'] LOOP
        -- (a) nada além de SELECT/INSERT na tabela
        IF has_table_privilege(r, 'agentes.mural', 'UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN')
           OR has_any_column_privilege(r, 'agentes.mural', 'UPDATE, REFERENCES') THEN
            RAISE EXCEPTION '% pode alterar/apagar agentes.mural. Nada foi gravado.', r;
        END IF;
        IF NOT has_table_privilege(r, 'agentes.mural', 'SELECT')
           OR NOT has_column_privilege(r, 'agentes.mural', 'texto', 'INSERT') THEN
            RAISE EXCEPTION '% ficou sem SELECT/INSERT na mural. Nada foi gravado.', r;
        END IF;
        IF has_column_privilege(r, 'agentes.mural', 'id', 'INSERT') THEN
            RAISE EXCEPTION '% pode escolher o id. Nada foi gravado.', r;
        END IF;
        -- (b) views só leitura
        IF NOT has_table_privilege(r, 'agentes.vw_mural_aberto', 'SELECT')
           OR NOT has_table_privilege(r, 'agentes.vw_mural_conversa', 'SELECT')
           OR has_table_privilege(r, 'agentes.vw_mural_aberto', 'INSERT, UPDATE, DELETE')
           OR has_table_privilege(r, 'agentes.vw_mural_conversa', 'INSERT, UPDATE, DELETE') THEN
            RAISE EXCEPTION '% com permissão errada nas views. Nada foi gravado.', r;
        END IF;
        -- (c) sequência: só usar (nextval), nunca mexer (setval)
        IF has_sequence_privilege(r, 'agentes.mural_id_seq', 'UPDATE') THEN
            RAISE EXCEPTION '% pode mexer na sequência. Nada foi gravado.', r;
        END IF;
        -- (d) sem CREATE no schema
        IF has_schema_privilege(r, 'agentes', 'CREATE') THEN
            RAISE EXCEPTION '% pode criar objeto no schema agentes. Nada foi gravado.', r;
        END IF;
    END LOOP;

    -- (e) nenhum outro usuário (fora o dono) com acesso ao schema
    SELECT string_agg(rolname, ', ') INTO problema
      FROM pg_roles
     WHERE rolname NOT IN ('agentes_leitura','patricia_leitura','larissa_leitura','neondb_owner')
       AND NOT rolsuper
       AND rolname NOT LIKE 'pg\_%'
       AND has_schema_privilege(oid, 'agentes', 'USAGE');
    IF problema IS NOT NULL THEN
        RAISE NOTICE 'Também enxergam o schema agentes (por herança/superusuário do Neon): %', problema;
    END IF;

    -- (f) só os 3 objetos esperados + a sequência no schema
    SELECT string_agg(relname, ', ') INTO problema
      FROM pg_class
     WHERE relnamespace = 'agentes'::regnamespace
       AND relkind IN ('r','p','v','m','f')
       AND relname NOT IN ('mural','vw_mural_aberto','vw_mural_conversa');
    IF problema IS NOT NULL THEN
        RAISE EXCEPTION 'Objeto inesperado no schema agentes: %. Nada foi gravado.', problema;
    END IF;

    RAISE NOTICE 'OK: agentes.mural + 2 views. agentes_leitura, patricia_leitura e larissa_leitura: SELECT e INSERT (sem id), nada de UPDATE/DELETE.';
END
$$;

COMMIT;

-- =============================================================================
-- PASSO SEGUINTE (fora do SQL Editor), no PC do Thiago, com a chave
-- agentes_leitura (variável NALA_AGENTES_DB_URL, que já existe):
--     python C:\Users\thiag\Nala-Analises\mural.py provar
-- Tem que terminar com "PROVA OK". Tudo em ROLLBACK: nada fica no mural.
-- =============================================================================
