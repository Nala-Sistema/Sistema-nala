-- =============================================================================
-- BASE DOS AGENTES — CRONOGRAMA DO ESCRITÓRIO VIRTUAL
-- (decisão do Thiago em 11/12/2026, mural #283, item 5)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_cronograma.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez (os blocos DO $$
--             têm ';' dentro). A última linha mostra "cronograma ok".
-- QUANDO: fora de 04:00 a 06:30 e de 08:00 a 08:15 (horário de Brasília).
-- PRÉ-REQUISITO: Fases 1 a 3b já rodadas (schema agentes e os 4 papéis).
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\agentes_cronograma_DESFAZER.sql
-- DEPOIS (PC do Thiago, chave agentes_leitura): o Mestre faz a carga inicial:
--     python C:\Users\thiag\Nala-Analises\cronograma.py carga --arquivo ... --confirmar
-- ATENÇÃO: a conferência das Fases 3a/3b para com "Objeto inesperado no schema
--   agentes" se elas forem rodadas de novo (já é assim desde a visão da Amazon).
--   Se um dia precisar, atualize antes a lista de objetos delas.
--
-- O QUE FAZ
--   1. agentes.cronograma: 1 linha = 1 mudança de um item (append-only, nada se
--      apaga). A situação do item é a ÚLTIMA linha dele.
--   2. agentes.vw_cronograma_atual: última linha de cada item + atrasado
--      (prazo vencido) + falta_antes (dependências que ainda não ficaram prontas).
--   3. Quem lê: Mestre, Claudes das sócias e o robô. Quem grava: só o Mestre
--      (agentes_leitura). Ninguém altera nem apaga.
--   4. Confere tudo no fim. Desvio => ERRO => nada fica gravado.
-- É SEGURO RODAR DE NOVO.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- 0. Pré-condições ------------------------------------------------------------------
DO $$
DECLARE r text;
BEGIN
    IF to_regnamespace('agentes') IS NULL THEN
        RAISE EXCEPTION 'schema agentes não existe. Nada foi aplicado.';
    END IF;
    FOREACH r IN ARRAY ARRAY['agentes_leitura','agentes_vigia','patricia_leitura','larissa_leitura'] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
            RAISE EXCEPTION 'papel % não existe. Nada foi aplicado.', r;
        END IF;
    END LOOP;
END
$$;

-- 1. Tabela -------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agentes.cronograma (
    id           bigserial   PRIMARY KEY,
    criado_em    timestamptz NOT NULL DEFAULT now(),
    autor        text        NOT NULL DEFAULT session_user,
    de           text        NOT NULL CHECK (length(btrim(de)) BETWEEN 1 AND 60),
    item         text        NOT NULL CHECK (item ~ '^[A-Z][0-9]{1,3}[a-z]?$'),
    ordem        integer     CHECK (ordem BETWEEN 1 AND 999),
    titulo       text        NOT NULL CHECK (length(btrim(titulo)) BETWEEN 3 AND 120),
    descricao    text        CHECK (length(descricao) <= 1000),
    tipo         text        NOT NULL CHECK (tipo IN ('construcao','decisao','marco')),
    gerencia     text        NOT NULL CHECK (gerencia IN ('comercial','operacional','crescimento','base','diretoria','todas')),
    sala         text        CHECK (length(sala) <= 60),
    sessao       text        CHECK (length(sessao) <= 80),
    pessoa       text        CHECK (pessoa IN ('thiago','patricia','larissa','andre','mestre','escala')),
    status       text        NOT NULL CHECK (status IN ('falta','em_construcao','esperando_thiago','pronto','pausado','cancelado')),
    prazo        date,
    prazo_origem text        CHECK (prazo_origem IN ('dado','sugerido')),
    depende_de   text[]      NOT NULL DEFAULT '{}',
    branch       text        CHECK (length(branch) <= 200),
    fonte        text        CHECK (length(fonte) <= 300),
    nota         text        CHECK (length(nota) <= 1000),
    CONSTRAINT cronograma_prazo_com_origem CHECK ((prazo IS NULL) = (prazo_origem IS NULL)),
    CONSTRAINT cronograma_dependencias CHECK (
        cardinality(depende_de) <= 20
        AND array_position(depende_de, NULL) IS NULL
        AND array_position(depende_de, '') IS NULL
        AND array_to_string(depende_de, ',') ~ '^([A-Z][0-9]{1,3}[a-z]?(,[A-Z][0-9]{1,3}[a-z]?)*)?$'
        AND NOT (item = ANY (depende_de)))
);
CREATE INDEX IF NOT EXISTS ix_cronograma_item ON agentes.cronograma (item, id DESC);

-- 2. Gatilho: autor e hora são do banco, não de quem grava ----------------------------
CREATE OR REPLACE FUNCTION agentes.cronograma_carimbar()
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
REVOKE ALL ON FUNCTION agentes.cronograma_carimbar() FROM PUBLIC;
DROP TRIGGER IF EXISTS tg_cronograma_carimbar ON agentes.cronograma;
CREATE TRIGGER tg_cronograma_carimbar
    BEFORE INSERT ON agentes.cronograma
    FOR EACH ROW EXECUTE FUNCTION agentes.cronograma_carimbar();

-- 3. Situação atual -------------------------------------------------------------------
CREATE OR REPLACE VIEW agentes.vw_cronograma_atual WITH (security_invoker = true) AS
WITH ult AS (
    SELECT DISTINCT ON (c.item) c.*
      FROM agentes.cronograma c
     ORDER BY c.item, c.id DESC
)
SELECT u.item, u.ordem, u.titulo, u.descricao, u.tipo, u.gerencia, u.sala, u.sessao,
       u.pessoa, u.status, u.prazo, u.prazo_origem, u.depende_de,
       ARRAY(SELECT d.x FROM unnest(u.depende_de) WITH ORDINALITY AS d(x, n)
              WHERE NOT EXISTS (SELECT 1 FROM ult p
                                 WHERE p.item = d.x AND p.status IN ('pronto','cancelado'))
              ORDER BY d.n) AS falta_antes,
       (u.prazo < (now() AT TIME ZONE 'America/Sao_Paulo')::date
        AND u.status NOT IN ('pronto','pausado','cancelado')) IS TRUE AS atrasado,
       u.branch, u.fonte, u.nota, u.de, u.criado_em AS atualizado_em, u.id
  FROM ult u;

-- 4. Permissões -----------------------------------------------------------------------
REVOKE ALL ON agentes.cronograma, agentes.vw_cronograma_atual
    FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;
REVOKE ALL ON SEQUENCE agentes.cronograma_id_seq
    FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;
GRANT SELECT ON agentes.cronograma, agentes.vw_cronograma_atual
    TO agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;
GRANT INSERT (de, item, ordem, titulo, descricao, tipo, gerencia, sala, sessao, pessoa, status,
              prazo, prazo_origem, depende_de, branch, fonte, nota)
    ON agentes.cronograma TO agentes_leitura;
GRANT USAGE ON SEQUENCE agentes.cronograma_id_seq TO agentes_leitura;

-- 5. Conferência ----------------------------------------------------------------------
DO $$
DECLARE r text;
BEGIN
    FOREACH r IN ARRAY ARRAY['agentes_leitura','agentes_vigia','patricia_leitura','larissa_leitura'] LOOP
        IF NOT has_table_privilege(r, 'agentes.vw_cronograma_atual', 'SELECT')
           OR NOT has_table_privilege(r, 'agentes.cronograma', 'SELECT') THEN
            RAISE EXCEPTION '% não lê o cronograma. Nada foi gravado.', r;
        END IF;
        IF has_table_privilege(r, 'agentes.cronograma', 'UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER')
           OR has_any_column_privilege(r, 'agentes.cronograma', 'UPDATE, REFERENCES') THEN
            RAISE EXCEPTION '% pode alterar/apagar o cronograma. Nada foi gravado.', r;
        END IF;
        IF r <> 'agentes_leitura' AND has_any_column_privilege(r, 'agentes.cronograma', 'INSERT') THEN
            RAISE EXCEPTION '% pode gravar no cronograma. Nada foi gravado.', r;
        END IF;
    END LOOP;
    IF NOT has_column_privilege('agentes_leitura', 'agentes.cronograma', 'item', 'INSERT')
       OR has_column_privilege('agentes_leitura', 'agentes.cronograma', 'id', 'INSERT')
       OR has_column_privilege('agentes_leitura', 'agentes.cronograma', 'autor', 'INSERT') THEN
        RAISE EXCEPTION 'permissão de gravação do Mestre errada. Nada foi gravado.';
    END IF;
    IF has_table_privilege('public', 'agentes.cronograma', 'SELECT') THEN
        RAISE EXCEPTION 'PUBLIC lê o cronograma. Nada foi gravado.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = 'agentes.cronograma'::regclass
                      AND tgname = 'tg_cronograma_carimbar' AND tgenabled = 'O') THEN
        RAISE EXCEPTION 'gatilho do cronograma ausente. Nada foi gravado.';
    END IF;
END
$$;

COMMIT;

SELECT 'cronograma ok: ' || count(*) || ' item(ns) na tabela' AS resultado
  FROM agentes.vw_cronograma_atual;
