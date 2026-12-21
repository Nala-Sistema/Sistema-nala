-- DESFAZER de restricao_c58.sql (tira a tabela de restrições por item da frente C58)
-- Projeto Neon: "Gestão Marketplaces" (still-shape-14526725) · branch: production · db: neondb
-- Credencial: neondb_owner, no SQL Editor do Neon (console.neon.tech)
-- Caminho: C:\Users\thiag\Sistema-nala\sql\restricao_c58_DESFAZER.sql
-- Não toca em classificacao, mural, limite nem em nenhum outro objeto.
-- ATENÇÃO: apaga as restrições já gravadas (o schema agentes é só de acréscimo; o DESFAZER é a única
-- exceção). Antes, se houver linhas, guardar a lista:  SELECT * FROM agentes.restricao ORDER BY id;
-- O código (restricoes.py) funciona sem a tabela: avisa e segue só com a classificação.

BEGIN;

DO $$
BEGIN
    RAISE NOTICE 'Apagando agentes.restricao com % linha(s).',
        coalesce((SELECT count(*) FROM agentes.restricao), 0);
EXCEPTION WHEN undefined_table THEN
    RAISE NOTICE 'agentes.restricao já não existe.';
END
$$;

DROP VIEW IF EXISTS agentes.vw_restricao_atual;
DROP TRIGGER IF EXISTS tg_restricao_carimbar ON agentes.restricao;
DROP TABLE IF EXISTS agentes.restricao;          -- leva junto a sequência restricao_id_seq
DROP FUNCTION IF EXISTS agentes.restricao_carimbar();

DO $$
BEGIN
    IF to_regclass('agentes.restricao') IS NOT NULL OR to_regclass('agentes.vw_restricao_atual') IS NOT NULL
       OR to_regprocedure('agentes.restricao_carimbar()') IS NOT NULL THEN
        RAISE EXCEPTION 'sobrou objeto da restrição. Nada foi desfeito.';
    END IF;
    RAISE NOTICE 'OK: restrição desfeita.';
END
$$;

COMMIT;
