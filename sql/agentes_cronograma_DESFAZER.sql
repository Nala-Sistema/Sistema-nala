-- DESFAZER de C:\Users\thiag\Sistema-nala\sql\agentes_cronograma.sql
-- ONDE: projeto Neon "Gestão Marketplaces", branch production, banco neondb.
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor. Colar inteiro.
-- APAGA a tabela do cronograma e o histórico dela. Se já houver carga, o
-- arquivo PARA (para não perder histórico sem querer): para apagar mesmo assim,
-- troque 'nao' por 'sim' na linha do confirma_apagar.
BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$
DECLARE
    confirma_apagar text := 'nao';
    n bigint;
BEGIN
    IF to_regclass('agentes.cronograma') IS NOT NULL THEN
        EXECUTE 'SELECT count(*) FROM agentes.cronograma' INTO n;
        IF n > 0 AND confirma_apagar <> 'sim' THEN
            RAISE EXCEPTION 'o cronograma tem % linha(s). Nada foi apagado (leia o cabeçalho).', n;
        END IF;
    END IF;
END
$$;
DROP VIEW IF EXISTS agentes.vw_cronograma_atual;
DROP TABLE IF EXISTS agentes.cronograma;
DROP FUNCTION IF EXISTS agentes.cronograma_carimbar();
COMMIT;
