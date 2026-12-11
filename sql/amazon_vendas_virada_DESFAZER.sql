-- =============================================================================
-- DESFAZER da VIRADA AMAZON (volta as 3 lojas para o upload)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\amazon_vendas_virada_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- SÓ SE O MESTRE PEDIR.
--
-- ANTES: tirar o job do coletor Amazon do cron-job.org (senão ele só registra
-- "pula: fonte=upload" e não mexe no painel — inofensivo, mas desnecessário).
-- DEPOIS: subir de novo os CSVs da Amazon de 09/12 em diante pelo app (o
-- painel fica SEM a Amazon desses dias até o upload). A tabela bruta e a taxa
-- real continuam (desfazer as fases antes, se o Mestre pedir, com os DESFAZER
-- de amazon_taxas_vigia e amazon_vendas_fase1).
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

DO $$
DECLARE
    n_snap INT;
    n_pend INT;
BEGIN
    DELETE FROM fact_vendas_snapshot
     WHERE loja_origem IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni')
       AND arquivo_origem = 'API';
    GET DIAGNOSTICS n_snap = ROW_COUNT;
    DELETE FROM fact_vendas_pendentes
     WHERE loja_origem IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni')
       AND arquivo_origem = 'API'
       AND status = 'Pendente';
    GET DIAGNOSTICS n_pend = ROW_COUNT;
    RAISE NOTICE 'apagado da API: % linha(s) do painel, % pendente(s) em aberto.', n_snap, n_pend;
END
$$;

UPDATE dim_fonte_dados
   SET fonte = 'upload', api_desde = NULL,
       observacao = 'Virada desfeita: volta ao upload (subir os CSVs desde 09/12/2026).'
 WHERE marketplace = 'AMAZON' AND assunto = 'vendas'
   AND loja IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni');

DO $$
BEGIN
    IF (SELECT count(*) FROM dim_fonte_dados
         WHERE marketplace = 'AMAZON' AND assunto = 'vendas'
           AND loja IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni')
           AND fonte = 'upload' AND api_desde IS NULL) <> 3 THEN
        RAISE EXCEPTION 'as 3 lojas não voltaram para upload. Nada foi desfeito.';
    END IF;
    IF EXISTS (SELECT 1 FROM fact_vendas_snapshot
                WHERE loja_origem IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni')
                  AND arquivo_origem = 'API') THEN
        RAISE EXCEPTION 'sobrou linha da API no painel. Nada foi desfeito.';
    END IF;
    RAISE NOTICE 'Virada Amazon desfeita: 3 lojas no upload. Subir os CSVs de 09/12 em diante.';
END
$$;

COMMIT;
