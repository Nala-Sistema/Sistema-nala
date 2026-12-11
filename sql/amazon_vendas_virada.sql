-- =============================================================================
-- COLETOR AMAZON — VIRADA: as vendas da Amazon passam a vir da SP-API
-- (decisão do Thiago em 10/12/2026, frente [COLETOR AMAZON], mural #219)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\amazon_vendas_virada.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez.
-- ORDEM: 1) amazon_taxas_vigia.sql  2) ESTE  3) 1ª rodada do coletor com
--        desde=2026-12-09, dias_taxas=60, simular=false.
-- QUANDO: fora da janela dos coletores (04:00 a 06:30, Brasília).
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\amazon_vendas_virada_DESFAZER.sql
--
-- DATA DE CORTE: 09/12/2026 nas 3 lojas (AMZ-LPT, AMZ-Nala, AMZ-Yanni).
--   O último CSV do upload cobre até 08/12 (subido em 10/12 de manhã;
--   conferido no banco: nenhuma linha do upload da Amazon em 09/12 ou depois).
--   Até 08/12: o upload, intocado. De 09/12 em diante: a API.
--
-- O QUE FAZ
--   1. Apaga do painel (fact_vendas_snapshot) as linhas do UPLOAD da Amazon
--      de 09/12 em diante (hoje são 0; é a trava para o caso de alguém subir
--      um CSV de 09/12 antes da virada: sem isso a venda contaria em dobro,
--      porque a linha da API tem outro número de pedido — R5 do auditor).
--   2. Apaga as PENDENTES do upload ainda em aberto (status 'Pendente') de
--      09/12 em diante. As 'Revisado manualmente' ficam.
--   3. dim_fonte_dados: fonte='api', api_desde=2026-12-09 nas 3 lojas. A
--      partir daí o upload da Amazon é RECUSADO pelo app nessas lojas
--      (central_uploads) e o coletor refaz o painel da janela todo dia.
--   4. Confere tudo no fim. Desvio => ERRO => nada fica gravado.
-- =============================================================================

BEGIN;

SET LOCAL lock_timeout = '5s';

-- 0. Pré-condições
DO $$
BEGIN
    IF to_regclass('public.fact_pedidos_itens_amazon') IS NULL THEN
        RAISE EXCEPTION 'falta a fase 1 (amazon_vendas_fase1.sql). Nada foi aplicado.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                    WHERE table_schema = 'public' AND table_name = 'fact_pedidos_itens_amazon'
                      AND column_name = 'taxa_origem') THEN
        RAISE EXCEPTION 'rode antes o amazon_taxas_vigia.sql (o coletor lê as colunas de taxa). Nada foi aplicado.';
    END IF;
    IF (SELECT count(*) FROM dim_fonte_dados
         WHERE marketplace = 'AMAZON' AND assunto = 'vendas'
           AND loja IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni')) <> 3 THEN
        RAISE EXCEPTION 'faltam as 3 lojas Amazon em dim_fonte_dados. Nada foi aplicado.';
    END IF;
    IF NOT has_table_privilege('coletor_vendas', 'public.fact_vendas_snapshot', 'DELETE')
       OR NOT has_table_privilege('coletor_vendas', 'public.fact_vendas_snapshot', 'INSERT') THEN
        RAISE EXCEPTION 'coletor_vendas sem INSERT/DELETE no painel. Nada foi aplicado.';
    END IF;
END
$$;

-- 1 e 2. Linhas do upload a partir do corte
DO $$
DECLARE
    n_snap INT;
    r_snap NUMERIC;
    n_pend INT;
BEGIN
    SELECT count(*), coalesce(sum(valor_venda_efetivo), 0) INTO n_snap, r_snap
      FROM fact_vendas_snapshot
     WHERE loja_origem IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni')
       AND data_venda >= DATE '2026-12-09'
       AND coalesce(arquivo_origem, '') <> 'API';
    DELETE FROM fact_vendas_snapshot
     WHERE loja_origem IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni')
       AND data_venda >= DATE '2026-12-09'
       AND coalesce(arquivo_origem, '') <> 'API';
    DELETE FROM fact_vendas_pendentes
     WHERE loja_origem IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni')
       AND data_venda >= DATE '2026-12-09'
       AND coalesce(arquivo_origem, '') <> 'API'
       AND status = 'Pendente';
    GET DIAGNOSTICS n_pend = ROW_COUNT;
    RAISE NOTICE 'upload apagado a partir de 09/12: % linha(s) do painel (R$ %), % pendente(s) em aberto.',
        n_snap, r_snap, n_pend;
END
$$;

-- 3. Virada
UPDATE dim_fonte_dados
   SET fonte = 'api', api_desde = DATE '2026-12-09',
       observacao = 'Virada em 10/12/2026: vendas pela SP-API (coletar_vendas_amazon.py) desde 09/12/2026; até 08/12 vale o upload.'
 WHERE marketplace = 'AMAZON' AND assunto = 'vendas'
   AND loja IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni');

-- 4. Conferência
DO $$
BEGIN
    IF (SELECT count(*) FROM dim_fonte_dados
         WHERE marketplace = 'AMAZON' AND assunto = 'vendas'
           AND loja IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni')
           AND fonte = 'api' AND api_desde = DATE '2026-12-09'
           AND nome_na_integracao = loja) <> 3 THEN
        RAISE EXCEPTION 'as 3 lojas não ficaram como api desde 09/12. Nada foi gravado.';
    END IF;
    IF EXISTS (SELECT 1 FROM fact_vendas_snapshot
                WHERE loja_origem IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni')
                  AND data_venda >= DATE '2026-12-09'
                  AND coalesce(arquivo_origem, '') <> 'API') THEN
        RAISE EXCEPTION 'sobrou linha do upload no painel a partir de 09/12. Nada foi gravado.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM fact_vendas_snapshot
                    WHERE loja_origem IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni')
                      AND data_venda = DATE '2026-12-08') THEN
        RAISE EXCEPTION 'o upload até 08/12 sumiu do painel. Nada foi gravado.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_trigger
                    WHERE tgname = 'trg_snapshot_so_api'
                      AND tgrelid = 'public.fact_vendas_snapshot'::regclass
                      AND tgenabled <> 'D') THEN
        RAISE EXCEPTION 'gatilho trg_snapshot_so_api ausente ou desligado. Nada foi gravado.';
    END IF;
    RAISE NOTICE 'Virada Amazon conferida: 3 lojas pela API desde 09/12/2026; upload intacto até 08/12.';
END
$$;

COMMIT;

-- =============================================================================
-- CONFERÊNCIA DEPOIS DA 1ª RODADA DO COLETOR (rodar à parte, só leitura):
--   SELECT loja_origem, data_venda, arquivo_origem, logistica,
--          sum(quantidade) un, sum(valor_venda_efetivo) receita,
--          round(100 * sum(margem_total) / nullif(sum(valor_venda_efetivo), 0), 1) margem_pct
--     FROM fact_vendas_snapshot
--    WHERE loja_origem IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni')
--      AND data_venda BETWEEN DATE '2026-12-07' AND DATE '2026-12-10'
--    GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 4;
-- Esperado: até 08/12 só arquivo do upload; 09/12 em diante só 'API'.
-- =============================================================================
