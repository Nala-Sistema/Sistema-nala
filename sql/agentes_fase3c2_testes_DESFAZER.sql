-- =============================================================================
-- DESFAZER da FASE 3c-2 (acompanhamento automático dos testes de escala)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_fase3c2_testes_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- SÓ SE O MESTRE PEDIR.
--
-- ATENÇÃO: APAGA os testes cadastrados e todo o histórico deles (leituras,
-- resultados, aprovações, checagens diárias). Não há outra cópia. Os ALARMES que o vigia dos
-- testes abriu (agentes.alarme, vigia = 'testes') FICAM: o schema é append-only;
-- se precisar, a gestora responde nao_procede.
-- ANTES: tirar o passo "Acompanhar testes" do vigia diário (reverter o merge de
-- feat/testes-3c2 no nala-analises). Se não tirar, o passo falha
-- ("tabela de testes não existe"): o resto do vigia segue, mas a rodada fica vermelha
-- todo dia e a das 10:00 repete.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

DROP VIEW IF EXISTS agentes.vw_teste_ativo;
DROP VIEW IF EXISTS agentes.vw_teste_status;
DROP TABLE IF EXISTS agentes.teste_evento;               -- leva o gatilho, o índice e os GRANTs
DROP TABLE IF EXISTS agentes.teste;
DROP FUNCTION IF EXISTS agentes.teste_evento_carimbar();
DROP FUNCTION IF EXISTS agentes.teste_carimbar();
DROP FUNCTION IF EXISTS agentes.teste_conferir_plano(jsonb);
DROP FUNCTION IF EXISTS agentes.teste_gasto_dia(jsonb);

-- o robô volta a NÃO ler a config de ads (só a 3c-2 usa)
REVOKE SELECT (loja, id_campanha, codigo_campanha, data_captura, roas_objetivo, orcamento_diario,
               status_campanha, detalhe)
    ON public.fact_ads_campanha_config FROM agentes_vigia;

-- a foto de preço também é lida pelo vigia de promoção (vigias_dez_leitura.sql): se
-- aquele arquivo já rodou, a leitura FICA (tirar quebraria o vigia de promoção)
DO $$
BEGIN
    IF has_any_column_privilege('agentes_vigia', 'public.fact_estoque_diario', 'SELECT') THEN
        RAISE NOTICE 'vigias novos instalados: a leitura de fact_preco_anuncio pelo robô fica.';
    ELSE
        REVOKE SELECT (loja, anuncio_id, variacao_id, data, sku, preco_final, promo_tipo, todas_promocoes)
            ON public.fact_preco_anuncio FROM agentes_vigia;
    END IF;
END
$$;

DO $$
BEGIN
    IF to_regclass('agentes.teste') IS NOT NULL OR to_regclass('agentes.teste_evento') IS NOT NULL
       OR to_regclass('agentes.vw_teste_status') IS NOT NULL OR to_regclass('agentes.vw_teste_ativo') IS NOT NULL
       OR to_regprocedure('agentes.teste_carimbar()') IS NOT NULL
       OR to_regprocedure('agentes.teste_evento_carimbar()') IS NOT NULL
       OR to_regprocedure('agentes.teste_gasto_dia(jsonb)') IS NOT NULL
       OR to_regprocedure('agentes.teste_conferir_plano(jsonb)') IS NOT NULL THEN
        RAISE EXCEPTION 'sobrou objeto da 3c-2. Nada foi desfeito.';
    END IF;
    IF has_any_column_privilege('agentes_vigia', 'public.fact_ads_campanha_config', 'SELECT')
       OR (has_any_column_privilege('agentes_vigia', 'public.fact_preco_anuncio', 'SELECT')
           AND NOT has_any_column_privilege('agentes_vigia', 'public.fact_estoque_diario', 'SELECT')) THEN
        RAISE EXCEPTION 'agentes_vigia ainda lê preço/config de ads. Nada foi desfeito.';
    END IF;
    RAISE NOTICE 'Fase 3c-2 desfeita (alarmes do vigia dos testes continuam no histórico).';
END
$$;

COMMIT;
