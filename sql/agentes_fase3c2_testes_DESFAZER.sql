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
-- resultados, checagens diárias). Não há outra cópia. Os ALARMES que o vigia dos
-- testes abriu (agentes.alarme, vigia = 'testes') FICAM: o schema é append-only;
-- se precisar, a gestora responde nao_procede.
-- ANTES: tirar o passo "Acompanhar testes" do vigia diário (reverter o merge de
-- feat/testes-3c2 no nala-analises). Se não tirar, nada quebra: o passo só dá
-- aviso amarelo ("tabela de testes não existe") e o resto do vigia segue.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

DROP VIEW IF EXISTS agentes.vw_teste_ativo;
DROP VIEW IF EXISTS agentes.vw_teste_status;
DROP TABLE IF EXISTS agentes.teste_evento;               -- leva o gatilho, o índice e os GRANTs
DROP TABLE IF EXISTS agentes.teste;
DROP FUNCTION IF EXISTS agentes.teste_evento_carimbar();
DROP FUNCTION IF EXISTS agentes.teste_carimbar();

-- o robô volta a NÃO ler preço nem config de ads (como era antes da 3c-2)
REVOKE SELECT ON public.fact_preco_anuncio FROM agentes_vigia;
REVOKE SELECT (marketplace, loja, anuncio_id, variacao_id, data, sku, preco_cheio, preco_final,
               promo_tipo, promo_id, promo_inicio, promo_fim, todas_promocoes)
    ON public.fact_preco_anuncio FROM agentes_vigia;
REVOKE SELECT ON public.fact_ads_campanha_config FROM agentes_vigia;
REVOKE SELECT (marketplace, loja, campanha, id_campanha, codigo_campanha, data_captura,
               roas_objetivo, orcamento_diario, status_campanha, detalhe)
    ON public.fact_ads_campanha_config FROM agentes_vigia;

DO $$
BEGIN
    IF to_regclass('agentes.teste') IS NOT NULL OR to_regclass('agentes.teste_evento') IS NOT NULL
       OR to_regclass('agentes.vw_teste_status') IS NOT NULL OR to_regclass('agentes.vw_teste_ativo') IS NOT NULL
       OR to_regprocedure('agentes.teste_carimbar()') IS NOT NULL
       OR to_regprocedure('agentes.teste_evento_carimbar()') IS NOT NULL THEN
        RAISE EXCEPTION 'sobrou objeto da 3c-2. Nada foi desfeito.';
    END IF;
    IF has_any_column_privilege('agentes_vigia', 'public.fact_preco_anuncio', 'SELECT')
       OR has_any_column_privilege('agentes_vigia', 'public.fact_ads_campanha_config', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia ainda lê preço/config de ads. Nada foi desfeito.';
    END IF;
    RAISE NOTICE 'Fase 3c-2 desfeita (alarmes do vigia dos testes continuam no histórico).';
END
$$;

COMMIT;
