-- =============================================================================
-- DESFAZER da ONDA 1, PARTE A (onda1_parte_A.sql)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\onda1_parte_A_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb". CREDENCIAL: neondb_owner.
-- ORDEM: ANTES deste, tirar do ar (merge de volta) o nala-analises da Onda 1: sem a
--        tabela, todo vigia em sombra falha (o resto da rodada segue).
--
-- ATENÇÃO
--   - APAGA agentes.vigia_sombra COM O HISTÓRICO DE TODOS OS VIGIAS EM SOMBRA,
--     inclusive os das outras frentes da Onda 1.
--   - Tira do robô só as leituras que a parte A criou E que nenhum outro vigia usava
--     em 12/12/2026. Se outra parte da Onda 1 também deu leitura em
--     fact_reclamacoes ou fact_reputacao_loja, rodar o arquivo dela de novo depois.
--   - O motivo 'sem_rodada' continua aceito se já houver aviso gravado com ele
--     (agentes.envio não se apaga); senão volta a regra antiga.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

DROP TABLE IF EXISTS agentes.vigia_sombra;
DROP FUNCTION IF EXISTS agentes.vigia_sombra_carimbar();

REVOKE SELECT (data_captura)                 ON public.fact_estoque_diario            FROM agentes_vigia;
REVOKE SELECT (loja, data, data_importacao)  ON public.fact_visitas_anuncio           FROM agentes_vigia;
REVOKE SELECT (loja, data, data_importacao)  ON public.fact_saude_anuncio             FROM agentes_vigia;
REVOKE SELECT (data_processamento)           ON public.fact_vendas_snapshot           FROM agentes_vigia;
REVOKE SELECT (atualizado_coleta_em)         ON public.fact_pedidos_itens_marketplace FROM agentes_vigia;
REVOKE SELECT (loja, data, data_importacao)  ON public.fact_reputacao_loja            FROM agentes_vigia;
REVOKE SELECT (loja, data_importacao)        ON public.fact_reclamacoes               FROM agentes_vigia;
REVOKE SELECT (loja, assunto, fonte)         ON public.dim_fonte_dados                FROM agentes_vigia;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM agentes.envio WHERE motivo = 'sem_rodada') THEN
        RAISE NOTICE 'já há aviso sem_rodada gravado: o motivo continua aceito.';
    ELSE
        ALTER TABLE agentes.envio DROP CONSTRAINT IF EXISTS envio_motivo_check;
        ALTER TABLE agentes.envio ADD CONSTRAINT envio_motivo_check
            CHECK (motivo IN ('diario','falha','atraso','teste'));
    END IF;
    IF to_regclass('agentes.vigia_sombra') IS NOT NULL
       OR has_column_privilege('agentes_vigia', 'public.fact_visitas_anuncio', 'data', 'SELECT')
       OR NOT has_column_privilege('agentes_vigia', 'public.fact_vendas_snapshot', 'margem_total', 'SELECT')
       OR NOT has_column_privilege('agentes_vigia', 'public.fact_estoque_diario', 'full_disponivel', 'SELECT') THEN
        RAISE EXCEPTION 'desfazer saiu do esperado. Nada foi gravado.';
    END IF;
END
$$;

COMMIT;

SELECT 'desfeito' AS ok;
