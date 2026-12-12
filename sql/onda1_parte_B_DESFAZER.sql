-- =============================================================================
-- DESFAZER da ONDA 1, PARTE B (onda1_parte_B.sql)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\onda1_parte_B_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb". CREDENCIAL: neondb_owner.
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez. Mostra "desfeito".
-- ORDEM: ANTES deste, tirar do ar os passos dos vigias de pós-venda e de galpão
--        (merge de volta no Nala-Analises): sem a leitura eles falham todo dia.
--        Desfazendo as duas partes, rodar este ANTES do DESFAZER da parte A.
--
-- O QUE FAZ: tira do robô (agentes_vigia) só o que a parte B liberou.
-- O QUE FICA: o que a parte A também liberou (o vigia de dado atrasado usa) e o que
--   o robô já lia antes:
--     fact_reclamacoes     loja, data_importacao
--     fact_reputacao_loja  loja, data, data_importacao
--     dim_produtos         sku, nome, preco_a_ser_considerado, status
-- É seguro rodar de novo.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

REVOKE SELECT (marketplace, id_caso, tipo, status, motivo_codigo, motivo_nome, numero_pedido,
               codigo_anuncio, sku, valor, item_exato, data_abertura)
    ON public.fact_reclamacoes FROM agentes_vigia;
REVOKE SELECT (marketplace, nivel, medalha, periodo_dias, vendas_periodo,
               taxa_reclamacao, taxa_atraso, taxa_cancelamento)
    ON public.fact_reputacao_loja FROM agentes_vigia;
REVOKE SELECT (kit_sku, peca_sku, quantidade) ON public.dim_kit_composicao FROM agentes_vigia;
REVOKE SELECT (categoria) ON public.dim_produtos FROM agentes_vigia;

DO $$
BEGIN
    IF has_column_privilege('agentes_vigia', 'public.fact_reclamacoes', 'motivo_nome', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.fact_reputacao_loja', 'medalha', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.dim_kit_composicao', 'kit_sku', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.dim_produtos', 'categoria', 'SELECT') THEN
        RAISE EXCEPTION 'sobrou leitura da parte B. Nada foi gravado.';
    END IF;
    IF NOT has_column_privilege('agentes_vigia', 'public.dim_produtos', 'nome', 'SELECT') THEN
        RAISE EXCEPTION 'o robô perdeu leitura que já tinha em dim_produtos. Nada foi gravado.';
    END IF;
    -- com a parte A de pé, as leituras dela têm que continuar
    IF to_regclass('agentes.vigia_sombra') IS NOT NULL
       AND NOT (has_column_privilege('agentes_vigia', 'public.fact_reclamacoes', 'data_importacao', 'SELECT')
                AND has_column_privilege('agentes_vigia', 'public.fact_reputacao_loja', 'data_importacao', 'SELECT')) THEN
        RAISE EXCEPTION 'o vigia de dado atrasado (parte A) perdeu leitura. Nada foi gravado.';
    END IF;
END
$$;

COMMIT;

SELECT 'desfeito' AS ok;
