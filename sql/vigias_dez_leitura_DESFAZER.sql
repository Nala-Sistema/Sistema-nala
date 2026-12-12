-- =============================================================================
-- DESFAZER da LEITURA DOS VIGIAS NOVOS (vigias_dez_leitura.sql, 11/12/2026)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\vigias_dez_leitura_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- SÓ SE O MESTRE PEDIR.
--
-- ANTES: tirar do vigia_diario.yml (Nala-Analises) os passos vigia_full,
-- vigia_promo e vigia_saldo_ads. Se não tirar, nada quebra no painel: esses
-- passos falham com "permission denied" (aviso amarelo no GitHub) e o
-- vigia_margem.py volta sozinho para a leitura antiga (comissão líquida da
-- Shopee e SKU pai), avisando na saída.
-- Tira SÓ o que vigias_dez_leitura.sql deu. As colunas que o robô já lia antes
-- em fact_vendas_snapshot (marketplace_origem, loja_origem, data_venda, sku,
-- codigo_anuncio, quantidade, valor_venda_efetivo, custo_total, comissao,
-- frete, margem_total) continuam.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

REVOKE SELECT (marketplace, loja, estoque_id, data, full_disponivel, full_em_transferencia,
               galpao_disponivel)
    ON public.fact_estoque_diario FROM agentes_vigia;
REVOKE SELECT (logistica, numero_pedido, desconto_parceiro)
    ON public.fact_vendas_snapshot FROM agentes_vigia;
REVOKE SELECT (marketplace, loja, anuncio_id, variacao_id, data, capturado_em, sku,
               preco_cheio, preco_final, promo_tipo, promo_fim, todas_promocoes)
    ON public.fact_preco_anuncio FROM agentes_vigia;
REVOKE SELECT (marketplace, codigo_anuncio, sku, tag_curva)
    ON public.dim_tags_anuncio FROM agentes_vigia;
REVOKE SELECT (marketplace, loja, data, gasto_ads, receita_ads, detalhe, data_importacao)
    ON public.fact_ads_diario_loja FROM agentes_vigia;
REVOKE SELECT (marketplace, loja, numero_pedido, sku, id_anuncio_plataforma, data_venda)
    ON public.fact_pedidos_itens_marketplace FROM agentes_vigia;

DO $$
BEGIN
    IF has_any_column_privilege('agentes_vigia', 'public.fact_estoque_diario', 'SELECT')
       OR has_any_column_privilege('agentes_vigia', 'public.fact_preco_anuncio', 'SELECT')
       OR has_any_column_privilege('agentes_vigia', 'public.dim_tags_anuncio', 'SELECT')
       OR has_any_column_privilege('agentes_vigia', 'public.fact_ads_diario_loja', 'SELECT')
       OR has_any_column_privilege('agentes_vigia', 'public.fact_pedidos_itens_marketplace', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.fact_vendas_snapshot', 'desconto_parceiro', 'SELECT') THEN
        RAISE EXCEPTION 'sobrou leitura dada por vigias_dez_leitura.sql. Nada foi desfeito.';
    END IF;
    IF NOT has_column_privilege('agentes_vigia', 'public.fact_vendas_snapshot', 'margem_total', 'SELECT') THEN
        RAISE EXCEPTION 'o vigia de margem perdeu a leitura que já tinha. Nada foi desfeito.';
    END IF;
END
$$;

COMMIT;

SELECT 'desfeito' AS resultado;
