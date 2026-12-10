-- =============================================================================
-- PESO E MEDIDAS DO PACOTE POR ANÚNCIO (ML; Shopee depois) — Mestre, 30/11/2026
-- =============================================================================
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb", como DONO (neondb_owner).
--
-- POR QUÊ: dim_produtos não tem peso nem medidas (1.024 ativos: 924 NaN, 75
-- NULL). Sem peso, a Tabela de Preço usa frete fixo de R$ 6,75. A ficha do
-- anúncio no ML traz DOIS pacotes (sonda 26/11/2026):
--   - INFORMADO pelo vendedor: atributos SELLER_PACKAGE_WEIGHT/HEIGHT/WIDTH/LENGTH.
--     É por ele que o ML cobra o frete: max(peso, cubado = A×L×C/6000), conferido
--     em 169 de 190 anúncios.
--   - MEDIDO pelo ML (só anúncio que passou pelo Full): PACKAGE_WEIGHT/HEIGHT/
--     WIDTH/LENGTH. Decisão do Thiago (26/11): o medido é o mais certo; a tela
--     usa o medido quando existe e mostra a origem ("ML · não conferido").
-- O coletor de ESTOQUE do ML já lê essa ficha todo dia (/items/bulk com
-- include_attributes=all): ele passa a gravar aqui também — nenhuma chamada a
-- mais na API e nenhum minuto a mais no GitHub.
--
-- Grão: um anúncio (o pacote é do anúncio, não da variação). Foto do mais
-- recente (upsert); sem histórico por enquanto.
-- Genérico: coluna marketplace (a Shopee entra pelo coletor da foto, depois).
-- =============================================================================

BEGIN;

SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS dim_anuncio_pacote (
    marketplace               text        NOT NULL,
    loja                      text        NOT NULL,
    anuncio_id                text        NOT NULL,
    -- informado pelo vendedor (é por ele que o ML cobra hoje)
    peso_informado_g          numeric(10,1),
    altura_informada_cm       numeric(8,2),
    largura_informada_cm      numeric(8,2),
    comprimento_informado_cm  numeric(8,2),
    -- medido pelo ML no Full (NULL quando o anúncio nunca passou pelo Full)
    peso_medido_g             numeric(10,1),
    altura_medida_cm          numeric(8,2),
    largura_medida_cm         numeric(8,2),
    comprimento_medido_cm     numeric(8,2),
    atributos                 jsonb,       -- os valores como vieram (ex.: "1650 g", "13.6 cm")
    atualizado_em             timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (marketplace, loja, anuncio_id)
);

-- Leitura pronta: peso faturável (maior entre peso e cubado/6000) de cada pacote,
-- o que a tela usa (medido > informado) e a divergência entre os dois.
CREATE OR REPLACE VIEW vw_anuncio_pacote AS
SELECT p.marketplace, p.loja, p.anuncio_id,
       p.peso_informado_g, p.altura_informada_cm, p.largura_informada_cm, p.comprimento_informado_cm,
       p.peso_medido_g, p.altura_medida_cm, p.largura_medida_cm, p.comprimento_medido_cm,
       GREATEST(p.peso_informado_g / 1000.0,
                p.altura_informada_cm * p.largura_informada_cm * p.comprimento_informado_cm / 6000.0)
           AS faturavel_informado_kg,
       GREATEST(p.peso_medido_g / 1000.0,
                p.altura_medida_cm * p.largura_medida_cm * p.comprimento_medido_cm / 6000.0)
           AS faturavel_medido_kg,
       p.atualizado_em
  FROM dim_anuncio_pacote p;

GRANT SELECT, INSERT, UPDATE ON dim_anuncio_pacote TO coletor_ads_ml;   -- coletor de estoque do ML
GRANT SELECT ON dim_anuncio_pacote, vw_anuncio_pacote
    TO agentes_leitura, patricia_leitura, larissa_leitura, app_nala;

COMMIT;

-- Conferência (depois da 1ª coleta do estoque):
-- SELECT loja, count(*), count(peso_informado_g) informado, count(peso_medido_g) medido
--   FROM dim_anuncio_pacote GROUP BY 1 ORDER BY 1;
-- DESFAZER (só se o Mestre pedir), como dono:
-- BEGIN; DROP VIEW IF EXISTS vw_anuncio_pacote; DROP TABLE IF EXISTS dim_anuncio_pacote; COMMIT;
