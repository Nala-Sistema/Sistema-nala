-- =============================================================================
-- MERCADO NO BANCO — dados da extensão "Nala Mercado" (buscas, avaliações e
-- concorrentes vigiados do ML e da Shopee). Frente aberta pelo Thiago em 30/11/2026.
-- =============================================================================
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb", como DONO (neondb_owner) —
--             SQL Editor do console do Neon.
-- DEPOIS: python C:\Users\thiag\Nala-Analises\definir_senha_mercado.py
--         (define a senha do coletor_mercado e entrega a URL para a variável
--          de usuário do Windows NALA_MERCADO_DB_URL).
--
-- DESENHO
--   - A extensão salva páginas no PC do Thiago; o arquivador
--     (Nala-Analises\escala_potencial\capturas\arquivar_capturas.py) relê TODAS
--     as páginas e refaz os CSVs do zero a cada rodada (correção de leitura
--     vale para o passado). A carga (carregar_mercado_banco.py) faz o mesmo no
--     banco: numa transação só, apaga e regrava as 3 tabelas a partir dos CSVs.
--     Por isso não há chave única de negócio: a tabela é sempre um espelho
--     inteiro do histórico, nunca soma em cima.
--   - REGRA DA FONTE ÚNICA: a partir da primeira carga, quem lê mercado lê
--     DAQUI; os CSVs ficam só como backup.
--   - Genérico (ML e Shopee na mesma tabela, coluna marketplace); o que é de um
--     marketplace só vai também em `dados` (JSONB com a linha original inteira
--     do CSV, texto como veio).
--   - Números "aproximados" da plataforma ("4mil+", "2,6mil", "+5 mil vendidos",
--     estoque ">50") ficam em texto em *_texto e, quando dá, em número em *_num
--     (limite de baixo: "4mil+" = 4000). Não trate *_num como exato.
--   - Anúncio NOSSO: na Shopee, shop_id 733005134 (Shopee-LPT), 347855620
--     (Lithouse/Nala), 297187377 (Litstore/Yanni); no ML, item_id cadastrado em
--     dim_estoque_anuncio (lojas ML-*). A view vw_mercado_busca já traz eh_nosso.
-- =============================================================================

BEGIN;

SET LOCAL lock_timeout = '5s';

-- 1. Buscas (ML: historico_anuncios.csv; Shopee: historico_shopee.csv) ----------
CREATE TABLE IF NOT EXISTS fact_mercado_busca (
    id                 bigserial PRIMARY KEY,
    marketplace        text        NOT NULL CHECK (marketplace IN ('MERCADO LIVRE', 'SHOPEE')),
    capturado_em       timestamptz NOT NULL,
    busca              text        NOT NULL,
    posicao            integer,
    item_id            text,
    variacao           text        NOT NULL DEFAULT '',   -- Shopee: uma linha por variação lida; '' = linha do card
    shop_id            text,                               -- Shopee
    vendedor           text,                               -- ML
    titulo             text,
    marca              text,
    patrocinado        boolean,
    full_no_card       boolean,                            -- ML: selo no card (não confiável para os nossos)
    full_logistica     boolean,                            -- ML: logistic_type = fulfillment
    logistica          text,
    tipo_anuncio       text,
    catalogo           boolean,
    catalogo_id        text,
    preco              numeric(12,2),
    preco_de           numeric(12,2),
    preco_card         numeric(12,2),                      -- Shopee: preço do card (variação mais barata)
    unidades           integer,                            -- Shopee: unidades da variação
    preco_por_unidade  numeric(12,4),
    disponivel         boolean,
    vendidos_mes       integer,                            -- Shopee "Vendido/Mês" (ritmo do mês)
    vendidos_texto     text,                               -- como a plataforma mostrou
    vendidos_num       integer,                            -- ML faixa (sold_quantity) / Shopee total (limite de baixo)
    avaliacoes_texto   text,
    avaliacoes_num     integer,
    nota               numeric(3,2),
    estoque_texto      text,                               -- ML: exato só até 50 (">50")
    estoque_num        integer,
    peso_cobrado_g     integer,                            -- ML: peso que o ML usa para o frete
    status_http        integer,
    link               text,
    dados              jsonb       NOT NULL,               -- a linha original do CSV
    carregado_em       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_mercado_busca_item ON fact_mercado_busca (marketplace, item_id, capturado_em);
CREATE INDEX IF NOT EXISTS ix_mercado_busca_busca ON fact_mercado_busca (marketplace, busca, capturado_em);

-- 2. Avaliações com a variação comprada (Shopee: historico_shopee_avaliacoes.csv)
CREATE TABLE IF NOT EXISTS fact_mercado_avaliacao (
    id                 bigserial PRIMARY KEY,
    marketplace        text        NOT NULL CHECK (marketplace IN ('MERCADO LIVRE', 'SHOPEE')),
    capturado_em       timestamptz NOT NULL,
    busca              text,
    posicao            integer,
    item_id            text,
    titulo             text,
    data_avaliacao     date,
    variacao           text,
    dados              jsonb       NOT NULL,
    carregado_em       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_mercado_avaliacao_item ON fact_mercado_avaliacao (marketplace, item_id, data_avaliacao);

-- 3. Concorrentes vigiados (historico_vigia_ml.csv, _ml_lojas.csv, _shopee.csv)
--    tipo = 'anuncio' (página do anúncio vigiado) ou 'loja' (card da vitrine da loja vigiada)
CREATE TABLE IF NOT EXISTS fact_mercado_vigia (
    id                 bigserial PRIMARY KEY,
    marketplace        text        NOT NULL CHECK (marketplace IN ('MERCADO LIVRE', 'SHOPEE')),
    capturado_em       timestamptz NOT NULL,
    tipo               text        NOT NULL CHECK (tipo IN ('anuncio', 'loja')),
    loja_nome          text,                               -- nome do vigiado (vigiados.json)
    shop_id            text,
    item_id            text,
    variacao           text        NOT NULL DEFAULT '',
    nosso_sku          text,                               -- ML: o nosso SKU que esse concorrente disputa
    titulo             text,
    vendedor           text,
    posicao            integer,
    preco              numeric(12,2),
    preco_de           numeric(12,2),
    vendidos_mes_texto text,
    vendidos_mes       integer,
    vendidos_texto     text,
    vendidos_num       integer,
    avaliacoes_texto   text,
    avaliacoes_num     integer,
    nota               numeric(3,2),
    estoque_texto      text,
    estoque_num        integer,                            -- Shopee: estoque exato por variação
    disponivel         boolean,
    full_logistica     boolean,
    patrocinado        boolean,
    logistica          text,
    tipo_anuncio       text,
    catalogo_id        text,
    peso_cobrado_g     integer,
    status_http        integer,
    dados              jsonb       NOT NULL,
    carregado_em       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_mercado_vigia_item ON fact_mercado_vigia (marketplace, item_id, capturado_em);

-- 4. View de leitura: busca + marca de anúncio nosso ------------------------------
CREATE OR REPLACE VIEW vw_mercado_busca AS
SELECT b.*,
       (b.marketplace = 'SHOPEE' AND b.shop_id IN ('733005134', '347855620', '297187377'))
       OR (b.marketplace = 'MERCADO LIVRE' AND EXISTS (
               SELECT 1 FROM dim_estoque_anuncio e
                WHERE e.anuncio_id = b.item_id AND e.loja LIKE 'ML-%'))
           AS eh_nosso
  FROM fact_mercado_busca b;

-- 5. Usuário da carga: só mexe nestas 3 tabelas -------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'coletor_mercado') THEN
        CREATE ROLE coletor_mercado NOLOGIN;   -- a senha (e o LOGIN) vêm pelo definir_senha_mercado.py
    END IF;
END $$;

GRANT USAGE ON SCHEMA public TO coletor_mercado;
GRANT SELECT, INSERT, DELETE ON fact_mercado_busca, fact_mercado_avaliacao, fact_mercado_vigia TO coletor_mercado;
GRANT USAGE ON SEQUENCE fact_mercado_busca_id_seq, fact_mercado_avaliacao_id_seq, fact_mercado_vigia_id_seq
    TO coletor_mercado;

-- 6. Leitura para os agentes e as sócias -----------------------------------------
GRANT SELECT ON fact_mercado_busca, fact_mercado_avaliacao, fact_mercado_vigia, vw_mercado_busca
    TO agentes_leitura, patricia_leitura, larissa_leitura;

COMMIT;

-- Conferência:
-- SELECT grantee, table_name, string_agg(privilege_type, ',') FROM information_schema.role_table_grants
--  WHERE table_name LIKE '%mercado%' GROUP BY 1, 2 ORDER BY 2, 1;
-- DESFAZER (só se o Mestre pedir), como dono:
-- BEGIN; DROP VIEW IF EXISTS vw_mercado_busca; DROP TABLE IF EXISTS fact_mercado_busca, fact_mercado_avaliacao, fact_mercado_vigia;
-- DROP ROLE IF EXISTS coletor_mercado; COMMIT;
