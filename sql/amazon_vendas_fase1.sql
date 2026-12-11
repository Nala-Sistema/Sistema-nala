-- =============================================================================
-- COLETOR AMAZON — FASE 1: tabela bruta dos pedidos da Amazon (SP-API)
-- (desenho aprovado pelo Thiago em 10/12/2026, frente [COLETOR AMAZON])
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\amazon_vendas_fase1.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez (o bloco DO $$
--             tem ';' dentro).
-- QUANDO: fora da janela dos coletores (04:00 a 06:30, Brasília).
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\amazon_vendas_fase1_DESFAZER.sql
--
-- POR QUÊ
--   As vendas da Amazon (AMZ-LPT, AMZ-Nala, AMZ-Yanni) entram hoje por upload
--   diário do Business Report. O coletor novo (nala-coletor-ml,
--   coletar_vendas_amazon.py) lê o relatório de pedidos da SP-API todo dia.
--   Esta fase é SOMBRA: o coletor só grava a tabela bruta; o painel
--   (fact_vendas_snapshot) NÃO muda até a virada, que é outro SQL, com data
--   de corte por loja.
--
-- O QUE FAZ
--   1. public.fact_pedidos_itens_amazon: 1 linha por ITEM de pedido da Amazon
--      (chave loja + pedido + order-item-id), atualizada a cada coleta (o
--      status muda: Pending -> Shipped, ou Cancelled). Guarda o CANAL REAL
--      (FBA = enviado pela Amazon, DBA = envio próprio), que é a logística da
--      v1 (decisão do Thiago, 10/12/2026), e o canal cru da Amazon.
--      SEM dado de comprador: o relatório traz cidade, CEP e CPF, e o coletor
--      NÃO lê essas colunas; esta tabela não tem onde guardá-las.
--   2. coletor_vendas (o mesmo usuário das vendas ML/Shopee, decisão do
--      Thiago 10/12/2026): SELECT, INSERT, UPDATE na tabela nova (o SELECT é
--      exigido pelo ON CONFLICT do upsert). Sem DELETE.
--      + SELECT só nas colunas de taxa de dim_config_marketplace (a mesma
--      configuração por ASIN + logística que o upload usa).
--      Nada muda no painel: ele já tinha SELECT/INSERT/DELETE em
--      fact_vendas_snapshot, e o gatilho trg_snapshot_so_api só deixa apagar
--      linha 'API' de loja com fonte='api' em dim_fonte_dados.
--   3. dim_fonte_dados: as 3 lojas Amazon no assunto 'vendas' com
--      fonte='upload' (o upload continua valendo). É por esta linha que o
--      coletor acha as lojas; a virada muda só fonte e api_desde.
--   4. Confere tudo no fim. Desvio => ERRO => nada fica gravado.
--
-- LEITURA: o app (app_nala) ganha SELECT na tabela nova pelo default ACL do
-- dono (vale para toda tabela nova do neondb_owner). Não tem dado de comprador.
-- TAMANHO: ~600 itens/semana nas 3 lojas (medido 04-10/12/2026) ≈ 100 kB/mês.
-- É SEGURO RODAR DE NOVO (IF NOT EXISTS / ON CONFLICT DO NOTHING).
-- =============================================================================

BEGIN;

SET LOCAL lock_timeout = '5s';

-- 0. Pré-condições: o papel e as 3 lojas existem.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'coletor_vendas') THEN
        RAISE EXCEPTION 'papel coletor_vendas não existe. Nada foi aplicado.';
    END IF;
    IF (SELECT count(*) FROM dim_lojas
         WHERE loja IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni')) <> 3 THEN
        RAISE EXCEPTION 'falta loja Amazon em dim_lojas. Nada foi aplicado.';
    END IF;
END
$$;

-- 1. Tabela bruta
CREATE TABLE IF NOT EXISTS public.fact_pedidos_itens_amazon (
    loja                 VARCHAR(50)   NOT NULL REFERENCES dim_lojas(loja),
    numero_pedido        VARCHAR(40)   NOT NULL,   -- amazon-order-id
    item_id              VARCHAR(40)   NOT NULL,   -- order-item-id
    data_venda           DATE          NOT NULL,   -- dia de BRASÍLIA da compra
    comprado_em          TIMESTAMPTZ   NOT NULL,   -- purchase-date
    atualizado_amazon_em TIMESTAMPTZ,              -- last-updated-date
    status_pedido        VARCHAR(40)   NOT NULL,   -- Pending, Shipped..., Cancelled
    status_item          VARCHAR(40),
    canal                VARCHAR(3)    NOT NULL CHECK (canal IN ('FBA', 'DBA')),
    canal_amazon         VARCHAR(20)   NOT NULL,   -- cru: Amazon (AFN) / Merchant (MFN)
    nivel_envio          VARCHAR(40),              -- ship-service-level
    sku_amz              VARCHAR(100)  NOT NULL,
    asin                 VARCHAR(20),
    titulo               TEXT,
    quantidade           INTEGER       NOT NULL CHECK (quantidade >= 0),
    moeda                VARCHAR(5),
    preco_item           NUMERIC(12,2),            -- item-price: TOTAL da linha, bruto (NULO = sem preço ainda)
    imposto_item         NUMERIC(12,2),
    frete_cobrado        NUMERIC(12,2),            -- shipping-price
    desconto_promo       NUMERIC(12,2),            -- item-promotion-discount
    desconto_frete       NUMERIC(12,2),            -- ship-promotion-discount
    coletado_em          TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (loja, numero_pedido, item_id)
);

CREATE INDEX IF NOT EXISTS ix_pedidos_itens_amazon_loja_dia
    ON public.fact_pedidos_itens_amazon (loja, data_venda);

COMMENT ON TABLE public.fact_pedidos_itens_amazon IS
    'Itens de pedido da Amazon pela SP-API (relatório ALL_ORDERS), 1 linha por item, atualizada a cada coleta. '
    'canal = logística REAL (FBA/DBA). Sem dado de comprador. Grava: coletor_vendas (coletar_vendas_amazon.py).';

-- 2. Permissões
REVOKE ALL ON public.fact_pedidos_itens_amazon FROM PUBLIC;
GRANT SELECT, INSERT, UPDATE ON public.fact_pedidos_itens_amazon TO coletor_vendas;
GRANT SELECT (marketplace, asin, sku, logistica, comissao_percentual,
              taxa_fixa, frete_estimado, ativo)
    ON public.dim_config_marketplace TO coletor_vendas;

-- 3. Fonte das vendas: continua o UPLOAD até a virada
INSERT INTO dim_fonte_dados (marketplace, loja, assunto, fonte, api_desde,
                             nome_na_integracao, observacao)
VALUES
    ('AMAZON', 'AMZ-LPT',   'vendas', 'upload', NULL, 'AMZ-LPT',
     'Fase 1 (sombra) desde 10/12/2026: o coletor grava fact_pedidos_itens_amazon; o upload continua valendo até a virada.'),
    ('AMAZON', 'AMZ-Nala',  'vendas', 'upload', NULL, 'AMZ-Nala',
     'Fase 1 (sombra) desde 10/12/2026: o coletor grava fact_pedidos_itens_amazon; o upload continua valendo até a virada.'),
    ('AMAZON', 'AMZ-Yanni', 'vendas', 'upload', NULL, 'AMZ-Yanni',
     'Fase 1 (sombra) desde 10/12/2026: o coletor grava fact_pedidos_itens_amazon; o upload continua valendo até a virada.')
ON CONFLICT (loja, assunto) DO NOTHING;

-- 4. Conferência
DO $$
DECLARE
    c TEXT;
BEGIN
    -- 4a. a tabela tem a chave certa e nenhuma coluna de comprador
    IF to_regclass('public.fact_pedidos_itens_amazon') IS NULL THEN
        RAISE EXCEPTION 'fact_pedidos_itens_amazon não foi criada. Nada foi gravado.';
    END IF;
    -- a chave do upsert do coletor (ON CONFLICT) tem de ser exatamente esta,
    -- mesmo que a tabela já existisse antes (IF NOT EXISTS)
    IF (SELECT array_agg(a.attname::text ORDER BY k.ord)
          FROM pg_index i
          CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
          JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
         WHERE i.indrelid = 'public.fact_pedidos_itens_amazon'::regclass
           AND i.indisprimary) IS DISTINCT FROM ARRAY['loja', 'numero_pedido', 'item_id'] THEN
        RAISE EXCEPTION 'chave de fact_pedidos_itens_amazon não é (loja, numero_pedido, item_id). Nada foi gravado.';
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = 'fact_pedidos_itens_amazon'
                  AND column_name ~* '(cpf|city|cidade|cep|postal|state|estado_uf|county|buyer|comprador|endereco)') THEN
        RAISE EXCEPTION 'fact_pedidos_itens_amazon tem coluna de dado de comprador. Nada foi gravado.';
    END IF;

    -- 4b. coletor_vendas: SELECT/INSERT/UPDATE na tabela nova, SEM DELETE
    IF NOT (has_table_privilege('coletor_vendas', 'public.fact_pedidos_itens_amazon', 'SELECT')
        AND has_table_privilege('coletor_vendas', 'public.fact_pedidos_itens_amazon', 'INSERT')
        AND has_table_privilege('coletor_vendas', 'public.fact_pedidos_itens_amazon', 'UPDATE')) THEN
        RAISE EXCEPTION 'coletor_vendas ficou sem SELECT/INSERT/UPDATE na tabela nova. Nada foi gravado.';
    END IF;
    IF has_table_privilege('coletor_vendas', 'public.fact_pedidos_itens_amazon', 'DELETE')
       OR has_table_privilege('coletor_vendas', 'public.fact_pedidos_itens_amazon', 'TRUNCATE') THEN
        RAISE EXCEPTION 'coletor_vendas pode apagar a tabela bruta. Nada foi gravado.';
    END IF;

    -- 4c. só as colunas de taxa da configuração, e só leitura
    FOREACH c IN ARRAY ARRAY['marketplace', 'asin', 'sku', 'logistica',
                             'comissao_percentual', 'taxa_fixa', 'frete_estimado', 'ativo'] LOOP
        IF NOT has_column_privilege('coletor_vendas', 'public.dim_config_marketplace', c, 'SELECT') THEN
            RAISE EXCEPTION 'coletor_vendas sem SELECT em dim_config_marketplace.%. Nada foi gravado.', c;
        END IF;
    END LOOP;
    IF has_table_privilege('coletor_vendas', 'public.dim_config_marketplace', 'INSERT')
       OR has_table_privilege('coletor_vendas', 'public.dim_config_marketplace', 'UPDATE')
       OR has_table_privilege('coletor_vendas', 'public.dim_config_marketplace', 'DELETE') THEN
        RAISE EXCEPTION 'coletor_vendas pode alterar dim_config_marketplace. Nada foi gravado.';
    END IF;
    FOR c IN SELECT column_name::text FROM information_schema.columns
              WHERE table_schema = 'public' AND table_name = 'dim_config_marketplace'
                AND column_name NOT IN ('marketplace', 'asin', 'sku', 'logistica',
                                        'comissao_percentual', 'taxa_fixa',
                                        'frete_estimado', 'ativo') LOOP
        IF has_column_privilege('coletor_vendas', 'public.dim_config_marketplace', c, 'SELECT') THEN
            RAISE EXCEPTION 'coletor_vendas lê dim_config_marketplace.% (fora das colunas de taxa). Nada foi gravado.', c;
        END IF;
    END LOOP;

    -- 4d. PUBLIC não lê a tabela nova
    IF has_table_privilege('public', 'public.fact_pedidos_itens_amazon', 'SELECT') THEN
        RAISE EXCEPTION 'PUBLIC lê fact_pedidos_itens_amazon. Nada foi gravado.';
    END IF;

    -- 4e. as 3 lojas Amazon seguem no UPLOAD (esta fase não vira nada)
    IF (SELECT count(*) FROM dim_fonte_dados
         WHERE marketplace = 'AMAZON' AND assunto = 'vendas'
           AND loja IN ('AMZ-LPT', 'AMZ-Nala', 'AMZ-Yanni')
           AND fonte = 'upload' AND api_desde IS NULL
           AND nome_na_integracao = loja) <> 3 THEN
        RAISE EXCEPTION 'dim_fonte_dados das lojas Amazon não está como upload. Nada foi gravado.';
    END IF;

    -- 4f. a trava do painel continua lá (é ela que segura o DELETE na virada)
    IF NOT EXISTS (SELECT 1 FROM pg_trigger
                    WHERE tgname = 'trg_snapshot_so_api'
                      AND tgrelid = 'public.fact_vendas_snapshot'::regclass
                      AND tgenabled <> 'D') THEN
        RAISE EXCEPTION 'gatilho trg_snapshot_so_api ausente ou desligado. Nada foi gravado.';
    END IF;

    RAISE NOTICE 'Amazon fase 1 conferida: fact_pedidos_itens_amazon + permissões do coletor_vendas + 3 lojas em upload.';
END
$$;

COMMIT;

-- =============================================================================
-- CONFERÊNCIA DEPOIS DA 1ª RODADA DO COLETOR (rodar à parte, só leitura):
--   SELECT loja, count(*) itens, min(data_venda), max(data_venda),
--          count(*) FILTER (WHERE status_pedido = 'Cancelled') cancelados,
--          count(*) FILTER (WHERE preco_item IS NULL AND status_pedido <> 'Cancelled') sem_preco
--     FROM fact_pedidos_itens_amazon GROUP BY loja ORDER BY loja;
-- =============================================================================
