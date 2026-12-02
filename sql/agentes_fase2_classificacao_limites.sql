-- =============================================================================
-- BASE DOS AGENTES — FASE 2: classificação (esteira), limites por loja e dono
-- por loja. Desenho aprovado pelo Thiago em 01/12/2026 (Notion "Fase 2 da base
-- dos agentes — desenho para aprovar"; ajustes no mural #72 e #74).
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_fase2_classificacao_limites.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- PRÉ-REQUISITO: Fase 1 e 1b já rodadas (agentes_fase1_mural.sql e
--                agentes_fase1b_segundo_cerebro.sql).
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\agentes_fase2_classificacao_limites_DESFAZER.sql
-- DEPOIS: python C:\Users\thiag\Nala-Analises\mural.py provar
--
-- O QUE FAZ (mesmas regras do mural: cada pessoa só lê e acrescenta; nada se
-- edita nem se apaga; autor e hora gravados pelo banco)
--   1. agentes.classificacao — uma linha por mudança de classe de um anúncio
--      numa loja (ou de um produto em negociação, código NEG-0001). Classe
--      atual = a linha mais nova. Loja e marketplace conferidos em dim_lojas
--      pelo gatilho (o marketplace vem de lá, não do cliente).
--   2. agentes.limite — uma linha por mudança de limite (loja ou '*' = padrão).
--   3. agentes.loja_dono — uma linha por mudança de dono da loja.
--   4. Views (security_invoker):
--        vw_classe_atual   todo anúncio ATIVO de dim_estoque_anuncio (ML e
--                          Shopee) + todo anúncio/NEG já classificado; sem linha
--                          = MANTER (sem_classe = true). Etapa derivada.
--        vw_classe_promover NOVO que já passou de 20 unidades vendidas desde
--                          a classificação (o mural.py promover grava a linha
--                          EM_AVALIACAO com origem automatica).
--        vw_limite_atual   limite de cada loja × regra, com o '*' de reserva.
--        vw_loja_dono      dono atual de cada loja de dim_lojas.
--   5. Carga inicial (autor = neondb_owner): limites do desenho e donos.
--      Os dois limites da esteira (esteira_min_aquecendo, esteira_concentracao_top3)
--      NÃO têm valor ainda: entram pelo mural.py limite quando calibrados.
--      Magalu-Nala fica SEM dono (o desenho não define).
--   6. Permissões: as mesmas do mural (SELECT + INSERT por coluna, sem id).
--   7. Confere tudo no fim. Desvio => ERRO => nada fica gravado.
--
-- O QUE NÃO FAZ: alarmes (Fase 3); tabela de dossiê (fica no mural, registros
-- tipo analise com o código NEG-xxxx); nenhuma permissão no public.
--
-- ATENÇÃO — contagem das 20 vendas (vw_classe_promover): soma de unidades na
-- loja desde a data "desde" da classificação NOVO, casando pelo código do
-- anúncio (ML: MLB; Amazon: ASIN) e, SÓ NA SHOPEE, também pelos SKUs do anúncio
-- em dim_estoque_anuncio (a venda da Shopee traz o SKU pai em codigo_anuncio,
-- não o item_id). Na Shopee, o mesmo SKU vendido por outro anúncio da mesma
-- loja também conta. É aproximado de propósito: só decide quando sai de NOVO.
--
-- É SEGURO RODAR DE NOVO: tabelas com IF NOT EXISTS, views OR REPLACE,
-- permissões zeradas e concedidas de novo, carga inicial só se a tabela estiver
-- vazia.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- 1. Classificação ---------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agentes.classificacao (
    id           bigserial   PRIMARY KEY,
    criado_em    timestamptz NOT NULL DEFAULT now(),
    autor        text        NOT NULL DEFAULT session_user,
    de           text        NOT NULL CHECK (length(btrim(de)) BETWEEN 1 AND 60),
    marketplace  text        CHECK (length(marketplace) <= 40),     -- o gatilho preenche pela loja
    loja         text        CHECK (length(loja) <= 60),            -- NULL só em negociação
    anuncio      text        NOT NULL
                 CHECK (anuncio ~ '^(NEG-[0-9]{4,6}|[A-Za-z0-9][A-Za-z0-9_.-]{2,59})$'),
    sku          text        CHECK (length(sku) <= 200),            -- SKU(s) do anúncio, informativo
    classe       text        NOT NULL
                 CHECK (classe IN ('EM_NEGOCIACAO','NOVO','EM_AVALIACAO','ENTRAR','ESCALAR',
                                   'DEFENDER','MANTER','QUEIMANDO','ENCERRAR')),
    motivo       text        NOT NULL CHECK (length(btrim(motivo)) BETWEEN 1 AND 2000),
    desde        date        NOT NULL DEFAULT (now() AT TIME ZONE 'America/Sao_Paulo')::date,
    ate          date,
    origem       text        NOT NULL DEFAULT 'gestora'
                 CHECK (origem IN ('gestora','sugestao','automatica')),
    responde_a   bigint      REFERENCES agentes.mural(id),
    -- código provisório: só negociação ou encerrar (desistiu); negociação só com código
    CONSTRAINT classif_neg_coerente CHECK (
        (anuncio LIKE 'NEG-%') = (classe = 'EM_NEGOCIACAO')
        OR (anuncio LIKE 'NEG-%' AND classe = 'ENCERRAR')),
    CONSTRAINT classif_loja_obrigatoria CHECK (loja IS NOT NULL OR anuncio LIKE 'NEG-%'),
    -- NEG só no formato NEG-0001..NEG-999999 (senão a numeração max+1 trava para sempre)
    CONSTRAINT classif_neg_formato CHECK (anuncio NOT LIKE 'NEG-%' OR anuncio ~ '^NEG-[0-9]{4,6}$'),
    CONSTRAINT classif_ate_depois CHECK (ate IS NULL OR ate >= desde),
    CONSTRAINT classif_datas_razoaveis CHECK (
        desde BETWEEN DATE '2024-01-01' AND DATE '2030-12-31'
        AND (ate IS NULL OR ate <= DATE '2030-12-31'))
);
CREATE INDEX IF NOT EXISTS ix_classif_chave ON agentes.classificacao (loja, anuncio, id DESC);
CREATE INDEX IF NOT EXISTS ix_classif_anuncio ON agentes.classificacao (anuncio);

CREATE OR REPLACE FUNCTION agentes.classificacao_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
DECLARE
    mkt text;
BEGIN
    NEW.autor     := session_user;
    NEW.criado_em := now();
    IF NEW.loja IS NOT NULL THEN
        SELECT l.marketplace INTO mkt FROM public.dim_lojas l WHERE l.loja = NEW.loja;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'loja "%" não existe em dim_lojas', NEW.loja
                USING ERRCODE = 'check_violation';
        END IF;
        NEW.marketplace := mkt;   -- vem do cadastro, não do cliente
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.classificacao_carimbar() FROM PUBLIC;

DROP TRIGGER IF EXISTS tg_classificacao_carimbar ON agentes.classificacao;
CREATE TRIGGER tg_classificacao_carimbar
    BEFORE INSERT ON agentes.classificacao
    FOR EACH ROW EXECUTE FUNCTION agentes.classificacao_carimbar();

-- 2. Limites ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agentes.limite (
    id           bigserial   PRIMARY KEY,
    criado_em    timestamptz NOT NULL DEFAULT now(),
    autor        text        NOT NULL DEFAULT session_user,
    de           text        NOT NULL CHECK (length(btrim(de)) BETWEEN 1 AND 60),
    loja         text        NOT NULL CHECK (length(loja) <= 60),   -- '*' = padrão de todas
    regra        text        NOT NULL CHECK (regra ~ '^[a-z][a-z0-9_]{2,40}$'),
    valor        numeric     NOT NULL CHECK (valor BETWEEN -1000000 AND 1000000),
    desde        date        NOT NULL DEFAULT (now() AT TIME ZONE 'America/Sao_Paulo')::date
                 CHECK (desde BETWEEN DATE '2024-01-01' AND DATE '2030-12-31'),
    motivo       text        CHECK (length(motivo) <= 2000),
    responde_a   bigint      REFERENCES agentes.mural(id)
);
CREATE INDEX IF NOT EXISTS ix_limite_chave ON agentes.limite (loja, regra, desde DESC, id DESC);

CREATE OR REPLACE FUNCTION agentes.limite_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
BEGIN
    NEW.autor     := session_user;
    NEW.criado_em := now();
    IF NEW.loja <> '*' AND NOT EXISTS (SELECT 1 FROM public.dim_lojas l WHERE l.loja = NEW.loja) THEN
        RAISE EXCEPTION 'loja "%" não existe em dim_lojas (use * para o padrão)', NEW.loja
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.limite_carimbar() FROM PUBLIC;

DROP TRIGGER IF EXISTS tg_limite_carimbar ON agentes.limite;
CREATE TRIGGER tg_limite_carimbar
    BEFORE INSERT ON agentes.limite
    FOR EACH ROW EXECUTE FUNCTION agentes.limite_carimbar();

-- 3. Dono por loja ---------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agentes.loja_dono (
    id           bigserial   PRIMARY KEY,
    criado_em    timestamptz NOT NULL DEFAULT now(),
    autor        text        NOT NULL DEFAULT session_user,
    de           text        NOT NULL CHECK (length(btrim(de)) BETWEEN 1 AND 60),
    loja         text        NOT NULL CHECK (length(loja) <= 60),
    dono         text        NOT NULL
                 CHECK (dono IN ('thiago','patricia','larissa','andre','mestre','escala')),
    motivo       text        CHECK (length(motivo) <= 2000)
);
CREATE INDEX IF NOT EXISTS ix_loja_dono ON agentes.loja_dono (loja, id DESC);

CREATE OR REPLACE FUNCTION agentes.loja_dono_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
BEGIN
    NEW.autor     := session_user;
    NEW.criado_em := now();
    IF NOT EXISTS (SELECT 1 FROM public.dim_lojas l WHERE l.loja = NEW.loja) THEN
        RAISE EXCEPTION 'loja "%" não existe em dim_lojas', NEW.loja
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.loja_dono_carimbar() FROM PUBLIC;

DROP TRIGGER IF EXISTS tg_loja_dono_carimbar ON agentes.loja_dono;
CREATE TRIGGER tg_loja_dono_carimbar
    BEFORE INSERT ON agentes.loja_dono
    FOR EACH ROW EXECUTE FUNCTION agentes.loja_dono_carimbar();

-- 4. Views -----------------------------------------------------------------------
CREATE OR REPLACE VIEW agentes.vw_classe_atual
WITH (security_invoker = true) AS
WITH ult AS (
    SELECT DISTINCT ON (coalesce(c.loja, ''), c.anuncio) c.*
      FROM agentes.classificacao c
     ORDER BY coalesce(c.loja, ''), c.anuncio, c.id DESC
), anun AS (
    SELECT e.marketplace::text AS marketplace, e.loja::text AS loja, e.anuncio_id::text AS anuncio,
           string_agg(DISTINCT e.sku, ',' ORDER BY e.sku) AS skus,
           max(e.titulo) AS titulo,
           bool_or(coalesce(e.ativo, false)) AS ativo
      FROM public.dim_estoque_anuncio e
     WHERE e.anuncio_id IS NOT NULL
     GROUP BY 1, 2, 3
), junto AS (
    SELECT coalesce(u.marketplace, a.marketplace)       AS marketplace,
           coalesce(u.loja, a.loja)                     AS loja,
           coalesce(u.anuncio, a.anuncio)               AS anuncio,
           coalesce(u.sku, a.skus)                      AS sku,
           a.skus                                       AS skus_do_anuncio,
           a.titulo,
           a.ativo,
           coalesce(u.classe, 'MANTER')                 AS classe,
           u.id IS NULL                                 AS sem_classe,
           u.motivo, u.de, u.desde, u.ate, u.origem, u.responde_a,
           u.id                                         AS classificacao_id,
           u.criado_em, u.autor
      FROM ult u
      FULL JOIN anun a ON a.loja = u.loja AND a.anuncio = u.anuncio
     WHERE u.id IS NOT NULL OR a.ativo
)
SELECT j.*,
       CASE
           WHEN j.classe = 'EM_NEGOCIACAO'                       THEN 'negociacao'
           WHEN j.classe IN ('NOVO','EM_AVALIACAO','ENTRAR')      THEN 'aquecendo'
           WHEN j.classe IN ('ESCALAR','DEFENDER','MANTER')       THEN 'vendendo'
           ELSE 'saindo'
       END AS etapa,
       coalesce(j.ate < (now() AT TIME ZONE 'America/Sao_Paulo')::date, false) AS vencida
  FROM junto j;

CREATE OR REPLACE VIEW agentes.vw_classe_promover
WITH (security_invoker = true) AS
SELECT c.loja, c.anuncio, c.sku, c.titulo, c.desde, c.classificacao_id, v.unidades
  FROM agentes.vw_classe_atual c
 CROSS JOIN LATERAL (
       SELECT coalesce(sum(f.quantidade), 0) AS unidades
         FROM public.fact_vendas_snapshot f
        WHERE f.loja_origem = c.loja
          AND f.data_venda >= c.desde
          AND (f.codigo_anuncio = c.anuncio
               -- por SKU só na Shopee (a venda não traz o item_id); no ML infla (+23%)
               OR (c.marketplace = 'SHOPEE'
                   AND f.sku IN (SELECT e.sku FROM public.dim_estoque_anuncio e
                             WHERE e.loja = c.loja AND e.anuncio_id = c.anuncio
                               AND e.sku IS NOT NULL)))
       ) v
 WHERE c.classe = 'NOVO'
   AND NOT c.sem_classe
   AND v.unidades > 20;

CREATE OR REPLACE VIEW agentes.vw_limite_atual
WITH (security_invoker = true) AS
WITH ult AS (
    SELECT DISTINCT ON (l.loja, l.regra) l.*
      FROM agentes.limite l
     WHERE l.desde <= (now() AT TIME ZONE 'America/Sao_Paulo')::date
     ORDER BY l.loja, l.regra, l.desde DESC, l.id DESC
), regras AS (
    SELECT DISTINCT regra FROM ult
)
SELECT d.loja::text AS loja, d.marketplace::text AS marketplace, r.regra,
       coalesce(e.valor, p.valor)                         AS valor,
       CASE WHEN e.id IS NOT NULL THEN 'da loja' ELSE 'padrão (*)' END AS origem_valor,
       coalesce(e.de, p.de)                               AS de,
       coalesce(e.desde, p.desde)                         AS desde,
       coalesce(e.motivo, p.motivo)                       AS motivo
  FROM public.dim_lojas d
 CROSS JOIN regras r
  LEFT JOIN ult e ON e.loja = d.loja AND e.regra = r.regra
  LEFT JOIN ult p ON p.loja = '*'    AND p.regra = r.regra
 WHERE coalesce(e.valor, p.valor) IS NOT NULL
UNION ALL
SELECT '*', NULL, u.regra, u.valor, 'padrão (*)', u.de, u.desde, u.motivo
  FROM ult u
 WHERE u.loja = '*';

CREATE OR REPLACE VIEW agentes.vw_loja_dono
WITH (security_invoker = true) AS
SELECT d.loja::text AS loja, d.marketplace::text AS marketplace, u.dono, u.de, u.criado_em AS desde
  FROM public.dim_lojas d
  LEFT JOIN LATERAL (
       SELECT x.dono, x.de, x.criado_em FROM agentes.loja_dono x
        WHERE x.loja = d.loja ORDER BY x.id DESC LIMIT 1) u ON true;

-- 5. Carga inicial (só se vazia) ---------------------------------------------------
INSERT INTO agentes.limite (de, loja, regra, valor, motivo)
SELECT 'Mestre', '*', v.regra, v.valor, v.motivo
  FROM (VALUES
        ('full_min_dias',         21, 'desenho Fase 2 aprovado 01/12/2026'),
        ('full_max_dias',         60, 'desenho Fase 2 aprovado 01/12/2026'),
        ('saldo_ads_shopee_dias',  2, 'desenho Fase 2 aprovado 01/12/2026 (sexta cobre até segunda)'),
        ('margem_final_verde',    10, 'desenho Fase 2 aprovado 01/12/2026 (% da venda)'),
        ('margem_final_vermelho',  6, 'desenho Fase 2 aprovado 01/12/2026 (% da venda)')
       ) AS v(regra, valor, motivo)
 WHERE NOT EXISTS (SELECT 1 FROM agentes.limite);

INSERT INTO agentes.loja_dono (de, loja, dono, motivo)
SELECT 'Mestre', d.loja,
       CASE d.marketplace
           WHEN 'SHOPEE'        THEN 'patricia'
           WHEN 'MERCADO LIVRE' THEN 'larissa'
           WHEN 'AMAZON'        THEN 'larissa'
           WHEN 'TIKTOK'        THEN 'andre'
           WHEN 'SHEIN'         THEN 'andre'
       END,
       'desenho Fase 2 aprovado 01/12/2026'
  FROM public.dim_lojas d
 WHERE d.marketplace IN ('SHOPEE','MERCADO LIVRE','AMAZON','TIKTOK','SHEIN')
   AND NOT EXISTS (SELECT 1 FROM agentes.loja_dono);

-- 6. Permissões: zera e concede de novo (mesmo desenho do mural) -----------------
REVOKE ALL ON ALL TABLES    IN SCHEMA agentes FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA agentes FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura;

GRANT USAGE ON SCHEMA agentes TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT SELECT ON agentes.mural, agentes.vw_mural_aberto, agentes.vw_mural_conversa, agentes.vw_pendencias,
                agentes.classificacao, agentes.limite, agentes.loja_dono,
                agentes.vw_classe_atual, agentes.vw_classe_promover, agentes.vw_limite_atual,
                agentes.vw_loja_dono
      TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT INSERT (criado_em, autor, de, para, tipo, assunto, marketplace, loja, sku,
              anuncio, texto, responde_a, dono, prazo, status)
      ON agentes.mural TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT INSERT (criado_em, autor, de, marketplace, loja, anuncio, sku, classe, motivo,
              desde, ate, origem, responde_a)
      ON agentes.classificacao TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT INSERT (criado_em, autor, de, loja, regra, valor, desde, motivo, responde_a)
      ON agentes.limite TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT INSERT (criado_em, autor, de, loja, dono, motivo)
      ON agentes.loja_dono TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT USAGE ON SEQUENCE agentes.mural_id_seq, agentes.classificacao_id_seq,
                        agentes.limite_id_seq, agentes.loja_dono_id_seq
      TO agentes_leitura, patricia_leitura, larissa_leitura;

-- 7. Conferência -------------------------------------------------------------------
DO $$
DECLARE
    r        text;
    t        text;
    problema text;
BEGIN
    FOREACH r IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura'] LOOP
        FOREACH t IN ARRAY ARRAY['agentes.mural','agentes.classificacao','agentes.limite','agentes.loja_dono'] LOOP
            IF has_table_privilege(r, t, 'UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN')
               OR has_any_column_privilege(r, t, 'UPDATE, REFERENCES') THEN
                RAISE EXCEPTION '% pode alterar/apagar %. Nada foi gravado.', r, t;
            END IF;
            IF NOT has_table_privilege(r, t, 'SELECT')
               OR NOT has_column_privilege(r, t, 'de', 'INSERT') THEN
                RAISE EXCEPTION '% ficou sem SELECT/INSERT em %. Nada foi gravado.', r, t;
            END IF;
            IF has_column_privilege(r, t, 'id', 'INSERT') THEN
                RAISE EXCEPTION '% pode escolher o id em %. Nada foi gravado.', r, t;
            END IF;
            IF has_sequence_privilege(r, t || '_id_seq', 'UPDATE') THEN
                RAISE EXCEPTION '% pode mexer na sequência de %. Nada foi gravado.', r, t;
            END IF;
        END LOOP;
        FOREACH t IN ARRAY ARRAY['agentes.vw_mural_aberto','agentes.vw_mural_conversa','agentes.vw_pendencias',
                                 'agentes.vw_classe_atual','agentes.vw_classe_promover',
                                 'agentes.vw_limite_atual','agentes.vw_loja_dono'] LOOP
            IF NOT has_table_privilege(r, t, 'SELECT')
               OR has_table_privilege(r, t, 'INSERT, UPDATE, DELETE, TRUNCATE, MAINTAIN') THEN
                RAISE EXCEPTION '% com permissão errada em %. Nada foi gravado.', r, t;
            END IF;
        END LOOP;
        IF has_schema_privilege(r, 'agentes', 'CREATE') THEN
            RAISE EXCEPTION '% pode criar objeto no schema agentes. Nada foi gravado.', r;
        END IF;
        -- as views leem estas do public: sem elas a view quebra para a pessoa
        IF NOT has_table_privilege(r, 'public.dim_estoque_anuncio', 'SELECT')
           OR NOT has_table_privilege(r, 'public.fact_vendas_snapshot', 'SELECT')
           OR NOT has_table_privilege(r, 'public.dim_lojas', 'SELECT') THEN
            RAISE EXCEPTION '% não lê dim_estoque_anuncio/fact_vendas_snapshot/dim_lojas. Nada foi gravado.', r;
        END IF;
    END LOOP;

    SELECT string_agg(relname, ', ') INTO problema
      FROM pg_class
     WHERE relnamespace = 'agentes'::regnamespace
       AND relkind IN ('r','p','v','m','f')
       AND relname NOT IN ('mural','vw_mural_aberto','vw_mural_conversa','vw_pendencias',
                           'classificacao','limite','loja_dono',
                           'vw_classe_atual','vw_classe_promover','vw_limite_atual','vw_loja_dono');
    IF problema IS NOT NULL THEN
        RAISE EXCEPTION 'Objeto inesperado no schema agentes: %. Nada foi gravado.', problema;
    END IF;

    IF (SELECT count(*) FROM agentes.vw_limite_atual WHERE loja = '*'
         AND regra IN ('full_min_dias','full_max_dias','saldo_ads_shopee_dias',
                       'margem_final_verde','margem_final_vermelho')) <> 5 THEN
        RAISE EXCEPTION 'Faltam limites padrão do desenho (eram 5). Nada foi gravado.';
    END IF;
    -- loja sem dono só avisa (Magalu-Nala é de propósito; loja nova aparece aqui)

    RAISE NOTICE 'OK Fase 2: classificacao, limite, loja_dono + 4 views. Limites padrão: 5. Lojas sem dono: %.',
        (SELECT coalesce(string_agg(loja, ', '), 'nenhuma') FROM agentes.vw_loja_dono WHERE dono IS NULL);
END
$$;

COMMIT;

-- =============================================================================
-- PASSO SEGUINTE, no PC do Thiago, chave agentes_leitura:
--     python C:\Users\thiag\Nala-Analises\mural.py provar
-- Tem que terminar com "PROVA OK".
-- =============================================================================
