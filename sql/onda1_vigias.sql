-- =============================================================================
-- ONDA 1 DE VIGIAS (12/12/2026), ARQUIVO ÚNICO — modo sombra, dado atrasado,
-- pós-venda, galpão e vencimento da aprovação dos testes de escala
-- (mural #342 e #339; construção autorizada pelo Thiago em 12/12)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala-onda1\sql\onda1_vigias.sql (ramo feat/onda1-sql)
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez. É UMA transação só:
--             qualquer desvio => ERRO => nada fica gravado. No fim: "ok = 10 de 10".
-- QUANDO: fora das 04:00 a 06:45, das 08:00 às 08:20 e das 10:00 às 10:20 (Brasília).
--         ANTES do merge do código (nala-analises, feat/onda1).
-- PRÉ-REQUISITO: Fases 3a, 3b, vigias_dez_leitura.sql e agentes_fase3c2_testes.sql (estão).
-- DESFAZER: onda1_vigias_DESFAZER.sql (mesma pasta). Apaga o histórico da sombra.
--
-- O QUE FAZ
--   A. agentes.vigia_sombra (só INSERT e SELECT): o que cada vigia em teste TERIA
--      alarmado, 1 vez por dia. Robô e Mestre inserem; Patricia e Larissa só leem.
--      Leitura por COLUNA para o robô (datas de coleta) e motivo 'sem_rodada' em
--      agentes.envio (aviso de que ontem o robô não rodou).
--   B. Leitura por COLUNA para o robô: reclamações, reputação, kits e categoria do
--      produto. Nenhuma coluna com dado de comprador.
--   C. A aprovação de gasto dos testes vence na quinta seguinte (#339): função
--      teste_aprovacao_vence e 3 colunas no fim de vw_teste_status / vw_teste_ativo.
-- O QUE NÃO FAZ: não liga vigia nenhum; não altera alarme, mural nem teste gravado.
-- ATENÇÃO: rodar DE NOVO a 3b (agentes_fase3b_avisos.sql) ou a 3c-2 desfaz partes
--   deste arquivo; se um dia precisar, rodar este outra vez depois.
-- É SEGURO RODAR DE NOVO.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- =============================================================================
-- PARTE A: MODO SOMBRA E DADO ATRASADO
-- =============================================================================
-- 0. Pré-condições ------------------------------------------------------------------
DO $$
DECLARE
    x text;
BEGIN
    FOREACH x IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura','agentes_vigia'] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = x) THEN
            RAISE EXCEPTION 'papel % não existe. Nada foi aplicado.', x;
        END IF;
    END LOOP;
    FOREACH x IN ARRAY ARRAY['agentes.alarme','agentes.envio','agentes.vw_config_atual','public.dim_lojas',
                             'public.fact_vendas_snapshot','public.fact_pedidos_itens_marketplace',
                             'public.fact_pedidos_itens_amazon','public.fact_estoque_diario',
                             'public.fact_preco_anuncio','public.fact_visitas_anuncio',
                             'public.fact_saude_anuncio','public.fact_reclamacoes',
                             'public.fact_reputacao_loja','public.fact_ads_campanha_config',
                             'public.fact_ads_performance','public.fact_ads_diario_loja',
                             'public.dim_fonte_dados'] LOOP
        IF to_regclass(x) IS NULL THEN
            RAISE EXCEPTION '% não existe. Nada foi aplicado.', x;
        END IF;
    END LOOP;
END
$$;

-- 1. Tabela da sombra ---------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agentes.vigia_sombra (
    id           bigserial   PRIMARY KEY,
    criado_em    timestamptz NOT NULL DEFAULT now(),
    autor        text        NOT NULL DEFAULT session_user,
    dia          date        NOT NULL,                              -- São Paulo (o gatilho preenche)
    tipo         text        NOT NULL DEFAULT 'alarme' CHECK (tipo IN ('alarme','rodada')),
    vigia        text        NOT NULL CHECK (vigia ~ '^[a-z][a-z0-9_]{2,40}$'),
    regra        text        NOT NULL CHECK (regra ~ '^[a-z][a-z0-9_]{2,40}$'),
    marketplace  text        CHECK (length(marketplace) <= 40),     -- o gatilho preenche pela loja
    loja         text        CHECK (length(loja) <= 60),
    anuncio      text        CHECK (length(btrim(anuncio)) BETWEEN 1 AND 60),
    sku          text        CHECK (length(sku) <= 200),
    titulo       text        CHECK (length(titulo) <= 300),
    medida       numeric,
    limite       numeric,
    cor          text        CHECK (cor IN ('vermelho','amarelo')),
    em_jogo_rs   numeric     CHECK (em_jogo_rs BETWEEN -100000000 AND 100000000),
    causa        text        CHECK (length(causa) <= 2000),
    resumo       text        CHECK (length(resumo) <= 2000),
    dono         text        CHECK (dono IN ('thiago','patricia','larissa','andre','mestre','escala')),
    janela       text        CHECK (length(janela) <= 60),
    detalhe      jsonb       CHECK (pg_column_size(detalhe) <= 20000),
    CONSTRAINT vigia_sombra_coerente CHECK (
        CASE WHEN tipo = 'alarme' THEN loja IS NOT NULL AND anuncio IS NOT NULL AND cor IS NOT NULL
             ELSE regra = 'rodada' AND loja IS NULL AND anuncio IS NULL AND cor IS NULL END)
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_vigia_sombra_dia
    ON agentes.vigia_sombra (vigia, dia, tipo, regra, loja, anuncio) NULLS NOT DISTINCT;

COMMENT ON TABLE agentes.vigia_sombra IS
    'Modo sombra dos vigias (Onda 1, 12/12/2026): o que o vigia em teste TERIA alarmado. '
    'tipo alarme = 1 por vigia+regra+loja+anúncio por dia; tipo rodada = o vigia rodou nesse dia '
    '(medida = quantos alarmes). Ninguém é avisado. APPEND-ONLY. Resumo: sombra.py resumo. '
    'Para ligar: agentes.config, chave vigia_<nome>_modo = ligado.';

-- mesmas travas do agentes.alarme: assim a sombra já acusa o que o alarme recusaria
CREATE OR REPLACE FUNCTION agentes.vigia_sombra_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
DECLARE
    mkt text;
BEGIN
    NEW.autor       := session_user;
    NEW.criado_em   := now();
    NEW.dia         := (now() AT TIME ZONE 'America/Sao_Paulo')::date;
    NEW.marketplace := NULL;
    IF NEW.tipo = 'alarme' THEN
        SELECT l.marketplace INTO mkt FROM public.dim_lojas l WHERE l.loja = NEW.loja;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'loja "%" não existe em dim_lojas', NEW.loja USING ERRCODE = 'check_violation';
        END IF;
        NEW.marketplace := mkt;
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.vigia_sombra_carimbar() FROM PUBLIC;

DROP TRIGGER IF EXISTS tg_vigia_sombra_carimbar ON agentes.vigia_sombra;
CREATE TRIGGER tg_vigia_sombra_carimbar
    BEFORE INSERT ON agentes.vigia_sombra
    FOR EACH ROW EXECUTE FUNCTION agentes.vigia_sombra_carimbar();

-- 2. Permissões da tabela nova ------------------------------------------------------
REVOKE ALL ON agentes.vigia_sombra
    FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;
REVOKE ALL ON SEQUENCE agentes.vigia_sombra_id_seq
    FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;
GRANT SELECT ON agentes.vigia_sombra
    TO agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;
GRANT INSERT (criado_em, autor, dia, tipo, vigia, regra, marketplace, loja, anuncio, sku, titulo,
              medida, limite, cor, em_jogo_rs, causa, resumo, dono, janela, detalhe)
    ON agentes.vigia_sombra TO agentes_leitura, agentes_vigia;
GRANT USAGE ON SEQUENCE agentes.vigia_sombra_id_seq TO agentes_leitura, agentes_vigia;

-- 3. O que o vigia de dado atrasado lê (o robô já lê fact_ads_performance e dim_lojas
--    inteiras; o resto é só loja + datas) -------------------------------------------
GRANT SELECT (loja, data, data_captura)               ON public.fact_estoque_diario            TO agentes_vigia;
GRANT SELECT (loja, data, capturado_em)               ON public.fact_preco_anuncio             TO agentes_vigia;
GRANT SELECT (loja, data, data_importacao)            ON public.fact_visitas_anuncio           TO agentes_vigia;
GRANT SELECT (loja, data, data_importacao)            ON public.fact_saude_anuncio             TO agentes_vigia;
GRANT SELECT (loja, data_captura, status_campanha)    ON public.fact_ads_campanha_config       TO agentes_vigia;
GRANT SELECT (loja, data, marketplace, data_importacao) ON public.fact_ads_diario_loja         TO agentes_vigia;
GRANT SELECT (loja_origem, data_venda, data_processamento) ON public.fact_vendas_snapshot      TO agentes_vigia;
GRANT SELECT (loja, data_venda, atualizado_coleta_em) ON public.fact_pedidos_itens_marketplace TO agentes_vigia;
GRANT SELECT (loja, data_venda, coletado_em)          ON public.fact_pedidos_itens_amazon      TO agentes_vigia;
GRANT SELECT (loja, data, data_importacao)            ON public.fact_reputacao_loja            TO agentes_vigia;
GRANT SELECT (loja, data_importacao)                  ON public.fact_reclamacoes               TO agentes_vigia;
GRANT SELECT (loja, assunto, fonte)                   ON public.dim_fonte_dados                TO agentes_vigia;

-- 4. Motivo novo de aviso: 'sem_rodada' (ontem o robô não rodou) --------------------
ALTER TABLE agentes.envio DROP CONSTRAINT IF EXISTS envio_motivo_check;
ALTER TABLE agentes.envio ADD CONSTRAINT envio_motivo_check
    CHECK (motivo IN ('diario','falha','atraso','teste','sem_rodada'));

-- 5. Conferência --------------------------------------------------------------------
DO $$
DECLARE
    r RECORD;
    x text;
BEGIN
    -- 5a. a tabela da sombra: ninguém altera, apaga nem escolhe o id
    FOREACH x IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura','agentes_vigia'] LOOP
        IF NOT has_table_privilege(x, 'agentes.vigia_sombra', 'SELECT') THEN
            RAISE EXCEPTION '% não lê a sombra. Nada foi gravado.', x;
        END IF;
        IF has_table_privilege(x, 'agentes.vigia_sombra', 'UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN')
           OR has_any_column_privilege(x, 'agentes.vigia_sombra', 'UPDATE, REFERENCES')
           OR has_column_privilege(x, 'agentes.vigia_sombra', 'id', 'INSERT')
           OR has_sequence_privilege(x, 'agentes.vigia_sombra_id_seq', 'UPDATE') THEN
            RAISE EXCEPTION '% pode alterar/apagar a sombra ou escolher o id. Nada foi gravado.', x;
        END IF;
        IF has_any_column_privilege(x, 'agentes.vigia_sombra', 'INSERT') <> (x IN ('agentes_leitura','agentes_vigia')) THEN
            RAISE EXCEPTION '% com INSERT errado na sombra. Nada foi gravado.', x;
        END IF;
    END LOOP;
    IF has_table_privilege('public', 'agentes.vigia_sombra', 'SELECT') THEN
        RAISE EXCEPTION 'PUBLIC lê a sombra. Nada foi gravado.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = 'agentes.vigia_sombra'::regclass
                      AND tgname = 'tg_vigia_sombra_carimbar' AND tgenabled = 'O') THEN
        RAISE EXCEPTION 'gatilho da sombra não está ativo. Nada foi gravado.';
    END IF;

    -- 5b. o robô lê cada coluna que o vigia usa
    FOR r IN SELECT * FROM (VALUES
        ('fact_estoque_diario','loja'), ('fact_estoque_diario','data'), ('fact_estoque_diario','data_captura'),
        ('fact_preco_anuncio','loja'), ('fact_preco_anuncio','data'), ('fact_preco_anuncio','capturado_em'),
        ('fact_visitas_anuncio','loja'), ('fact_visitas_anuncio','data'), ('fact_visitas_anuncio','data_importacao'),
        ('fact_saude_anuncio','loja'), ('fact_saude_anuncio','data'), ('fact_saude_anuncio','data_importacao'),
        ('fact_ads_campanha_config','loja'), ('fact_ads_campanha_config','data_captura'),
        ('fact_ads_campanha_config','status_campanha'), ('fact_ads_performance','loja'),
        ('fact_ads_performance','data'), ('fact_ads_diario_loja','loja'), ('fact_ads_diario_loja','data'),
        ('fact_ads_diario_loja','marketplace'), ('fact_ads_diario_loja','data_importacao'),
        ('fact_vendas_snapshot','loja_origem'), ('fact_vendas_snapshot','data_venda'),
        ('fact_vendas_snapshot','data_processamento'), ('fact_pedidos_itens_marketplace','loja'),
        ('fact_pedidos_itens_marketplace','data_venda'), ('fact_pedidos_itens_marketplace','atualizado_coleta_em'),
        ('fact_pedidos_itens_amazon','loja'), ('fact_pedidos_itens_amazon','data_venda'),
        ('fact_pedidos_itens_amazon','coletado_em'), ('fact_reputacao_loja','loja'), ('fact_reputacao_loja','data'),
        ('fact_reputacao_loja','data_importacao'), ('fact_reclamacoes','loja'), ('fact_reclamacoes','data_importacao'),
        ('dim_fonte_dados','loja'), ('dim_fonte_dados','assunto'), ('dim_fonte_dados','fonte'),
        ('dim_lojas','loja'), ('dim_lojas','marketplace'), ('dim_lojas','visivel_no_painel')) v(tab, col)
    LOOP
        IF NOT has_column_privilege('agentes_vigia', 'public.' || r.tab, r.col, 'SELECT') THEN
            RAISE EXCEPTION 'agentes_vigia não lê %.%. Nada foi gravado.', r.tab, r.col;
        END IF;
    END LOOP;

    -- 5c. e continua sem escrever em nenhuma tabela do sistema
    FOR r IN SELECT c.oid, c.relname FROM pg_class c
              WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r','p','v','m','f')
    LOOP
        IF has_table_privilege('agentes_vigia', r.oid, 'INSERT, UPDATE, DELETE, TRUNCATE')
           OR has_any_column_privilege('agentes_vigia', r.oid, 'INSERT, UPDATE') THEN
            RAISE EXCEPTION 'agentes_vigia pode escrever em public.%. Nada foi gravado.', r.relname;
        END IF;
    END LOOP;

    -- 5d. o aviso novo é aceito, e a regra velha do envio continua
    IF (SELECT pg_get_constraintdef(oid) FROM pg_constraint
         WHERE conrelid = 'agentes.envio'::regclass AND conname = 'envio_motivo_check') NOT LIKE '%sem_rodada%' THEN
        RAISE EXCEPTION 'agentes.envio não aceita o motivo sem_rodada. Nada foi gravado.';
    END IF;

    RAISE NOTICE 'OK Onda 1 parte A: vigia_sombra, leitura do vigia de dado atrasado e motivo sem_rodada.';
END
$$;

-- =============================================================================
-- PARTE B: LEITURA: PÓS-VENDA E GALPÃO
-- =============================================================================
-- 0. Pré-condições
DO $$
DECLARE
    t TEXT;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentes_vigia') THEN
        RAISE EXCEPTION 'papel agentes_vigia não existe. Nada foi aplicado.';
    END IF;
    IF to_regclass('agentes.vigia_sombra') IS NULL THEN
        RAISE EXCEPTION 'rode antes o onda1_parte_A.sql (falta agentes.vigia_sombra). Nada foi aplicado.';
    END IF;
    FOREACH t IN ARRAY ARRAY['public.fact_reclamacoes', 'public.fact_reputacao_loja',
                             'public.dim_kit_composicao', 'public.dim_produtos'] LOOP
        IF to_regclass(t) IS NULL THEN
            RAISE EXCEPTION 'tabela % não existe. Nada foi aplicado.', t;
        END IF;
    END LOOP;
END
$$;

-- 1. Pós-venda
GRANT SELECT (marketplace, loja, id_caso, tipo, status, motivo_codigo, motivo_nome, numero_pedido,
              codigo_anuncio, sku, valor, item_exato, data_abertura, data_importacao)
    ON public.fact_reclamacoes TO agentes_vigia;
GRANT SELECT (marketplace, loja, data, nivel, medalha, periodo_dias, vendas_periodo,
              taxa_reclamacao, taxa_atraso, taxa_cancelamento)
    ON public.fact_reputacao_loja TO agentes_vigia;

-- 2. Galpão
GRANT SELECT (kit_sku, peca_sku, quantidade) ON public.dim_kit_composicao TO agentes_vigia;
GRANT SELECT (categoria) ON public.dim_produtos TO agentes_vigia;

-- 3. Conferência
DO $$
DECLARE
    r RECORD;
    t TEXT;
    p TEXT;
BEGIN
    -- 3a. tudo o que os dois vigias leem é legível pelo robô (o novo e o que ele já lia)
    FOR r IN
        SELECT v.tab, trim(c.col) AS col FROM (VALUES
            ('public.fact_reclamacoes', 'marketplace,loja,id_caso,tipo,status,motivo_codigo,motivo_nome,numero_pedido,codigo_anuncio,sku,valor,item_exato,data_abertura,data_importacao'),
            ('public.fact_reputacao_loja', 'marketplace,loja,data,nivel,medalha,periodo_dias,vendas_periodo,taxa_reclamacao,taxa_atraso,taxa_cancelamento'),
            ('public.dim_kit_composicao', 'kit_sku,peca_sku,quantidade'),
            ('public.dim_produtos', 'sku,nome,categoria'),
            ('public.dim_sku_mapeamento', 'sku_errado,sku_correto'),
            ('public.dim_estoque_anuncio', 'marketplace,loja,anuncio_id,estoque_id,sku,titulo,ativo'),
            ('public.fact_estoque_diario', 'marketplace,loja,estoque_id,data,full_disponivel,full_em_transferencia,galpao_disponivel'),
            ('public.fact_vendas_snapshot', 'marketplace_origem,loja_origem,numero_pedido,data_venda,sku,codigo_anuncio,logistica,quantidade,margem_total'),
            ('public.fact_pedidos_itens_marketplace', 'marketplace,loja,numero_pedido,sku,id_anuncio_plataforma,data_venda'),
            ('agentes.vw_classe_atual', 'loja,anuncio,sku,classe'),
            ('agentes.vw_limite_atual', 'loja,regra,valor'),
            ('agentes.vw_loja_dono', 'loja,dono'),
            ('agentes.vw_config_atual', 'chave,valor')) v(tab, cols)
        CROSS JOIN LATERAL unnest(string_to_array(v.cols, ',')) AS c(col)
    LOOP
        IF NOT has_column_privilege('agentes_vigia', r.tab, r.col, 'SELECT') THEN
            RAISE EXCEPTION 'agentes_vigia não lê %.%. Nada foi gravado.', r.tab, r.col;
        END IF;
    END LOOP;

    -- 3b. o robô continua SEM escrita nessas tabelas
    FOREACH t IN ARRAY ARRAY['public.fact_reclamacoes', 'public.fact_reputacao_loja',
                             'public.dim_kit_composicao', 'public.dim_produtos'] LOOP
        FOREACH p IN ARRAY ARRAY['INSERT', 'UPDATE'] LOOP
            IF has_any_column_privilege('agentes_vigia', t, p) THEN
                RAISE EXCEPTION 'agentes_vigia tem % em %. Nada foi gravado.', p, t;
            END IF;
        END LOOP;
        FOREACH p IN ARRAY ARRAY['DELETE', 'TRUNCATE'] LOOP
            IF has_table_privilege('agentes_vigia', t, p) THEN
                RAISE EXCEPTION 'agentes_vigia tem % em %. Nada foi gravado.', p, t;
            END IF;
        END LOOP;
    END LOOP;

    -- 3c. nada a mais: detalhe (JSON da API) e os dados de dinheiro do caso ficam fechados
    FOREACH p IN ARRAY ARRAY['detalhe', 'pedido_id', 'pack_id', 'resultado', 'beneficiado', 'status_dinheiro'] LOOP
        IF has_column_privilege('agentes_vigia', 'public.fact_reclamacoes', p, 'SELECT') THEN
            RAISE EXCEPTION 'agentes_vigia lê a coluna % de fact_reclamacoes. Nada foi gravado.', p;
        END IF;
    END LOOP;
    IF has_column_privilege('agentes_vigia', 'public.fact_reputacao_loja', 'detalhe', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia lê detalhe de fact_reputacao_loja. Nada foi gravado.';
    END IF;
END
$$;

-- =============================================================================
-- PARTE C: APROVAÇÃO DOS TESTES VENCE NA QUINTA
-- =============================================================================
-- 0. Guarda --------------------------------------------------------------------------
DO $$
DECLARE r text;
BEGIN
    FOREACH r IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura','agentes_vigia'] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
            RAISE EXCEPTION 'papel % não existe. Nada foi aplicado.', r;
        END IF;
    END LOOP;
    IF to_regclass('agentes.vw_teste_status') IS NULL OR to_regclass('agentes.vw_teste_ativo') IS NULL
       OR to_regprocedure('agentes.teste_gasto_dia(jsonb)') IS NULL THEN
        RAISE EXCEPTION 'falta rodar agentes_fase3c2_testes.sql antes. Nada foi aplicado.';
    END IF;
END
$$;

-- como cada teste está antes, para a conferência
CREATE TEMP TABLE onda1c_antes ON COMMIT DROP AS
SELECT id, status, plano, plano_pendente, plano_desde, gasto_plano_dia, aprovado_dia, aprovado_desde, dias_sem_leitura
  FROM agentes.vw_teste_status;

-- 1. Até quando a aprovação vale ---------------------------------------------------------
--    Espelho do aprovacao_vence() do acompanhar_testes.py: mudou um, mudar o outro.
CREATE OR REPLACE FUNCTION agentes.teste_aprovacao_vence(d date)
RETURNS date
LANGUAGE sql
IMMUTABLE
STRICT
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
    -- isodow: quinta = 4. Sempre de 1 a 7 dias depois; nunca antes de 17/12/2026 (1ª quinta da regra)
    SELECT greatest(d + ((10 - extract(isodow FROM d)::int) % 7 + 1), DATE '2026-12-17')
$$;
REVOKE ALL ON FUNCTION agentes.teste_aprovacao_vence(date) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION agentes.teste_aprovacao_vence(date)
    TO agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;      -- a view usa

-- 2. Views (colunas novas só no fim: os GRANTs que existem ficam) ------------------------------
CREATE OR REPLACE VIEW agentes.vw_teste_status
WITH (security_invoker = true) AS
SELECT t.id, t.criado_em, t.autor, t.de, t.nome, t.marketplace, t.loja, t.anuncio, t.sku,
       t.titulo, t.executa,
       coalesce(t.dono, d.dono)                                       AS dono,
       t.marco_zero,
       CASE WHEN k.vale THEN v.plano ELSE u.plano END                 AS plano,
       CASE WHEN k.vale THEN v.desde ELSE u.desde END                 AS plano_desde,
       t.origem_mural,
       CASE WHEN r.id IS NOT NULL THEN 'encerrado'
            WHEN NOT k.vale       THEN 'esperando_aprovacao'
            ELSE 'ativo' END                                          AS status,
       r.resultado, r.texto AS resultado_texto, r.data_ref AS encerrado_dia,
       l.ultima_leitura,
       (now() AT TIME ZONE 'America/Sao_Paulo')::date
           - greatest(l.ultima_leitura, t.marco_zero, ad.desde)       AS dias_sem_leitura,
       c.data_ref AS ultima_checagem_dia, c.medida AS ultima_medida,
       -- aprovação de gasto (#339); aprovado_dia = o teto EM VIGOR (nulo se venceu)
       CASE WHEN k.vale THEN v.gasto ELSE u.gasto END                 AS gasto_plano_dia,
       (CASE WHEN k.vencida THEN NULL ELSE ap.valor_dia END)::numeric(10,2) AS aprovado_dia, ap.aprovado_por, ap.data_ref AS aprovado_em,
       ap.responde_a AS aprovado_mural, ap.referencia AS aprovado_ref,
       ad.desde                                                       AS aprovado_desde,
       CASE WHEN k.vale AND v.ev <> u.ev THEN u.plano END             AS plano_pendente,
       -- validade da aprovação (C11)
       k.vence_em                                                     AS aprovacao_vence_em,
       k.vencida                                                      AS aprovacao_vencida,
       (CASE WHEN k.vencida THEN ap.valor_dia END)::numeric(10,2)     AS aprovado_vencido_dia
  FROM agentes.teste t
  LEFT JOIN agentes.vw_loja_dono d ON d.loja = t.loja
  -- a última aprovação do Thiago (o teto em R$/dia de ads)
  LEFT JOIN LATERAL (
       SELECT e.valor_dia, e.aprovado_por, e.data_ref, e.responde_a, e.referencia
         FROM agentes.teste_evento e
        WHERE e.teste_id = t.id AND e.tipo = 'aprovacao' ORDER BY e.id DESC LIMIT 1) ap ON true
  -- u = o último plano escrito (o da criação tem ev 0); v = o último plano COBERTO
  -- (sem ads ou com ads até o aprovado): é o que vale
  CROSS JOIN LATERAL (
       SELECT x.ev, x.plano, x.desde, agentes.teste_gasto_dia(x.plano) AS gasto
         FROM (SELECT 0::bigint AS ev, t.plano AS plano, t.marco_zero AS desde
               UNION ALL
               SELECT e.id, e.plano, e.data_ref FROM agentes.teste_evento e
                WHERE e.teste_id = t.id AND e.tipo = 'plano') x
        ORDER BY x.ev DESC LIMIT 1) u
  LEFT JOIN LATERAL (
       SELECT y.ev, y.plano, y.desde, y.gasto
         FROM (SELECT x.ev, x.plano, x.desde, agentes.teste_gasto_dia(x.plano) AS gasto
                 FROM (SELECT 0::bigint AS ev, t.plano AS plano, t.marco_zero AS desde
                       UNION ALL
                       SELECT e.id, e.plano, e.data_ref FROM agentes.teste_evento e
                        WHERE e.teste_id = t.id AND e.tipo = 'plano') x) y
        WHERE y.gasto = 0 OR y.gasto <= ap.valor_dia
        ORDER BY y.ev DESC LIMIT 1) v ON true
  -- a aprovação vale até a quinta seguinte, inclusive (valor 0 = retirada: não vence). Vencida, o
  -- plano com ads para e espera: não volta a um plano antigo sem ads
  CROSS JOIN LATERAL (
       SELECT w.vence_em, w.vencida, v.ev IS NOT NULL AND NOT (w.vencida AND v.gasto > 0) AS vale
         FROM (SELECT x.vence_em,
                      coalesce((now() AT TIME ZONE 'America/Sao_Paulo')::date > x.vence_em, false) AS vencida
                 FROM (SELECT CASE WHEN ap.valor_dia > 0
                                   THEN agentes.teste_aprovacao_vence(ap.data_ref) END AS vence_em) x) w) k
  -- desde quando o gasto do plano em vigor está aprovado: a 1ª aprovação que o cobre depois da última
  -- que não cobria ou que venceu sem renovar (o tempo sem aprovação não conta contra a dona)
  LEFT JOIN LATERAL (
       SELECT min(q.data_ref) AS desde
         FROM (SELECT z.id, z.data_ref,
                      max(z.id) FILTER (WHERE z.valor_dia < v.gasto) OVER ()             AS ultima_que_nao_cobria,
                      max(z.id) FILTER (WHERE z.data_ref > z.anterior_valia_ate) OVER () AS ultimo_recomeco
                 FROM (SELECT e.id, e.data_ref, e.valor_dia,
                              agentes.teste_aprovacao_vence(lag(e.data_ref) OVER (ORDER BY e.id)) AS anterior_valia_ate
                         FROM agentes.teste_evento e
                        WHERE e.teste_id = t.id AND e.tipo = 'aprovacao') z) q
        WHERE k.vale AND v.gasto > 0
          AND q.id > coalesce(q.ultima_que_nao_cobria, 0) AND q.id >= coalesce(q.ultimo_recomeco, 0)) ad ON true
  LEFT JOIN LATERAL (
       SELECT e.id, e.resultado, e.texto, e.data_ref FROM agentes.teste_evento e
        WHERE e.teste_id = t.id AND e.tipo = 'resultado' ORDER BY e.id LIMIT 1) r ON true
  LEFT JOIN LATERAL (
       SELECT max(e.data_ref) AS ultima_leitura FROM agentes.teste_evento e
        WHERE e.teste_id = t.id AND e.tipo IN ('leitura', 'plano', 'resultado')) l ON true
  LEFT JOIN LATERAL (
       SELECT e.data_ref, e.medida FROM agentes.teste_evento e
        WHERE e.teste_id = t.id AND e.tipo = 'checagem' ORDER BY e.id DESC LIMIT 1) c ON true;

COMMENT ON VIEW agentes.vw_teste_status IS
    'Cada teste com status (esperando_aprovacao | ativo | encerrado), plano em vigor (o último '
    'sem ads ou com ads até o valor aprovado pelo Thiago), plano_pendente (revisão esperando '
    'aprovação), aprovação (vale até aprovacao_vence_em, a quinta seguinte; vencida = volta a '
    'esperar, aprovado_dia nulo e o valor em aprovado_vencido_dia), resultado, última leitura e dias sem leitura (contados do marco zero '
    'ou da aprovação se não houver leitura depois), última checagem do vigia. Fase 3c-2.';

CREATE OR REPLACE VIEW agentes.vw_teste_ativo
WITH (security_invoker = true) AS
SELECT s.* FROM agentes.vw_teste_status s WHERE s.status = 'ativo';

-- 3. Conferência -----------------------------------------------------------------------
DO $$
DECLARE
    r text;
    t text;
    ruins text;
BEGIN
    -- 3a. as datas da regra
    SELECT string_agg(x.d::text || ' deu ' || agentes.teste_aprovacao_vence(x.d)::text, '; ') INTO ruins
      FROM (VALUES (DATE '2026-12-01', DATE '2026-12-17'), (DATE '2026-12-10', DATE '2026-12-17'),
                   (DATE '2026-12-16', DATE '2026-12-17'), (DATE '2026-12-17', DATE '2026-12-24'),
                   (DATE '2026-12-18', DATE '2026-12-24'), (DATE '2026-12-20', DATE '2026-12-24'),
                   (DATE '2026-12-23', DATE '2026-12-24'), (DATE '2026-12-24', DATE '2026-12-31'),
                   (DATE '2026-12-31', DATE '2027-01-07')) AS x(d, certo)
     WHERE agentes.teste_aprovacao_vence(x.d) IS DISTINCT FROM x.certo;
    IF ruins IS NOT NULL THEN
        RAISE EXCEPTION 'data de vencimento errada: %. Nada foi gravado.', ruins;
    END IF;

    -- 3b. quem não está vencido não mudou em nada
    SELECT string_agg('#' || a.id, ', ') INTO ruins
      FROM onda1c_antes a LEFT JOIN agentes.vw_teste_status s ON s.id = a.id
     WHERE s.id IS NULL
        OR (NOT s.aprovacao_vencida
            AND (s.status, s.plano, s.plano_pendente, s.plano_desde, s.gasto_plano_dia, s.aprovado_dia)
                IS DISTINCT FROM (a.status, a.plano, a.plano_pendente, a.plano_desde, a.gasto_plano_dia, a.aprovado_dia));
    IF ruins IS NOT NULL OR (SELECT count(*) FROM onda1c_antes) <> (SELECT count(*) FROM agentes.vw_teste_status) THEN
        RAISE EXCEPTION 'a view mudou teste que não venceu (%). Nada foi gravado.', ruins;
    END IF;

    -- 3c. vencido nunca está ativo com ads, e quem está ativo com ads tem aprovação em dia
    IF EXISTS (SELECT 1 FROM agentes.vw_teste_status s
                WHERE s.aprovacao_vencida IS NULL
                   OR (s.status = 'ativo' AND s.gasto_plano_dia > 0
                       AND (s.aprovacao_vencida OR s.aprovado_dia IS NULL OR s.aprovado_dia < s.gasto_plano_dia))
                   OR (s.aprovacao_vencida AND (s.aprovado_dia IS NOT NULL OR s.aprovado_vencido_dia IS NULL))) THEN
        RAISE EXCEPTION 'teste com aprovação vencida ainda ativo. Nada foi gravado.';
    END IF;

    -- 3d. views: security_invoker, colunas novas nas duas, só leitura para os 4 papéis
    FOREACH t IN ARRAY ARRAY['agentes.vw_teste_status','agentes.vw_teste_ativo'] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_class WHERE oid = t::regclass
                        AND 'security_invoker=true' = ANY (reloptions)) THEN
            RAISE EXCEPTION '% sem security_invoker. Nada foi gravado.', t;
        END IF;
        IF (SELECT count(*) FROM pg_attribute WHERE attrelid = t::regclass AND NOT attisdropped
             AND attname IN ('aprovacao_vence_em','aprovacao_vencida','aprovado_vencido_dia')) <> 3 THEN
            RAISE EXCEPTION '% sem as colunas novas. Nada foi gravado.', t;
        END IF;
        IF has_table_privilege('public', t, 'SELECT') THEN
            RAISE EXCEPTION 'PUBLIC lê %. Nada foi gravado.', t;
        END IF;
        FOREACH r IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura','agentes_vigia'] LOOP
            IF NOT has_table_privilege(r, t, 'SELECT') OR has_table_privilege(r, t, 'INSERT, UPDATE, DELETE')
               OR NOT has_function_privilege(r, 'agentes.teste_aprovacao_vence(date)', 'EXECUTE') THEN
                RAISE EXCEPTION '% com acesso errado em %. Nada foi gravado.', r, t;
            END IF;
        END LOOP;
    END LOOP;
    IF has_function_privilege('public', 'agentes.teste_aprovacao_vence(date)', 'EXECUTE') THEN
        RAISE EXCEPTION 'PUBLIC executa teste_aprovacao_vence. Nada foi gravado.';
    END IF;

    RAISE NOTICE 'OK onda 1 parte C: aprovação dos testes vence na quinta seguinte; % teste(s) com aprovação vencida hoje.',
        (SELECT count(*) FROM agentes.vw_teste_status WHERE aprovacao_vencida AND status <> 'encerrado');
END
$$;

COMMIT;

-- Prova (só leitura): "10 de 10"
SELECT count(*) FILTER (WHERE ok) || ' de ' || count(*) AS ok
  FROM (VALUES
    (to_regclass('agentes.vigia_sombra') IS NOT NULL),
    (has_column_privilege('agentes_vigia', 'agentes.vigia_sombra', 'regra', 'INSERT')),
    (NOT has_table_privilege('agentes_vigia', 'agentes.vigia_sombra', 'UPDATE, DELETE')),
    (has_column_privilege('agentes_vigia', 'public.fact_visitas_anuncio', 'data_importacao', 'SELECT')),
    ((SELECT pg_get_constraintdef(oid) LIKE '%sem_rodada%' FROM pg_constraint
       WHERE conrelid = 'agentes.envio'::regclass AND conname = 'envio_motivo_check')),
    (has_column_privilege('agentes_vigia', 'public.fact_reclamacoes', 'motivo_nome', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.fact_reputacao_loja', 'medalha', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.dim_kit_composicao', 'peca_sku', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.dim_produtos', 'categoria', 'SELECT')),
    (to_regprocedure('agentes.teste_aprovacao_vence(date)') IS NOT NULL)
  ) v(ok);
