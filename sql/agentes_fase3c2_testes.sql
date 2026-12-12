-- =============================================================================
-- BASE DOS AGENTES — FASE 3c-2: ACOMPANHAMENTO AUTOMÁTICO DOS TESTES DE ESCALA
-- (aprovado pelo Thiago em 11/12/2026 via [MESTRE]; regras no mural #148/#149;
--  desenho no mural #267)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_fase3c2_testes.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez (os blocos DO $$
--             têm ';' dentro).
-- QUANDO: fora da janela dos coletores (04:00 a 06:30, Brasília).
-- PRÉ-REQUISITO: Fases 1, 1b, 2, 3a, 3b e 3c-1 (foto de preço) já rodadas.
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\agentes_fase3c2_testes_DESFAZER.sql
-- DEPOIS: merge do ramo feat/testes-3c2 do nala-analises (acompanhar_testes.py
--         + passo no vigia diário + mural.py teste) e a carga inicial:
--         python C:\Users\thiag\Nala-Analises\mural.py teste carregar
--                --arquivo C:\Users\thiag\Nala-Analises\testes_carga_inicial.json --confirmar
--         ORDEM: este SQL PRIMEIRO. Sem ele, o passo novo do robô só dá aviso
--         amarelo ("tabela de testes não existe") e o resto do vigia segue.
--
-- POR QUÊ
--   A Escala propõe testes por anúncio (preço em degraus, ads, atacado,
--   relâmpago, variação, anúncio novo). Ninguém conferia se foi feito nem lia o
--   resultado. O robô passa a conferir PELO DADO todo dia, medir o efeito e
--   cobrar: a dona da loja quando o dado mostra que não foi feito; o Analista de
--   Escala quando o marketplace não entregou, quando o teste está 7 dias sem
--   leitura ou quando o preço saiu do plano.
--
-- O QUE FAZ (as mesmas regras do schema: só INSERT/SELECT; autor e hora pelo banco)
--   1. agentes.teste: 1 linha por teste (loja, anúncio, SKU, nome, quem executa,
--      marco zero, PLANO em JSON com as ações e datas, meta). Um teste = uma
--      loja + um anúncio ('NOVO:<SKU>' quando o anúncio ainda não existe).
--   2. agentes.teste_evento: tudo que acontece com o teste é linha nova:
--        leitura    (Escala/Mestre leu o resultado; zera o "sem leitura")
--        plano      (revisão do plano: novos degraus/datas; vale o último)
--        resultado  deu_certo | nao_deu | mudou_plano  -> o teste SAI do
--                   acompanhamento (depois dele só entra 'nota')
--        nota       (qualquer pessoa, ex.: a gestora conta o que fez)
--        checagem   (o vigia: 1 por dia por teste, com o que mediu em medida)
--      data_ref = o dia a que o evento se refere (leitura antiga da carga);
--      nunca no futuro; o robô não escolhe (é hoje).
--   3. Gatilhos: carimbam autor/hora; marketplace vem de dim_lojas; o robô
--      (agentes_vigia) só grava 'checagem'; as sócias só 'nota'; uma checagem
--      por teste por dia; nada depois do resultado além de 'nota'.
--   4. Views (security_invoker): vw_teste_status (status, plano atual,
--      resultado, última leitura, dias sem leitura, última checagem) e
--      vw_teste_ativo (só os ativos).
--   5. Permissões SÓ nos objetos novos (não zera o schema: não mexe nos GRANTs
--      das fases anteriores nem no da visão da Amazon):
--        agentes_leitura (Mestre/Escala): SELECT + INSERT em teste e teste_evento
--        patricia_leitura, larissa_leitura: SELECT + INSERT em teste_evento
--          (o gatilho só deixa 'nota')
--        agentes_vigia (robô): SELECT + INSERT em teste_evento SEM as colunas
--          resultado/plano/responde_a; e, no public, SELECT SÓ nas colunas que
--          o vigia dos testes usa de fact_preco_anuncio e fact_ads_campanha_config.
--   6. Confere tudo no fim. Desvio => ERRO => nada fica gravado.
--
-- ATENÇÃO (fases antigas): rodar DE NOVO a 3b (agentes_fase3b_avisos.sql) tira
--   do robô o SELECT do item 5 (ela zera o public do agentes_vigia) e acusa
--   "objeto inesperado no schema"; rodar de novo a 3c-1 para no item 5c
--   ("agentes_vigia lê o preço"). Nenhuma das duas precisa rodar de novo; se
--   precisar, rodar este arquivo outra vez logo depois.
--
-- TAMANHO: ~15 testes ativos x 1 checagem/dia (~2 KB) ≈ 30 KB/dia.
-- É SEGURO RODAR DE NOVO.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- 0. Guarda: papéis e tabelas de que depende ----------------------------------------
DO $$
DECLARE r text;
BEGIN
    FOREACH r IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura','agentes_vigia'] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
            RAISE EXCEPTION 'papel % não existe. Nada foi aplicado.', r;
        END IF;
    END LOOP;
    IF to_regclass('agentes.mural') IS NULL OR to_regclass('agentes.alarme') IS NULL
       OR to_regclass('agentes.vw_loja_dono') IS NULL OR to_regclass('public.fact_preco_anuncio') IS NULL
       OR to_regclass('public.fact_ads_campanha_config') IS NULL THEN
        RAISE EXCEPTION 'falta fase anterior (mural, alarme, loja_dono ou foto de preço). Nada foi aplicado.';
    END IF;
END
$$;

-- 1. Teste --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agentes.teste (
    id            bigserial   PRIMARY KEY,
    criado_em     timestamptz NOT NULL DEFAULT now(),
    autor         text        NOT NULL DEFAULT session_user,
    de            text        NOT NULL CHECK (length(btrim(de)) BETWEEN 1 AND 60),
    nome          text        NOT NULL CHECK (length(btrim(nome)) BETWEEN 3 AND 160),
    marketplace   text        CHECK (length(marketplace) <= 40),      -- o gatilho preenche pela loja
    loja          text        NOT NULL CHECK (length(loja) <= 60),
    anuncio       text        NOT NULL CHECK (length(btrim(anuncio)) BETWEEN 1 AND 60),
    sku           text        CHECK (length(sku) <= 200),
    titulo        text        CHECK (length(titulo) <= 300),
    executa       text        NOT NULL CHECK (length(btrim(executa)) BETWEEN 2 AND 80),
    dono          text        CHECK (dono IN ('thiago','patricia','larissa','andre')),  -- NULO = dona da loja
    marco_zero    date        NOT NULL CHECK (marco_zero BETWEEN DATE '2026-01-01' AND DATE '2030-12-31'),
    plano         jsonb       NOT NULL CHECK (jsonb_typeof(plano) = 'object'
                                              AND jsonb_typeof(plano->'acoes') = 'array'
                                              AND jsonb_array_length(plano->'acoes') BETWEEN 1 AND 20
                                              AND pg_column_size(plano) <= 20000),
    origem_mural  bigint      REFERENCES agentes.mural(id)
);
CREATE INDEX IF NOT EXISTS ix_teste_loja_anuncio ON agentes.teste (loja, anuncio);

COMMENT ON TABLE agentes.teste IS
    'Testes de escala acompanhados pelo vigia dos testes (acompanhar_testes.py), Fase 3c-2, '
    '11/12/2026. APPEND-ONLY: o plano muda por evento ''plano'' em teste_evento; o teste sai '
    'do acompanhamento só com evento ''resultado''. anuncio = MLB/item_id ou NOVO:<SKU>.';
COMMENT ON COLUMN agentes.teste.plano IS
    '{acoes:[{id,tipo: preco|ads|atacado|promocao|variacao|anuncio_novo|outro, inicio (data '
    'prevista, AAAA-MM-DD ou nulo = aguardando data), ...}], meta:{un_dia,tacos_max,...}, '
    'base:{inicio,fim}}. Validado pelo acompanhar_testes.py antes de gravar.';

-- 2. Eventos ------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agentes.teste_evento (
    id           bigserial   PRIMARY KEY,
    criado_em    timestamptz NOT NULL DEFAULT now(),
    autor        text        NOT NULL DEFAULT session_user,
    de           text        NOT NULL CHECK (length(btrim(de)) BETWEEN 1 AND 60),
    teste_id     bigint      NOT NULL REFERENCES agentes.teste(id),
    tipo         text        NOT NULL CHECK (tipo IN ('leitura','plano','resultado','nota','checagem')),
    resultado    text        CHECK (resultado IN ('deu_certo','nao_deu','mudou_plano')),
    data_ref     date        CHECK (data_ref BETWEEN DATE '2026-01-01' AND DATE '2030-12-31'),
    texto        text        CHECK (length(texto) <= 4000),
    plano        jsonb       CHECK (plano IS NULL OR (jsonb_typeof(plano) = 'object'
                                    AND jsonb_typeof(plano->'acoes') = 'array'
                                    AND jsonb_array_length(plano->'acoes') BETWEEN 1 AND 20
                                    AND pg_column_size(plano) <= 20000)),
    medida       jsonb       CHECK (medida IS NULL OR (jsonb_typeof(medida) = 'object'
                                    AND pg_column_size(medida) <= 20000)),
    responde_a   bigint      REFERENCES agentes.mural(id),
    CONSTRAINT teste_ev_resultado_coerente CHECK ((tipo = 'resultado') = (resultado IS NOT NULL)),
    CONSTRAINT teste_ev_plano_coerente     CHECK ((tipo = 'plano') = (plano IS NOT NULL)),
    CONSTRAINT teste_ev_medida_coerente    CHECK ((tipo = 'checagem') = (medida IS NOT NULL)),
    CONSTRAINT teste_ev_texto              CHECK (tipo = 'checagem' OR length(btrim(texto)) >= 3)
);
CREATE INDEX IF NOT EXISTS ix_teste_evento ON agentes.teste_evento (teste_id, tipo, id DESC);

COMMENT ON TABLE agentes.teste_evento IS
    'Eventos dos testes (Fase 3c-2): leitura, plano (revisão), resultado (encerra), nota, '
    'checagem (o vigia, 1 por teste por dia, medida = o que mediu). APPEND-ONLY.';

-- 3. Gatilhos -----------------------------------------------------------------------
CREATE OR REPLACE FUNCTION agentes.teste_carimbar()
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
    SELECT l.marketplace INTO mkt FROM public.dim_lojas l WHERE l.loja = NEW.loja;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'loja "%" não existe em dim_lojas', NEW.loja USING ERRCODE = 'check_violation';
    END IF;
    NEW.marketplace := mkt;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.teste_carimbar() FROM PUBLIC;

DROP TRIGGER IF EXISTS tg_teste_carimbar ON agentes.teste;
CREATE TRIGGER tg_teste_carimbar
    BEFORE INSERT ON agentes.teste
    FOR EACH ROW EXECUTE FUNCTION agentes.teste_carimbar();

CREATE OR REPLACE FUNCTION agentes.teste_evento_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
DECLARE
    hoje date := (now() AT TIME ZONE 'America/Sao_Paulo')::date;
BEGIN
    NEW.autor     := session_user;
    NEW.criado_em := now();
    IF session_user = 'agentes_vigia' THEN
        IF NEW.tipo <> 'checagem' OR NEW.responde_a IS NOT NULL THEN
            RAISE EXCEPTION 'o robô só grava checagem de teste' USING ERRCODE = 'check_violation';
        END IF;
        NEW.de := 'Vigia';
        NEW.data_ref := hoje;                          -- o robô não escolhe o dia
    ELSIF session_user IN ('patricia_leitura', 'larissa_leitura') AND NEW.tipo <> 'nota' THEN
        RAISE EXCEPTION 'a sócia grava só nota no teste (leitura, plano e resultado são da Escala/Mestre)'
            USING ERRCODE = 'check_violation';
    END IF;
    NEW.data_ref := coalesce(NEW.data_ref, hoje);
    IF NEW.data_ref > hoje THEN
        RAISE EXCEPTION 'data_ref no futuro (%)', NEW.data_ref USING ERRCODE = 'check_violation';
    END IF;
    -- um evento por vez por teste (até o fim da transação)
    PERFORM pg_advisory_xact_lock(hashtextextended('teste|' || NEW.teste_id::text, 0));
    IF NEW.tipo <> 'nota' AND EXISTS (
           SELECT 1 FROM agentes.teste_evento e
            WHERE e.teste_id = NEW.teste_id AND e.tipo = 'resultado') THEN
        RAISE EXCEPTION 'o teste #% já tem resultado (encerrado): só nota', NEW.teste_id
            USING ERRCODE = 'check_violation';
    END IF;
    IF NEW.tipo = 'checagem' AND EXISTS (
           SELECT 1 FROM agentes.teste_evento e
            WHERE e.teste_id = NEW.teste_id AND e.tipo = 'checagem' AND e.data_ref = NEW.data_ref) THEN
        RAISE EXCEPTION 'o teste #% já tem checagem em %', NEW.teste_id, NEW.data_ref
            USING ERRCODE = 'unique_violation';
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.teste_evento_carimbar() FROM PUBLIC;

DROP TRIGGER IF EXISTS tg_teste_evento_carimbar ON agentes.teste_evento;
CREATE TRIGGER tg_teste_evento_carimbar
    BEFORE INSERT ON agentes.teste_evento
    FOR EACH ROW EXECUTE FUNCTION agentes.teste_evento_carimbar();

-- 4. Views --------------------------------------------------------------------------
CREATE OR REPLACE VIEW agentes.vw_teste_status
WITH (security_invoker = true) AS
SELECT t.id, t.criado_em, t.autor, t.de, t.nome, t.marketplace, t.loja, t.anuncio, t.sku,
       t.titulo, t.executa,
       coalesce(t.dono, d.dono)                                       AS dono,
       t.marco_zero,
       coalesce(p.plano, t.plano)                                     AS plano,
       coalesce(p.data_ref, t.marco_zero)                             AS plano_desde,
       t.origem_mural,
       CASE WHEN r.id IS NULL THEN 'ativo' ELSE 'encerrado' END       AS status,
       r.resultado, r.texto AS resultado_texto, r.data_ref AS encerrado_dia,
       l.ultima_leitura,
       (now() AT TIME ZONE 'America/Sao_Paulo')::date
           - greatest(coalesce(l.ultima_leitura, t.marco_zero), t.marco_zero) AS dias_sem_leitura,
       c.data_ref AS ultima_checagem_dia, c.medida AS ultima_medida
  FROM agentes.teste t
  LEFT JOIN agentes.vw_loja_dono d ON d.loja = t.loja
  LEFT JOIN LATERAL (
       SELECT e.plano, e.data_ref FROM agentes.teste_evento e
        WHERE e.teste_id = t.id AND e.tipo = 'plano' ORDER BY e.id DESC LIMIT 1) p ON true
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
    'Cada teste com status (ativo | encerrado), plano atual (último evento plano ou o da '
    'criação), resultado, última leitura e dias sem leitura (contados desde o marco zero '
    'se não houver leitura), última checagem do vigia. Fase 3c-2.';

CREATE OR REPLACE VIEW agentes.vw_teste_ativo
WITH (security_invoker = true) AS
SELECT s.* FROM agentes.vw_teste_status s WHERE s.status = 'ativo';

-- 5. Permissões (só os objetos novos + colunas do public para o robô) ----------------
REVOKE ALL ON agentes.teste, agentes.teste_evento, agentes.vw_teste_status, agentes.vw_teste_ativo
    FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;
REVOKE ALL ON SEQUENCE agentes.teste_id_seq, agentes.teste_evento_id_seq
    FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;

GRANT SELECT ON agentes.teste, agentes.teste_evento, agentes.vw_teste_status, agentes.vw_teste_ativo
    TO agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;

GRANT INSERT (criado_em, autor, de, nome, marketplace, loja, anuncio, sku, titulo, executa,
              dono, marco_zero, plano, origem_mural)
    ON agentes.teste TO agentes_leitura;
GRANT USAGE ON SEQUENCE agentes.teste_id_seq TO agentes_leitura;

GRANT INSERT (criado_em, autor, de, teste_id, tipo, resultado, data_ref, texto, plano, medida, responde_a)
    ON agentes.teste_evento TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT INSERT (criado_em, autor, de, teste_id, tipo, data_ref, texto, medida)
    ON agentes.teste_evento TO agentes_vigia;
GRANT USAGE ON SEQUENCE agentes.teste_evento_id_seq
    TO agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;

-- o robô lê o preço e a configuração das campanhas SÓ nas colunas que usa
GRANT SELECT (marketplace, loja, anuncio_id, variacao_id, data, sku, preco_cheio, preco_final,
              promo_tipo, promo_id, promo_inicio, promo_fim, todas_promocoes)
    ON public.fact_preco_anuncio TO agentes_vigia;
GRANT SELECT (marketplace, loja, campanha, id_campanha, codigo_campanha, data_captura,
              roas_objetivo, orcamento_diario, status_campanha, detalhe)
    ON public.fact_ads_campanha_config TO agentes_vigia;

-- 6. Conferência -------------------------------------------------------------------
DO $$
DECLARE
    r text;
    t text;
BEGIN
    -- 6a. ninguém altera/apaga nem escolhe id
    FOREACH r IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura','agentes_vigia'] LOOP
        FOREACH t IN ARRAY ARRAY['agentes.teste','agentes.teste_evento'] LOOP
            IF has_table_privilege(r, t, 'UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN')
               OR has_any_column_privilege(r, t, 'UPDATE, REFERENCES') THEN
                RAISE EXCEPTION '% pode alterar/apagar %. Nada foi gravado.', r, t;
            END IF;
            IF has_column_privilege(r, t, 'id', 'INSERT') THEN
                RAISE EXCEPTION '% pode escolher o id em %. Nada foi gravado.', r, t;
            END IF;
            IF NOT has_table_privilege(r, t, 'SELECT') THEN
                RAISE EXCEPTION '% ficou sem SELECT em %. Nada foi gravado.', r, t;
            END IF;
            IF has_sequence_privilege(r, t || '_id_seq', 'UPDATE') THEN
                RAISE EXCEPTION '% pode mexer na sequência de %. Nada foi gravado.', r, t;
            END IF;
        END LOOP;
        FOREACH t IN ARRAY ARRAY['agentes.vw_teste_status','agentes.vw_teste_ativo'] LOOP
            IF NOT has_table_privilege(r, t, 'SELECT')
               OR has_table_privilege(r, t, 'INSERT, UPDATE, DELETE') THEN
                RAISE EXCEPTION '% com acesso errado em %. Nada foi gravado.', r, t;
            END IF;
        END LOOP;
    END LOOP;

    -- 6b. só o agentes_leitura cria teste
    FOREACH r IN ARRAY ARRAY['patricia_leitura','larissa_leitura','agentes_vigia'] LOOP
        IF has_any_column_privilege(r, 'agentes.teste', 'INSERT') THEN
            RAISE EXCEPTION '% pode criar teste. Nada foi gravado.', r;
        END IF;
    END LOOP;
    IF NOT has_column_privilege('agentes_leitura', 'agentes.teste', 'plano', 'INSERT')
       OR NOT has_column_privilege('agentes_leitura', 'agentes.teste_evento', 'resultado', 'INSERT') THEN
        RAISE EXCEPTION 'agentes_leitura ficou sem INSERT em teste/teste_evento. Nada foi gravado.';
    END IF;

    -- 6c. o robô: só as colunas da checagem
    IF NOT has_column_privilege('agentes_vigia', 'agentes.teste_evento', 'medida', 'INSERT')
       OR has_column_privilege('agentes_vigia', 'agentes.teste_evento', 'resultado', 'INSERT')
       OR has_column_privilege('agentes_vigia', 'agentes.teste_evento', 'plano', 'INSERT')
       OR has_column_privilege('agentes_vigia', 'agentes.teste_evento', 'responde_a', 'INSERT') THEN
        RAISE EXCEPTION 'agentes_vigia com colunas erradas em teste_evento. Nada foi gravado.';
    END IF;
    IF NOT has_column_privilege('agentes_vigia', 'public.fact_preco_anuncio', 'preco_final', 'SELECT')
       OR NOT has_column_privilege('agentes_vigia', 'public.fact_ads_campanha_config', 'orcamento_diario', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.fact_preco_anuncio', 'gravado_em', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.fact_ads_campanha_config', 'arquivo_origem', 'SELECT')
       OR has_table_privilege('agentes_vigia', 'public.fact_preco_anuncio', 'INSERT, UPDATE, DELETE, TRUNCATE')
       OR has_table_privilege('agentes_vigia', 'public.fact_ads_campanha_config', 'INSERT, UPDATE, DELETE, TRUNCATE')
       OR has_any_column_privilege('agentes_vigia', 'public.fact_preco_anuncio', 'INSERT, UPDATE')
       OR has_any_column_privilege('agentes_vigia', 'public.fact_ads_campanha_config', 'INSERT, UPDATE') THEN
        RAISE EXCEPTION 'agentes_vigia com acesso errado no preço/config de ads. Nada foi gravado.';
    END IF;

    -- 6d. PUBLIC fora
    IF has_table_privilege('public', 'agentes.teste', 'SELECT')
       OR has_table_privilege('public', 'agentes.teste_evento', 'SELECT') THEN
        RAISE EXCEPTION 'PUBLIC lê os testes. Nada foi gravado.';
    END IF;

    -- 6e. gatilhos e views no lugar
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'tg_teste_carimbar'
                    AND tgrelid = 'agentes.teste'::regclass AND NOT tgisinternal)
       OR NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'tg_teste_evento_carimbar'
                    AND tgrelid = 'agentes.teste_evento'::regclass AND NOT tgisinternal) THEN
        RAISE EXCEPTION 'gatilho dos testes ausente. Nada foi gravado.';
    END IF;
    FOREACH t IN ARRAY ARRAY['agentes.vw_teste_status','agentes.vw_teste_ativo'] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_class WHERE oid = t::regclass
                        AND 'security_invoker=true' = ANY (reloptions)) THEN
            RAISE EXCEPTION '% sem security_invoker. Nada foi gravado.', t;
        END IF;
    END LOOP;

    RAISE NOTICE 'OK Fase 3c-2: teste + teste_evento + 2 views; robô só checagem; sócias só nota; '
                 'robô lê preço e config de ads (só as colunas do vigia).';
END
$$;

COMMIT;

-- =============================================================================
-- CONFERÊNCIA DEPOIS (no mesmo SQL Editor, só leitura):
--   SELECT grantee, table_name, string_agg(DISTINCT privilege_type, ',') privs
--     FROM information_schema.role_table_grants
--    WHERE table_schema = 'agentes' AND table_name LIKE '%teste%'
--    GROUP BY 1, 2 ORDER BY 2, 1;
--   -- esperado: 4 papéis com SELECT em teste, teste_evento e nas 2 views
--   SELECT count(*) FROM agentes.teste;            -- 0 até a carga inicial
-- E no PC do Thiago (pasta da main, depois do merge):
--   python C:\Users\thiag\Nala-Analises\mural.py teste provar
-- =============================================================================
