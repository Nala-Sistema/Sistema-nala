-- =============================================================================
-- ONDA 1, PARTE C (C11): A APROVAÇÃO DOS TESTES DE ESCALA VENCE NA QUINTA SEGUINTE
-- (pedido do Thiago em 12/12/2026; regra do pacote da semana no mural #339/#341)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\onda1_parte_C.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez (os blocos DO $$
--             têm ';' dentro).
-- QUANDO: fora da janela dos coletores (04:00 a 06:30, Brasília).
-- PRÉ-REQUISITO: agentes_fase3c2_testes.sql (no ar desde 12/12/2026).
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\onda1_parte_C_DESFAZER.sql
--
-- ORDEM COM O CÓDIGO: tanto faz. O robô (acompanhar_testes.py) faz a mesma conta
--   sozinho; este SQL é para quem lê a view direto no banco ver a MESMA coisa. Sem
--   ele, a partir de 18/12 a view diria "ativo" num teste com a aprovação vencida
--   (o robô avisa a diferença no começo da simulação).
--
-- A REGRA
--   Aprovação vale até a QUINTA SEGUINTE, inclusive: aprovada na quinta 17/12 vale
--   até 24/12; aprovada fora da quinta (urgente) vale até a próxima quinta. No dia do
--   vencimento ainda vale (o pacote novo é gravado à tarde); vence no dia seguinte.
--   Vencida: o teste volta a 'esperando_aprovacao'. Plano sem ads não vence.
--   Aprovações de antes da regra (ex.: teste #5, de 01/12) vencem na 1ª quinta, 17/12.
--
-- O QUE FAZ (não mexe em tabela, gatilho nem dado)
--   1. Função agentes.teste_aprovacao_vence(data): o último dia que vale.
--   2. vw_teste_status: status e plano consideram o vencimento; aprovado_dia passa a
--      ser o teto EM VIGOR (nulo se venceu); 3 colunas novas no fim:
--      aprovacao_vence_em, aprovacao_vencida, aprovado_vencido_dia.
--   3. vw_teste_ativo: recriada para ganhar as colunas novas.
--   4. Confere tudo no fim. Desvio => ERRO => nada fica gravado.
-- É SEGURO RODAR DE NOVO.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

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

-- =============================================================================
-- CONFERÊNCIA DEPOIS (no mesmo SQL Editor, só leitura):
--   SELECT id, nome, status, aprovado_dia, aprovacao_vence_em, aprovacao_vencida
--     FROM agentes.vw_teste_status WHERE status <> 'encerrado' ORDER BY id;
--   -- até 17/12: #5 ativo, aprovado_dia 6.00, vence em 2026-12-17, vencida = false
-- =============================================================================
