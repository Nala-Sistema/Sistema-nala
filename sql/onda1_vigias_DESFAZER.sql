-- =============================================================================
-- DESFAZER da ONDA 1 (onda1_vigias.sql). Volta C, B e A, nesta ordem, numa transação só.
-- =============================================================================
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725), branch
--             "production", banco "neondb", credencial neondb_owner (SQL Editor).
-- ANTES: voltar o código do nala-analises para antes do merge de feat/onda1.
-- ATENÇÃO: APAGA o histórico da sombra (agentes.vigia_sombra). Os testes de escala, os
--          alarmes e o mural não são tocados; a aprovação deixa de vencer no banco.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- PARTE C ------------------------------------------------------------------
DO $$
BEGIN
    IF to_regclass('agentes.teste') IS NULL OR to_regclass('agentes.teste_evento') IS NULL THEN
        RAISE EXCEPTION 'a Fase 3c-2 não está no banco: nada para desfazer.';
    END IF;
END
$$;

-- CREATE OR REPLACE não tira coluna: apaga e cria de novo
DROP VIEW IF EXISTS agentes.vw_teste_ativo;
DROP VIEW IF EXISTS agentes.vw_teste_status;
DROP FUNCTION IF EXISTS agentes.teste_aprovacao_vence(date);

CREATE OR REPLACE VIEW agentes.vw_teste_status
WITH (security_invoker = true) AS
SELECT t.id, t.criado_em, t.autor, t.de, t.nome, t.marketplace, t.loja, t.anuncio, t.sku,
       t.titulo, t.executa,
       coalesce(t.dono, d.dono)                                       AS dono,
       t.marco_zero,
       coalesce(v.plano, u.plano)                                     AS plano,
       coalesce(v.desde, u.desde)                                     AS plano_desde,
       t.origem_mural,
       CASE WHEN r.id IS NOT NULL THEN 'encerrado'
            WHEN v.ev IS NULL     THEN 'esperando_aprovacao'
            ELSE 'ativo' END                                          AS status,
       r.resultado, r.texto AS resultado_texto, r.data_ref AS encerrado_dia,
       l.ultima_leitura,
       (now() AT TIME ZONE 'America/Sao_Paulo')::date
           - greatest(l.ultima_leitura, t.marco_zero, ad.desde)       AS dias_sem_leitura,
       c.data_ref AS ultima_checagem_dia, c.medida AS ultima_medida,
       -- aprovação de gasto (#283)
       coalesce(v.gasto, u.gasto)                                     AS gasto_plano_dia,
       ap.valor_dia AS aprovado_dia, ap.aprovado_por, ap.data_ref AS aprovado_em,
       ap.responde_a AS aprovado_mural, ap.referencia AS aprovado_ref,
       ad.desde                                                       AS aprovado_desde,
       CASE WHEN v.ev IS NOT NULL AND v.ev <> u.ev THEN u.plano END   AS plano_pendente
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
  -- desde quando o gasto do plano em vigor está aprovado: a 1ª aprovação que o cobre depois da
  -- última que não cobria (retirada e refeita: o tempo sem aprovação não conta contra a dona)
  LEFT JOIN LATERAL (
       SELECT min(e.data_ref) AS desde FROM agentes.teste_evento e
        WHERE v.gasto > 0 AND e.teste_id = t.id AND e.tipo = 'aprovacao' AND e.valor_dia >= v.gasto
          AND e.id > coalesce((SELECT max(x.id) FROM agentes.teste_evento x
                                WHERE x.teste_id = t.id AND x.tipo = 'aprovacao'
                                  AND x.valor_dia < v.gasto), 0)) ad ON true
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
    'aprovação), aprovação, resultado, última leitura e dias sem leitura (contados do marco zero '
    'ou da aprovação se não houver leitura depois), última checagem do vigia. Fase 3c-2.';

CREATE OR REPLACE VIEW agentes.vw_teste_ativo
WITH (security_invoker = true) AS
SELECT s.* FROM agentes.vw_teste_status s WHERE s.status = 'ativo';

REVOKE ALL ON agentes.vw_teste_status, agentes.vw_teste_ativo
    FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;
GRANT SELECT ON agentes.vw_teste_status, agentes.vw_teste_ativo
    TO agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;

DO $$
DECLARE r text; t text;
BEGIN
    IF to_regprocedure('agentes.teste_aprovacao_vence(date)') IS NOT NULL THEN
        RAISE EXCEPTION 'sobrou a função teste_aprovacao_vence. Nada foi desfeito.';
    END IF;
    FOREACH t IN ARRAY ARRAY['agentes.vw_teste_status','agentes.vw_teste_ativo'] LOOP
        IF EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = t::regclass AND attname = 'aprovacao_vence_em')
           OR NOT EXISTS (SELECT 1 FROM pg_class WHERE oid = t::regclass
                           AND 'security_invoker=true' = ANY (reloptions)) THEN
            RAISE EXCEPTION '% não voltou ao que era. Nada foi desfeito.', t;
        END IF;
        FOREACH r IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura','agentes_vigia'] LOOP
            IF NOT has_table_privilege(r, t, 'SELECT') OR has_table_privilege(r, t, 'INSERT, UPDATE, DELETE') THEN
                RAISE EXCEPTION '% com acesso errado em %. Nada foi desfeito.', r, t;
            END IF;
        END LOOP;
    END LOOP;
    RAISE NOTICE 'OK: views dos testes de volta ao que eram (a aprovação não vence no banco).';
END
$$;

-- PARTE B ------------------------------------------------------------------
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

-- PARTE A ------------------------------------------------------------------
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
