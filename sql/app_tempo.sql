-- =============================================================================
-- CRONÔMETRO DO APP (app_tempo) — Mestre, 01/12/2026
-- =============================================================================
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb", como DONO (neondb_owner).
--
-- POR QUÊ: as gestoras acham o Streamlit lento. Antes de trocar de hospedagem,
-- medir onde está a demora. O app (cronometro.py) grava UMA linha por tela
-- desenhada: tempo total, tempo esperando o banco, nº de consultas e a mais
-- lenta (só o molde do SQL, 160 caracteres, sem valores).
-- Temporário: depois do diagnóstico (~2 semanas) pode ser apagado.
-- =============================================================================

BEGIN;
SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS app_tempo (
    id                  bigserial   PRIMARY KEY,
    em                  timestamptz NOT NULL DEFAULT now(),
    ambiente            text        NOT NULL,          -- 'producao' ou 'dev'
    modulo              text        NOT NULL,          -- tela (inicio, vendas, sinais...)
    usuario             text,                          -- login de quem abriu
    primeira_da_sessao  boolean     NOT NULL DEFAULT false,
    segundos_total      numeric(8,3) NOT NULL,
    segundos_banco      numeric(8,3) NOT NULL,
    consultas           integer     NOT NULL,
    mais_lenta_seg      numeric(8,3),
    mais_lenta_sql      text
);
CREATE INDEX IF NOT EXISTS ix_app_tempo_em ON app_tempo (em);

GRANT INSERT ON app_tempo TO app_nala;
GRANT USAGE ON SEQUENCE app_tempo_id_seq TO app_nala;
GRANT SELECT ON app_tempo TO agentes_leitura;

COMMIT;

-- Leitura (o Mestre faz): tela mais lenta, parte do banco e consulta campeã
-- SELECT modulo, count(*), round(avg(segundos_total),1) total, round(avg(segundos_banco),1) banco,
--        round(avg(consultas)) consultas
--   FROM app_tempo WHERE ambiente='producao' GROUP BY 1 ORDER BY 3 DESC;
-- DESFAZER (só se o Mestre pedir), como dono:
-- BEGIN; DROP TABLE IF EXISTS app_tempo; COMMIT;
