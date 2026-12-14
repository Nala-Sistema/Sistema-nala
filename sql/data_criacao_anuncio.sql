-- =============================================================================
-- DATA DE CRIAÇÃO DO ANÚNCIO em dim_estoque_anuncio (frente #41, 14/12/2026)
-- =============================================================================
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: a do DONO (neondb_owner), pelo SQL EDITOR do Neon.
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez.
-- QUANDO:     NUNCA entre 04:00 e 06:45, 08:00 e 08:20 ou 10:00 e 10:20
--             (Brasília): ALTER TABLE pega trava exclusiva e pararia os
--             coletores de estoque ML, foto da Shopee e o robô dos vigias.
-- DESFAZER:   sql/data_criacao_anuncio_DESFAZER.sql
--
-- O QUE FAZ
--   1. Coluna nova anuncio_criado_em (date, pode ficar vazia) em
--      dim_estoque_anuncio. ADD COLUMN sem DEFAULT: não reescreve a tabela.
--   2. COMMENT explicando a fonte.
--   NÃO precisa de GRANT: todos os usuários têm o direito na TABELA inteira
--   (conferido 14/12: coletor_ads_ml e coletor_foto_shopee arw; agentes_vigia,
--   agentes_leitura, app_nala, sinais_historico, coletor_custo_full,
--   patricia_leitura e larissa_leitura r), e direito de tabela cobre coluna nova.
--
-- QUEM ENCHE (código na branch feat/data-criacao-anuncio do nala-coletor-ml)
--   ML:     coletar_estoque_ml.py, do date_created da ficha que ele já lê.
--   Shopee: tratar_foto_shopee.py, do create_time da foto que ele já grava.
--   Amazon: fica vazia (a API do FBA não dá a data).
--   O código só usa a coluna se ela existir: a ordem SQL x merge não importa.
--   A 1ª rodada depois dos dois enche TODOS os anúncios da ponte.
--
-- É SEGURO RODAR DE NOVO (IF NOT EXISTS).
-- =============================================================================

BEGIN;

-- se alguma consulta longa estiver segurando a tabela, desiste em 5 s em vez de
-- travar todo mundo na fila (auditor, 14/12). Se der erro de lock, rode de novo.
SET LOCAL lock_timeout = '5s';

ALTER TABLE dim_estoque_anuncio ADD COLUMN IF NOT EXISTS anuncio_criado_em date;

COMMENT ON COLUMN dim_estoque_anuncio.anuncio_criado_em IS
  'Dia (Brasília) em que o anúncio foi criado na plataforma. ML: date_created do /items; '
  'Shopee: create_time do get_item_base_info. Amazon: vazio. Mesmo valor em todas as '
  'variações do anúncio. Vazio na coleta nunca apaga a data já gravada. Frente #41, 14/12/2026.';

COMMIT;

-- CONFERÊNCIA (rodar depois; deve listar a coluna, tipo date):
SELECT column_name, data_type, is_nullable
  FROM information_schema.columns
 WHERE table_schema = 'public' AND table_name = 'dim_estoque_anuncio' AND column_name = 'anuncio_criado_em';
