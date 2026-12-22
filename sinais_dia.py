"""
SINAIS DO DIA — painel diário das gestoras (frente [SINAIS DO DIA], v1, 05/10/2026)

Menu "📡 Sinais do Dia". Uma aba por marketplace (v1 = Mercado Livre); dentro,
as lojas uma embaixo da outra. Por loja:
  (a) Resumo: venda de ontem × média do MESMO dia da semana nas 4 semanas
      anteriores; mês até ontem × meta (dim_metas_loja, aba Performance).
  (b) Sinais: até MAX_SINAIS_POR_LOJA por loja, ordenados por R$ em jogo.

Regras em SQL/Python determinísticos (sem IA), parâmetros ligados. A única
escrita é o "Ciente" (v1.1): tabela sinal_ciente, gravada pelo app. Plano aprovado pelo Thiago em 05/10/2026, com a calibragem
do [MESTRE ANÁLISES] (rodada manual na ML-LPT, 05/10):

  - A venda da API ainda entra depois: D-1 e D-2 ficam FORA das comparações
    (DIAS_ATRASO_API). Semana avaliada = D-9..D-3; base = as 4 semanas
    anteriores (D-37..D-10), comparada como MÉDIA SEMANAL (o sábado vende ~25%
    menos; semanas inteiras anulam o dia da semana; ciclo do mês não é modelado).
  - Dias de Full = (Full disponível + em transferência) ÷ venda/dia, venda/dia =
    max(7 dias ÷ 7, 30 dias ÷ 30), as duas janelas terminando em D-3: ritmo
    recente com piso na média de 30 (caso K-L-0421-A, que zerou antes do
    previsto).
  - Full POR estoque_id, NUNCA somado por SKU: o K-L-0421-A tem 2 anúncios na
    ML-LPT, um com 6 un. (o que vende) e outro com 89 (quase parado); somar
    esconde a ruptura. Anúncios que DIVIDEM o mesmo estoque_id somam a venda
    contra aquele Full (o estoque é o mesmo). A venda casa com o estoque por
    (loja, anúncio, SKU): unidade sempre a do SKU do anúncio (kit em kits).
  - "Espiral" (ads cortado + venda caindo) só acende se o anúncio TEVE estoque
    em todos os dias da semana (Full se o anúncio é Full, senão galpão > 0
    como sim/não — o galpão de kit vem dividido, nunca é somado). Sem estoque,
    a causa é ruptura e o sinal sai no bloco FULL (caso Garrafa LTT-CT3821,
    ML-Nala, ago/26).
  - Experiência por FAMÍLIA = mesma peça base pela composição dos kits
    (dim_kit_composicao), na mesma loja. "Todos os alicates" exige campo novo
    no cadastro: v2.
  - Custo por venda de ads = CPC ÷ conversão = gasto ÷ unidades de ads
    (units_quantity do coletor), comparado com a margem em R$ por unidade
    (margem_total ÷ quantidade, margem ANTES de mídia e Full). Só anúncio com
    UM SKU vendido na janela: anúncio com variações de SKU diferentes não
    divide R$ por unidades de produtos diferentes.
  - ACOS ≠ TACOS: a espiral mostra TACOS (gasto ÷ venda TOTAL do anúncio).
  - Estoque: só quantidade, nunca availability_type ("in_stock" vem com zero).
  - "O coletor rodou?" sai das datas de captura no banco de vendas (sem
    segredo novo para o banco do coletor).
  - Visitas: lê a VIEW vw_visitas_dia (frente [VISITAS ML]); enquanto ela não
    existir, "coleta de visitas em construção".

Reaproveita de estoque_peca.py só a leitura auxiliar (composição, mapeamento de
SKU, nomes, contagem de fotos parciais, atraso da foto); NÃO usa montar() (é
cobertura em peça da empresa inteira, outra pergunta) nem cobertura_full.py /
v_cobertura_full (não auditados).

Os limiares abaixo são CONSTANTES para a gestora e o [MESTRE ANÁLISES]
calibrarem nas 2 primeiras semanas.

CIENTE (v1.1, plano aprovado pelo Thiago em 05/10/2026)
  - A gestora responde ao sinal: motivo (falta no fornecedor / decisão
    proposital / já em andamento / outro), nota livre e "silenciar até"
    (padrão 7 dias, máx. 60). Grava em sinal_ciente (quem, quando, por quê):
    é a "intenção" que o [MESTRE ANÁLISES] lê para não recomendar o que foi
    decidido de propósito.
  - Chave = regra + loja + objeto (não o tipo: silenciar "Full em 5 dias" não
    pode calar "Full zerado com ads"). Objeto = estoque_id nos sinais de Full
    de estoque, MLB nos de anúncio, "peça:X" na família; evento de um dia só
    (mudança de ROAS/orçamento, envio que entrou) leva a data no objeto, para
    o ciente não calar o próximo evento.
  - O silenciado sai ANTES do corte de 10 e vai para "Silenciados". VOLTA
    sozinho quando passa a data ou quando PIORA (piorou(), limiares PIORA_*).
    Vencer e piorar são calculados na leitura: abrir a tela não grava nada.
    Só gente encerra um ciente (reativar, ou um ciente novo que substitui).
  - Quem dá ciente: nível 'completo' ou 'parcial' no módulo (ADMIN,
    CONTROLADORIA, COMPRAS; GESTOR só nas lojas dele). DIRETOR só vê.
  - Antes do SQL aplicado (sql/sinais_ciente.sql), a tela funciona como a v1.

v1.2 (06/10/2026)
  - Velocidade: o banco fica em São Paulo e o app no Streamlit Cloud; cada
    ida e volta custa ~130 ms e a v1 fazia ~39 por carga, a cada clique. Agora:
    a leitura do dia (tudo menos os cientes) fica em memória por
    TTL_LEITURA_S, com botão "Atualizar dados"; leitura incompleta (alguma
    fonte com erro) NÃO vai para a memória; os cientes são relidos a cada
    carga; rollback só no erro; cada loja é um st.fragment (marcar uma caixa
    não recarrega as outras); quadro "⏱ tempos desta carga" só para ADMIN.
  - "Venda de ontem" e "Mês até ontem" sem selo "parcial" (dia fechado), com
    "?" explicando o que ainda muda. As janelas de VENDA terminam em D-1 (o
    [MESTRE ANÁLISES] mediu: D-1 não muda depois); loja cuja carga de vendas
    do dia ainda não entrou mostra "carga pendente" e não compara.
  - Coluna "Período" em cada sinal (janela analisada ou foto usada).
  - Excel de ida e volta: baixar os sinais com a chave e Status/Motivo/Nota/
    Até vazios; subir preenchido com PRÉVIA; grava só as linhas ok, numa
    transação, pela MESMA gravar_cientes do formulário. Medida e texto do
    sinal vêm do cálculo de hoje, nunca do arquivo. DIRETOR baixa, não sobe.

ABA SHOPEE (06/10/2026; contrato com a [DADOS SHOPEE])
  - Mesma lógica da aba ML, com o marketplace como parâmetro (a regra é
    escrita uma vez só). Lojas: Shopee Lithouse(Nala) e Shopee-LPT (API) e
    Shopee Litstore(Yanni) (só upload: resumo + queda/alta de venda POR SKU,
    com o SKU como objeto do Ciente — o anúncio aparece como "SKU:<sku>").
  - Venda × anúncio: o codigo_anuncio do snapshot da Shopee é o SKU-pai; o
    anúncio vem do espelho fact_pedidos_itens_marketplace (id_anuncio_
    plataforma), casado por (marketplace, loja, numero_pedido, sku) — a chave
    primária do espelho, então o cruzamento não duplica. O espelho é SÓ a
    ponte: quantidade, receita e margem vêm do snapshot (medido 06/10: casou
    100% das unidades da API nas duas lojas).
  - Ads Shopee: um anúncio por campanha (item_id); a config traz o item_id em
    detalhe->>'item_id'; ROAS objetivo 0 = lance AUTOMÁTICO. As vendas de ads
    da Shopee são PEDIDOS, não unidades: o custo por venda de ads é por
    pedido, comparado com a margem por pedido do anúncio (o texto do sinal
    diz isso).
  - Estoque/Full Shopee e espiral: só quando houver estoque Shopee no banco
    (até lá "em construção"; espiral sem estoque não é julgada).
  - Views Shopee (vw_views_shopee_30d): visualizações de PÁGINA dos 30 dias
    fechados que terminam em `data` (= foto − 1). Compara D × D-30 na data
    EXATA (sem D-30, não acende). Nunca é comparada nem somada com a visita
    única do ML. Nota: rating_star é a média da VIDA do anúncio; o sinal usa
    a nota só das avaliações NOVAS da janela, (nota_D × aval_D − nota_D30 ×
    aval_D30) ÷ (aval_D − aval_D30), com mínimo MIN_AVAL_NOVAS.
  - Carga pendente: só lojas com venda pela API. Loja de upload: ver abaixo
    (janelas até o último dia com upload).
  - FULL × GALPÃO (regra do Thiago, 06/10, IGUAL no ML e na Shopee): quando
    o Full acaba, o anúncio continua vendendo pelo galpão (envio próprio),
    mas vende MUITO MENOS (perde selo, prazo, posição). Full E galpão zerados
    = para de vender. Então:
      * Full curto/zerado com galpão > 0: continua urgente ("vai vender muito
        menos — repor o Full já"), mostra o galpão; R$ em jogo = a venda de
        30 dias com o texto "queda forte esperada" (a parte que depende do
        Full não dá para medir);
      * Full E galpão zerados: "RUPTURA — vai parar de vender" (o mais grave;
        com ads ligado, aí sim "pausar o ads até repor");
      * Full zerado com ads ligado e galpão > 0: NÃO manda pausar ("o ads está
        pagando clique com conversão menor — avalie reduzir");
      * espiral/ruptura olham o estoque TOTAL (dia com Full > 0 OU galpão > 0);
        o texto mostra também os dias com Full.
    Galpão nunca é somado (o UpSeller repete o mesmo galpão em todo anúncio do
    SKU; no ML o galpão de kit vem dividido): só "tem / não tem" e o número do
    próprio estoque. Galpão desconhecido (NULL) não vira ruptura. Com galpão 0 e
    Full > 0 o texto diz que, quando o Full acabar, para de vender.
  - RUPTURA tem DUAS origens (a foto de hoje com Full e galpão zerados, e a
    semana com estoque em poucos dias + venda caindo): as duas usam o MESMO
    objeto, o ANÚNCIO (MLB / item_id), e viram UMA linha por anúncio (variações
    do mesmo anúncio somam o R$ em jogo; a foto de hoje vem primeiro e a semana
    entra no texto). Um Ciente cala a ruptura do anúncio, venha de onde vier.
  - Loja só de upload (Litstore, upload a cada poucos dias): as janelas de
    venda terminam no ÚLTIMO dia com upload ("dados até dd/mm (upload)"), em
    vez de suspender; só suspende se o último upload tiver mais de
    UPLOAD_MAX_DIAS dias.
  - Nota (R3): rating_star 0 com avaliações > 0 é dado inválido (não vira
    nota negativa). comment_count conta avaliações COM comentário: a nota das
    "novas" é uma aproximação.
  - Registrado (R4/R5): pedido com 2 SKUs do mesmo anúncio conta 2 pedidos
    na margem por pedido (alarme erra para avisar); o mesmo SKU em 2 modelos
    do mesmo anúncio vê a venda inteira em cada estoque (como a R1 do ML).

v1.3 "APARECE DESDE" (06/10/2026, plano aprovado pelo Thiago/Mestre)
  - Tabela sinal_historico (sql/sinais_historico.sql): uma linha por dia ×
    sinal, chave = data + a chave do Ciente (marketplace, loja, regra,
    objeto). Quem grava é o job diário jobs/historico_sinais.py (GitHub
    Actions do repo público, 12h de Brasília, usuário sinais_historico) com
    a MESMA montagem da tela (sinais_hoje_para_historico ->
    sinais_da_loja_hoje); a tela nunca grava ao abrir.
  - O histórico guarda os sinais ANTES do Ciente (o silêncio da gestora não
    apaga que o sinal acendeu).
  - "Aparece desde" = dias seguidos no histórico até o último dia gravado +
    hoje (calculado ao vivo). Conta só os dias em que o job rodou naquele
    marketplace: dia sem execução não quebra a sequência. "🆕 hoje" quando o
    sinal não estava no último dia gravado. Registrado (auditor 07/10, R4):
    "dia rodado" = dia com pelo menos um sinal gravado no marketplace; um dia
    em que o job rodou sem gravar nenhum sinal não conta (na prática não
    acontece: todo dia há dezenas de sinais por marketplace).
  - As leituras de "última foto" têm teto de data (estoque: data <= ontem;
    config de ads: captura < amanhã) para o backfill de um dia passado ler o
    dado DAQUELE dia. No uso diário nada muda.

RESSALVAS CONHECIDAS (auditor-tecnico, 05/10/2026, aprovado com ressalvas)
  - R1: o mesmo SKU em DOIS estoques do mesmo anúncio conta a venda nos dois
    (a venda não diz de qual variação saiu). O alarme fica pessimista (cada
    estoque vê a venda inteira). Em 05/10 era 1 caso, fora do Full.
  - R2: "Full zerado com ads" usa o gasto do ANÚNCIO inteiro (a API de ads
    não separa por variação); o texto do sinal diz isso.
  - R3: cada bloco (vendas, Full, ads, experiência, visitas) é montado e
    cada loja é desenhada isoladamente: um dado inesperado derruba só aquele
    bloco/loja, com st.error próprio.
  - R4: o aviso de "coletor não rodou" assume que data_processamento,
    data_captura e data_importacao estão em horário de Brasília sem fuso (é
    como os coletores gravam hoje). Se um coletor passar a gravar em UTC, o
    aviso erra em 3 horas.
"""

import hashlib
import io
import re
import time
from datetime import date, datetime, timedelta, timezone

import pandas as pd

import estoque_peca as ep

MARKETPLACE = 'MERCADO LIVRE'
SHOPEE = 'SHOPEE'

# O que muda entre as abas (o resto da regra é o mesmo)
MARKETPLACES = {
    MARKETPLACE: {'aba': 'Mercado Livre', 'sigla': 'ML', 'unidade_ads': 'unidade'},
    SHOPEE: {'aba': 'Shopee', 'sigla': 'Shopee', 'unidade_ads': 'pedido'},
}

# ============================================================
# LIMIARES (calibrar aqui)
# ============================================================

# Dias no fim das janelas que ficam FORA da comparação. Era 2 (v1, calibragem
# de 05/10); medido pelo [MESTRE ANÁLISES] em 06/10 na ML-LPT: o D-1 não mudou
# em 2 dias e o D-2 perdeu 1 de 111 pedidos (cancelamento) -> 0: as janelas
# terminam em D-1. Loja cuja carga de vendas do dia ainda não entrou fica com
# os sinais de venda suspensos ("carga pendente"), em vez de comparar.
DIAS_ATRASO_API = 0
SEMANAS_BASE = 4                 # base = média semanal das 4 semanas anteriores
QUEDA_VENDA = 0.50               # semana < 50% da média semanal → queda
ALTA_VENDA = 2.0                 # semana > 2× a média semanal → alta
RECEITA_MIN_RELEVANTE = 1000.0   # R$ nas 4 semanas de base: anúncio "relevante" (R$ 250/sem)

# Faixas de queda de venda/visitas (decisão do Thiago, 09/10/2026, sobre a proposta
# do [ANALISTA PERFORMANCE]; calibragem de 2 semanas com a Larissa). A faixa vem da
# média semanal da BASE (rec_base ÷ 4), nunca da semana atual; semana × média das 4
# semanas (o sábado vende ~25% menos: nunca diária).
#   média da base ≥ RECEITA_SEM_FAIXA_ALTA/sem : laranja (−10%), vermelho (−20%) e
#                                                amarelo (fora do projetado, abaixo)
#   RECEITA_MIN_RELEVANTE/4 a FAIXA_ALTA/sem   : só a régua de QUEDA_VENDA (−50%)
#   abaixo de RECEITA_MIN_RELEVANTE/4 por sem  : não acende
RECEITA_SEM_FAIXA_ALTA = 500.0
QUEDA_LARANJA = 0.10             # semana ≥ 10% abaixo da média semanal da base
QUEDA_VERMELHO = 0.20            # semana ≥ 20% abaixo
# AMARELO = "saiu do projetado": performance do mês (projeção do módulo Performance ÷
# meta do anúncio em dim_metas_anuncio) abaixo deste corte. É o corte do módulo:
# performance.py _cor_performance deixa de ser 🟢 (verde) abaixo de 100%.
PERF_CORTE_AMARELO = 100.0
MIGRACAO_MIN_GANHO = 0.5         # irmãos ganharam ≥ 50% do que o anúncio perdeu: a venda migrou
MIN_DIAS_MES_PROJECAO = 3        # menos dias fechados no mês: não projeta
# Venda em rajadas (caso Shopee Lithouse(Nala) LNE-60005-PN, 28–29/09: alta e queda
# em dias seguidos): só julga alta/queda o anúncio com venda em pelo menos tantos
# dos 28 dias da base. Calibrar com a Larissa.
MIN_DIAS_VENDA_BASE = 8
# Ruído de ads (8–9/10: ads_sem_venda 19 acesos com < R$ 20 em jogo; espiral com
# R$ 3/sem na ML-Nala L-0303)
MIN_GASTO_SEM_VENDA = 20.0       # R$ gastos nos dias seguidos sem venda de ads
MIN_GASTO_BASE_ESPIRAL = 20.0    # R$/sem de gasto na base para falar em "espiral"
DIAS_ROAS_SUBIU = 14             # ROAS objetivo subiu nesta janela → queda é informativo

JANELA_RITMO_FULL = 7            # venda recente (dias, terminando em D-3)
JANELA_PISO_FULL = 30            # piso: média de 30 dias (terminando em D-3)
FULL_URGENTE_DIAS = 7
FULL_ATENCAO_DIAS = 21           # 21 dias em todo o sistema (Thiago, 23/10)

DIAS_GASTO_SEM_VENDA = 3         # dias seguidos com gasto e zero venda de ads
ESPIRAL_QUEDA_GASTO = 0.50       # gasto da semana < 50% da média semanal
ESPIRAL_QUEDA_VENDA = 0.80       # venda da semana < 80% da média semanal
MIN_UNID_ADS_CUSTO = 3           # unidades de ads (30d) p/ julgar custo por venda

DIAS_REF_EXPERIENCIA = 7         # nota de hoje × nota de 7 dias atrás

# Shopee: views e nota (calibrar com o [MESTRE ANÁLISES])
JANELA_VIEWS_SHOPEE = 30         # views_30d de D × views_30d de D-30 (data exata)
MIN_AVAL_NOVAS = 3               # avaliações novas na janela para julgar a nota
QUEDA_NOTA_SHOPEE = 0.5          # nota das novas X pontos abaixo da média de D-30
MIN_ANUNCIOS_FAMILIA = 2         # anúncios da mesma peça que pioraram

# Ciente: quando o silenciado volta antes da data (calibrar aqui)
PIORA_FATOR_RS = 1.5             # R$ em jogo / prejuízo por unidade cresceu 50%
PIORA_FATOR_GASTO = 2.0          # gasto de ads dobrou
PIORA_QUEDA_PP = 0.20            # queda aprofundou 20 pontos percentuais
DIAS_SILENCIO_PADRAO = 7
DIAS_SILENCIO_MAX = 60           # igual à CHECK sinal_ciente_prazo
DIAS_SELO_VENCIDO = 7            # mostra "voltou: venceu" por 7 dias

MOTIVOS = {'falta_fornecedor': 'Falta no fornecedor',
           'proposital': 'Decisão proposital',
           'em_andamento': 'Já em andamento',
           'alarme_falso': 'Alarme falso / não serve',
           'outro': 'Outro',
           'feito': 'Feito'}

# Ação da análise de ads ([HISTÓRICO E AÇÕES] etapa 2): ciente com estes motivos
# encerra a ação (não volta quando o silêncio vence); "Já em andamento" e
# "Outro" voltam pela data, como qualquer sinal.
MOTIVOS_ENCERRAM_ACAO = ('feito', 'proposital', 'alarme_falso')
MOTIVOS_SO_ACAO = ('feito',)     # "Feito" não serve para os outros sinais (auditor R2)


def motivos_para(regras):
    """Os motivos que o formulário/Excel oferecem para estes sinais: "Feito" só
    quando TODOS são ação da análise de ads."""
    so_acao = bool(regras) and all(r == 'ads_acao' for r in regras)
    return [m for m in MOTIVOS if so_acao or m not in MOTIVOS_SO_ACAO]
PRAZO_ACAO_MAX = 60              # igual ao gatilho de ads_acao_decisao
PRAZO_ACAO_PADRAO = 7            # quando o "checar em" do analista já passou

REGRAS = {'vendas_queda': 'Venda caiu', 'vendas_alta': 'Venda subiu',
          'full_cobertura': 'Full acabando', 'full_zerado_ads': 'Full zerado com ads',
          'full_envio': 'Envio entrou no Full', 'full_ruptura': 'Ruptura',
          'ads_config': 'ROAS/orçamento mudou', 'ads_sem_venda': 'Ads sem venda',
          'ads_custo': 'Custo de ads > margem', 'ads_espiral': 'Espiral de ads',
          'exp_anuncio': 'Experiência piorou', 'exp_familia': 'Experiência da família',
          'visitas_queda': 'Visitas/visualizações caíram',
          'visitas_alta': 'Visitas/visualizações subiram',
          'full_parado': 'Full parado',
          'ads_acao': 'Ação da análise de ads'}

# Regras que comparam janelas de VENDA: suspensas na loja com carga pendente.
REGRAS_DE_VENDA = ('vendas_queda', 'vendas_alta', 'ads_espiral', 'full_ruptura', 'ads_custo',
                   'full_cobertura', 'visitas_queda', 'visitas_alta')

# Loja só de upload: janelas até o último dia com upload; suspende acima disto
UPLOAD_MAX_DIAS = 7

# Excel: limites do arquivo que sobe (auditor 06/10, R1)
EXCEL_MAX_BYTES = 2 * 1024 * 1024
EXCEL_MAX_LINHAS = 5000

# v1.3: histórico lido pela tela (dias para trás)
DIAS_HISTORICO = 60
# Fontes cuja falha NÃO impede o job de gravar o dia. A projeção do Performance
# só dá o amarelo; o job (Actions, pandas + psycopg2, usuário sinais_historico) não
# a lê, e por isso não gravou nada em 13 e 14/10. Sem ela o histórico só perde o
# amarelo. Qualquer outra fonte em erro continua barrando o dia inteiro.
FONTES_OPCIONAIS_HISTORICO = frozenset({'performance', 'acoes'})

MAX_SINAIS_POR_LOJA = 10
TTL_LEITURA_S = 600              # leitura do dia em memória por 10 min
HORA_COLETA_COMPLETA = 10        # depois das 10h (Brasília) o dado do dia já devia ter chegado
DIAS_LEITURA_FRESCOR = 10

BRT = timezone(timedelta(hours=-3))


# ============================================================
# JANELAS
# ============================================================

def janelas(hoje):
    """Todas as datas que a tela usa, a partir de HOJE (Brasília)."""
    ontem = hoje - timedelta(days=1)
    fim = hoje - timedelta(days=DIAS_ATRASO_API + 1)                 # D-1
    sem_ini = fim - timedelta(days=6)                                # D-7
    base_fim = sem_ini - timedelta(days=1)                           # D-8
    base_ini = base_fim - timedelta(days=7 * SEMANAS_BASE - 1)       # D-35
    ritmo_ini = fim - timedelta(days=JANELA_RITMO_FULL - 1)
    piso_ini = fim - timedelta(days=JANELA_PISO_FULL - 1)
    mes_ini = ontem.replace(day=1)
    mesmo_dia = [ontem - timedelta(days=7 * k) for k in range(1, SEMANAS_BASE + 1)]
    return {
        'hoje': hoje, 'ontem': ontem, 'fim': fim,
        'sem_ini': sem_ini, 'base_ini': base_ini, 'base_fim': base_fim,
        'ritmo_ini': ritmo_ini, 'piso_ini': piso_ini,
        'mes_ini': mes_ini, 'mesmo_dia': mesmo_dia,
        'ini_resumo': min(mes_ini, mesmo_dia[-1]),
        'ini_vendas': min(base_ini, piso_ini),
        'recente_ini': hoje - timedelta(days=DIAS_GASTO_SEM_VENDA),
        'ini_curto': hoje - timedelta(days=DIAS_LEITURA_FRESCOR),
    }


# ============================================================
# SQL — parâmetros ligados (psycopg2); sem schema de propósito: o teste usa
# tabelas TEMPORÁRIAS com os mesmos nomes. Toda leitura filtra por data em
# coluna com índice e pela lista de lojas permitidas.
# ============================================================

SQL_LOJAS_ML = """
    SELECT loja FROM dim_lojas WHERE marketplace = %(marketplace)s ORDER BY loja
"""

SQL_RESUMO = """
    SELECT loja_origem AS loja,
           SUM(valor_venda_efetivo) FILTER (WHERE data_venda = %(ontem)s)          AS rec_ontem,
           SUM(valor_venda_efetivo) FILTER (WHERE data_venda = ANY(%(mesmo_dia)s)) AS rec_mesmo_dia,
           SUM(valor_venda_efetivo) FILTER (WHERE data_venda >= %(mes_ini)s)       AS rec_mes
      FROM fact_vendas_snapshot
     WHERE marketplace_origem = %(marketplace)s
       AND loja_origem = ANY(%(lojas)s)
       AND data_venda >= %(ini_resumo)s AND data_venda <= %(ontem)s
     GROUP BY loja_origem
"""

# Meta que vale no mês (C60): a cadastrada ou, sem ela, a do último mês com meta.
# Mesma regra de performance_utils.SQL_METAS_LOJA_VIGENTES; mes_origem diz de onde veio.
SQL_METAS = """
    SELECT DISTINCT ON (loja_origem) loja_origem, meta_receita, ano_mes AS mes_origem
      FROM dim_metas_loja
     WHERE ano_mes <= %(ano_mes)s AND meta_receita > 0
       AND loja_origem = ANY(%(lojas)s)
     ORDER BY loja_origem, ano_mes DESC
"""

# Por (loja, anúncio, SKU): a unidade nunca mistura SKUs.
SQL_VENDAS_ANUNCIO = """
    SELECT loja_origem AS loja, codigo_anuncio AS anuncio, sku,
           SUM(valor_venda_efetivo) FILTER (WHERE data_venda >= %(sem_ini)s)   AS rec_sem,
           SUM(valor_venda_efetivo) FILTER (WHERE data_venda >= %(base_ini)s
                                              AND data_venda <= %(base_fim)s) AS rec_base,
           SUM(quantidade) FILTER (WHERE data_venda >= %(ritmo_ini)s)          AS qtd_ritmo,
           SUM(quantidade) FILTER (WHERE data_venda >= %(piso_ini)s)           AS qtd_30,
           SUM(valor_venda_efetivo) FILTER (WHERE data_venda >= %(piso_ini)s)  AS rec_30,
           SUM(margem_total) FILTER (WHERE data_venda >= %(piso_ini)s)         AS margem_30,
           COUNT(DISTINCT numero_pedido) FILTER (WHERE data_venda >= %(piso_ini)s) AS pedidos_30,
           ARRAY_AGG(DISTINCT data_venda) FILTER (WHERE data_venda >= %(base_ini)s
                                                    AND data_venda <= %(base_fim)s)  AS dias_base
      FROM fact_vendas_snapshot
     WHERE marketplace_origem = %(marketplace)s
       AND loja_origem = ANY(%(lojas)s)
       AND codigo_anuncio IS NOT NULL
       AND data_venda >= %(ini_vendas)s AND data_venda <= %(fim)s
     GROUP BY loja_origem, codigo_anuncio, sku
"""

# Shopee: o anúncio vem do espelho (só a ponte; os números são do snapshot).
# Sem par no espelho (Litstore, que é upload): o anúncio vira "SKU:<sku>".
SQL_VENDAS_ANUNCIO_SHOPEE = """
    SELECT f.loja_origem AS loja,
           COALESCE(i.id_anuncio_plataforma, 'SKU:' || f.sku) AS anuncio, f.sku,
           SUM(f.valor_venda_efetivo) FILTER (WHERE f.data_venda >= %(sem_ini)s)   AS rec_sem,
           SUM(f.valor_venda_efetivo) FILTER (WHERE f.data_venda >= %(base_ini)s
                                                AND f.data_venda <= %(base_fim)s) AS rec_base,
           SUM(f.quantidade) FILTER (WHERE f.data_venda >= %(ritmo_ini)s)          AS qtd_ritmo,
           SUM(f.quantidade) FILTER (WHERE f.data_venda >= %(piso_ini)s)           AS qtd_30,
           SUM(f.valor_venda_efetivo) FILTER (WHERE f.data_venda >= %(piso_ini)s)  AS rec_30,
           SUM(f.margem_total) FILTER (WHERE f.data_venda >= %(piso_ini)s)         AS margem_30,
           COUNT(DISTINCT f.numero_pedido) FILTER (WHERE f.data_venda >= %(piso_ini)s) AS pedidos_30,
           ARRAY_AGG(DISTINCT f.data_venda) FILTER (WHERE f.data_venda >= %(base_ini)s
                                                      AND f.data_venda <= %(base_fim)s)  AS dias_base
      FROM fact_vendas_snapshot f
      LEFT JOIN fact_pedidos_itens_marketplace i
             ON i.marketplace = f.marketplace_origem AND i.loja = f.loja_origem
            AND i.numero_pedido = f.numero_pedido AND i.sku = f.sku
     WHERE f.marketplace_origem = %(marketplace)s
       AND f.loja_origem = ANY(%(lojas)s)
       AND f.data_venda >= %(ini_vendas)s AND f.data_venda <= %(fim)s
     GROUP BY f.loja_origem, COALESCE(i.id_anuncio_plataforma, 'SKU:' || f.sku), f.sku
"""

SQL_PONTE = """
    SELECT DISTINCT loja, anuncio_id, estoque_id, sku, COALESCE(em_full, false) AS em_full
      FROM dim_estoque_anuncio
     WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s)
       AND estoque_id IS NOT NULL AND anuncio_id IS NOT NULL
"""

# Última foto de cada loja, um estoque por linha.
SQL_ESTOQUE_FOTO = """
    WITH ult AS (
        SELECT loja, max(data) AS data
          FROM fact_estoque_diario
         WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s)
           AND data >= %(ini_curto)s AND data <= %(ontem)s
         GROUP BY loja)
    SELECT f.loja, f.estoque_id, f.data,
           COALESCE(f.full_disponivel, 0)       AS full_disponivel,
           COALESCE(f.full_em_transferencia, 0) AS full_em_transferencia,
           COALESCE(f.unidades_recebidas, 0)    AS unidades_recebidas,
           f.galpao_disponivel
      FROM fact_estoque_diario f
      JOIN ult u ON u.loja = f.loja AND u.data = f.data
     WHERE f.marketplace = %(marketplace)s
"""

# Estoque dia a dia na semana avaliada (para a espiral).
SQL_ESTOQUE_SEMANA = """
    SELECT loja, estoque_id, data,
           COALESCE(full_disponivel, 0) AS full_disponivel, galpao_disponivel
      FROM fact_estoque_diario
     WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s)
       AND data >= %(sem_ini)s AND data <= %(fim)s
"""

SQL_ADS = """
    SELECT loja, codigo_anuncio AS anuncio,
           SUM(gasto_ads) FILTER (WHERE data >= %(sem_ini)s AND data <= %(fim)s)      AS gasto_sem,
           SUM(gasto_ads) FILTER (WHERE data >= %(base_ini)s AND data <= %(base_fim)s) AS gasto_base,
           SUM(gasto_ads) FILTER (WHERE data = %(ontem)s)                             AS gasto_ontem,
           SUM(gasto_ads) FILTER (WHERE data >= %(recente_ini)s)                      AS gasto_recente,
           COUNT(DISTINCT data) FILTER (WHERE data >= %(recente_ini)s
                                          AND gasto_ads > 0)                          AS dias_com_gasto,
           SUM(vendas) FILTER (WHERE data >= %(recente_ini)s)                         AS unid_recente,
           SUM(gasto_ads) FILTER (WHERE data >= %(piso_ini)s AND data <= %(fim)s)     AS gasto_30,
           SUM(vendas) FILTER (WHERE data >= %(piso_ini)s AND data <= %(fim)s)        AS unid_ads_30,
           SUM(cliques) FILTER (WHERE data >= %(piso_ini)s AND data <= %(fim)s)       AS cliques_30
      FROM fact_ads_performance
     WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s)
       AND codigo_anuncio IS NOT NULL
       AND data >= %(ini_vendas)s AND data <= %(ontem)s
     GROUP BY loja, codigo_anuncio
"""

# Foto de config de hoje × a foto anterior de cada campanha. A foto sai às
# ~05h30: o que a gestora mudou ONTEM aparece na foto de HOJE.
# A campanha é o CÓDIGO (chave; sem código, o id_campanha, como na Shopee); id_campanha
# e campanha saem da própria foto, porque o objeto do Ciente é montado com esse nome
# (mudar para o primeiro nome reabriria a marcação da Larissa na Fita, 30/10).
SQL_CONFIG_MUDOU = """
    WITH c AS (
        SELECT DISTINCT ON (loja, COALESCE(codigo_campanha, id_campanha), data_captura::date)
               loja, COALESCE(codigo_campanha, id_campanha) AS chave, id_campanha, campanha,
               data_captura::date AS dia,
               roas_objetivo, orcamento_diario, detalhe->>'item_id' AS item_id
          FROM fact_ads_campanha_config
         WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s)
           AND data_captura >= %(ini_curto)s AND data_captura < %(amanha)s
         ORDER BY loja, COALESCE(codigo_campanha, id_campanha), data_captura::date,
                  data_captura DESC),
    r AS (
        SELECT c.*, row_number() OVER (PARTITION BY loja, chave ORDER BY dia DESC) AS k
          FROM c)
    SELECT a.loja, a.id_campanha, a.campanha, b.dia AS dia_antes, a.dia AS dia_agora,
           b.roas_objetivo AS roas_antes, a.roas_objetivo AS roas_agora,
           b.orcamento_diario AS orc_antes, a.orcamento_diario AS orc_agora, a.item_id
      FROM r a
      JOIN r b ON b.loja = a.loja AND b.chave = a.chave AND b.k = 2
     WHERE a.k = 1 AND a.dia = %(hoje)s
       AND (a.roas_objetivo IS DISTINCT FROM b.roas_objetivo
            OR a.orcamento_diario IS DISTINCT FROM b.orcamento_diario)
"""

# ROAS objetivo que SUBIU nos últimos DIAS_ROAS_SUBIU dias: a última subida de cada
# campanha (foto do dia anterior × foto do dia). Explica a queda de venda que vem
# depois (a gestora apertou o ROAS de propósito) — vira informativo, não espiral.
SQL_ROAS_SUBIU = """
    WITH c AS (
        SELECT DISTINCT ON (loja, COALESCE(codigo_campanha, id_campanha), data_captura::date)
               loja, COALESCE(codigo_campanha, id_campanha) AS chave, id_campanha, campanha,
               data_captura::date AS dia,
               roas_objetivo, detalhe->>'item_id' AS item_id
          FROM fact_ads_campanha_config
         WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s)
           AND data_captura >= %(ini_roas)s AND data_captura < %(amanha)s
         ORDER BY loja, COALESCE(codigo_campanha, id_campanha), data_captura::date,
                  data_captura DESC),
    l AS (
        SELECT c.*, lag(roas_objetivo) OVER (PARTITION BY loja, chave ORDER BY dia) AS antes
          FROM c),
    s AS (
        SELECT l.*, row_number() OVER (PARTITION BY loja, chave ORDER BY dia DESC) AS k
          FROM l
         WHERE antes > 0 AND roas_objetivo > antes AND dia >= %(roas_desde)s)
    SELECT loja, id_campanha, campanha, dia, antes, roas_objetivo, item_id
      FROM s WHERE k = 1
"""

SQL_EXPERIENCIA = """
    WITH d AS (
        SELECT loja, max(data) AS data
          FROM fact_saude_anuncio
         WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s)
           AND tipo_sinal = 'experiencia_compra'
           AND data >= %(ini_curto)s AND data <= %(hoje)s
         GROUP BY loja)
    SELECT s.loja, s.codigo_anuncio, s.data, s.valor, s.texto,
           r.valor AS valor_ref, r.texto AS texto_ref
      FROM fact_saude_anuncio s
      JOIN d ON d.loja = s.loja AND d.data = s.data
      LEFT JOIN fact_saude_anuncio r
             ON r.marketplace = s.marketplace AND r.loja = s.loja
            AND r.codigo_anuncio = s.codigo_anuncio AND r.tipo_sinal = s.tipo_sinal
            AND r.data = s.data - %(dias_ref)s
     WHERE s.marketplace = %(marketplace)s AND s.tipo_sinal = 'experiencia_compra'
       AND s.data >= %(ini_curto)s AND s.codigo_anuncio IS NOT NULL
"""

SQL_EXISTE_VISITAS = "SELECT to_regclass('vw_visitas_dia') IS NOT NULL"

SQL_EXISTE_VIEWS_SHOPEE = "SELECT to_regclass('vw_views_shopee_30d') IS NOT NULL"

# Shopee: views de PÁGINA dos 30 dias fechados que terminam em `data`; D (a
# última foto de cada loja até ontem) × D-30 na data EXATA.
SQL_VIEWS_SHOPEE = """
    WITH d AS (
        SELECT loja, max(data) AS data
          FROM vw_views_shopee_30d
         WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s)
           AND data >= %(ini_curto)s AND data <= %(ontem)s
         GROUP BY loja)
    SELECT a.loja, a.codigo_anuncio, a.data, a.views_30d, a.rating_star, a.comment_count,
           b.views_30d AS views_ref, b.rating_star AS rating_ref, b.comment_count AS aval_ref
      FROM vw_views_shopee_30d a
      JOIN d ON d.loja = a.loja AND d.data = a.data
      LEFT JOIN vw_views_shopee_30d b
             ON b.marketplace = a.marketplace AND b.loja = a.loja
            AND b.codigo_anuncio = a.codigo_anuncio
            AND b.data = a.data - %(janela_views)s
     WHERE a.marketplace = %(marketplace)s AND a.data >= %(ini_curto)s
"""

SQL_VISITAS = """
    SELECT loja, codigo_anuncio AS anuncio,
           SUM(visitas) FILTER (WHERE data >= %(sem_ini)s)                       AS vis_sem,
           SUM(visitas) FILTER (WHERE data >= %(base_ini)s AND data <= %(base_fim)s) AS vis_base
      FROM vw_visitas_dia
     WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s)
       AND data >= %(base_ini)s AND data <= %(fim)s
     GROUP BY loja, codigo_anuncio
"""

# Última chegada de cada fonte, por loja (horário de Brasília, sem fuso).
SQL_FRESCOR = """
    SELECT 'Vendas' AS fonte, loja_origem AS loja,
           max(data_processamento) FILTER (WHERE arquivo_origem = 'API') AS ultima
      FROM fact_vendas_snapshot
     WHERE marketplace_origem = %(marketplace)s AND loja_origem = ANY(%(lojas)s)
       AND data_venda >= %(ini_curto)s
     GROUP BY loja_origem
    UNION ALL
    SELECT 'Último dia de venda (upload)', loja_origem,
           max(data_venda)::timestamp
      FROM fact_vendas_snapshot
     WHERE marketplace_origem = %(marketplace)s AND loja_origem = ANY(%(lojas)s)
       AND data_venda >= %(ini_vendas)s AND arquivo_origem IS DISTINCT FROM 'API'
     GROUP BY loja_origem
    UNION ALL
    SELECT 'Estoque', loja, max(data_captura)
      FROM fact_estoque_diario
     WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s) AND data >= %(ini_curto)s
     GROUP BY loja
    UNION ALL
    SELECT 'Ads', loja, max(data_importacao)
      FROM fact_ads_performance
     WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s) AND data >= %(ini_curto)s
     GROUP BY loja
    UNION ALL
    SELECT 'Config. de ads', loja, max(data_captura)
      FROM fact_ads_campanha_config
     WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s)
       AND data_captura >= %(ini_curto)s
     GROUP BY loja
    UNION ALL
    SELECT 'Experiência', loja, max(data_importacao)
      FROM fact_saude_anuncio
     WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s) AND data >= %(ini_curto)s
       AND tipo_sinal = 'experiencia_compra'
     GROUP BY loja
"""

# ---- Ciente (v1.1): a única escrita do módulo ----------------------------
SQL_EXISTE_CIENTE = "SELECT to_regclass('sinal_ciente') IS NOT NULL"

# Abertos (não encerrados por gente). Vencer e piorar são julgados no Python.
SQL_CIENTES_ABERTOS = """
    SELECT id, loja, regra, objeto, motivo, nota, silenciar_ate, medida_no_ciente,
           texto_no_ciente, criado_por, criado_em
      FROM sinal_ciente
     WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s)
       AND encerrado_em IS NULL
"""

SQL_FECHAR_ABERTO = """
    UPDATE sinal_ciente
       SET encerrado_em = (now() AT TIME ZONE 'America/Sao_Paulo'),
           encerrado_por = %(usuario)s, como_encerrou = 'substituido'
     WHERE marketplace = %(marketplace)s AND loja = %(loja)s AND regra = %(regra)s
       AND objeto = %(objeto)s AND encerrado_em IS NULL
"""

SQL_INSERIR_CIENTE = """
    INSERT INTO sinal_ciente
           (marketplace, loja, regra, objeto, motivo, nota, silenciar_ate,
            medida_no_ciente, texto_no_ciente, criado_por)
    VALUES (%(marketplace)s, %(loja)s, %(regra)s, %(objeto)s, %(motivo)s, %(nota)s,
            %(silenciar_ate)s, %(medida)s, %(texto)s, %(usuario)s)
"""

SQL_REATIVAR = """
    UPDATE sinal_ciente
       SET encerrado_em = (now() AT TIME ZONE 'America/Sao_Paulo'),
           encerrado_por = %(usuario)s, como_encerrou = 'reativado'
     WHERE id = %(id)s AND marketplace = %(marketplace)s AND loja = ANY(%(lojas)s)
       AND encerrado_em IS NULL
"""

# ---- Histórico (v1.3): lido pela tela, gravado SÓ pelo job ----------------
SQL_EXISTE_HISTORICO = "SELECT to_regclass('sinal_historico') IS NOT NULL"

# As chaves gravadas nos dias anteriores das lojas do usuário.
SQL_HISTORICO = """
    SELECT data, loja, regra, objeto
      FROM sinal_historico
     WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s)
       AND data >= %(ini_hist)s AND data < %(hoje)s
"""

# Os dias em que o job rodou no marketplace (qualquer loja): só datas.
SQL_HISTORICO_DIAS = """
    SELECT DISTINCT data
      FROM sinal_historico
     WHERE marketplace = %(marketplace)s
       AND data >= %(ini_hist)s AND data < %(hoje)s
"""

SQL_GRAVAR_HISTORICO = """
    INSERT INTO sinal_historico (data, marketplace, loja, regra, objeto, medida, em_jogo)
    VALUES (%(data)s, %(marketplace)s, %(loja)s, %(regra)s, %(objeto)s, %(medida)s,
            %(em_jogo)s)
    ON CONFLICT (data, marketplace, loja, regra, objeto) DO UPDATE
       SET medida = EXCLUDED.medida, em_jogo = EXCLUDED.em_jogo,
           gravado_em = (now() AT TIME ZONE 'America/Sao_Paulo')
"""

# ---- Ações da análise de ads ([HISTÓRICO E AÇÕES] etapa 2) ----------------
# Tabelas de sql/ads_acoes.sql. A proposta (ads_acao) só o rodar_ciclo grava;
# a caixinha (ads_acao_decisao) só o app grava, e o gatilho do banco só aceita
# a responsável da loja (dim_loja_responsavel_ads) ou ADMIN.
SQL_EXISTE_ACOES = "SELECT to_regclass('ads_acao_decisao') IS NOT NULL"

# O plano do ciclo MAIS RECENTE de cada loja (pelo período, não pelo nome do
# ciclo: a ML-Nala usa letras), com a decisão de cada ação. O teto de data
# (amanha) deixa o backfill do histórico ver só o que existia naquele dia.
SQL_ACOES = """
    WITH ult AS (
        SELECT DISTINCT ON (loja) loja, ciclo
          FROM v_ads_acao_vigente
         WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s)
           AND gravado_em < %(amanha)s
         ORDER BY loja, periodo_ini DESC, rodada_em DESC
    )
    SELECT a.id, a.loja, a.ciclo, a.periodo_ini, a.periodo_fim, a.ordem, a.objeto,
           a.codigo_anuncio, a.sku, a.nome_produto, a.acao, a.dono, a.numero_esperado,
           a.checar_em, d.vai_executar, d.prazo, d.decidido_por, d.decidido_em, a.gravado_em
      FROM v_ads_acao_vigente a
      JOIN ult u ON u.loja = a.loja AND u.ciclo = a.ciclo
      LEFT JOIN ads_acao_decisao d ON d.id_acao = a.id AND d.decidido_em < %(amanha)s
     WHERE a.marketplace = %(marketplace)s
     ORDER BY a.loja, a.ordem
"""

# Auditor R6 (decisão do Thiago, 26/10): ação MARCADA de um plano anterior fica na
# tela até a gestora responder com um motivo que encerra (Feito / proposital /
# alarme falso). Só a tela lê isto (precisa de sinal_ciente).
SQL_ACOES_ABERTAS_ANTERIORES = """
    WITH ult AS (
        SELECT DISTINCT ON (loja) loja, ciclo
          FROM v_ads_acao_vigente
         WHERE marketplace = %(marketplace)s AND loja = ANY(%(lojas)s)
           AND gravado_em < %(amanha)s
         ORDER BY loja, periodo_ini DESC, rodada_em DESC
    )
    SELECT a.id, a.loja, a.ciclo, a.periodo_ini, a.periodo_fim, a.ordem, a.objeto,
           a.codigo_anuncio, a.sku, a.nome_produto, a.acao, a.dono, a.numero_esperado,
           a.checar_em, d.vai_executar, d.prazo, d.decidido_por, d.decidido_em, a.gravado_em
      FROM v_ads_acao_vigente a
      JOIN ads_acao_decisao d ON d.id_acao = a.id AND d.vai_executar
     WHERE a.marketplace = %(marketplace)s AND a.loja = ANY(%(lojas)s)
       AND NOT EXISTS (SELECT 1 FROM ult u WHERE u.loja = a.loja AND u.ciclo = a.ciclo)
       AND NOT EXISTS (SELECT 1 FROM sinal_ciente s
                        WHERE s.marketplace = a.marketplace AND s.loja = a.loja
                          AND s.regra = 'ads_acao' AND s.objeto = 'acao:' || a.id
                          AND s.encerrado_em IS NULL AND s.motivo = ANY(%(encerram)s))
     ORDER BY a.loja, a.periodo_ini, a.ordem
"""

SQL_RESPONSAVEIS = """
    SELECT l.loja, u.username
      FROM dim_loja_responsavel_ads r
      JOIN dim_lojas l ON l.id = r.id_loja
      JOIN dim_usuarios u ON u.id_usuario = r.id_usuario
     WHERE l.marketplace = %(marketplace)s AND l.loja = ANY(%(lojas)s)
"""

SQL_DECIDIR_ACAO = """
    INSERT INTO ads_acao_decisao (id_acao, vai_executar, prazo, decidido_por)
    VALUES (%(id_acao)s, true, %(prazo)s, %(usuario)s)
    ON CONFLICT (id_acao) DO NOTHING
"""

ACAO_COLS = ('id', 'loja', 'ciclo', 'periodo_ini', 'periodo_fim', 'ordem', 'objeto',
             'codigo_anuncio', 'sku', 'nome_produto', 'acao', 'dono', 'numero_esperado',
             'checar_em', 'vai_executar', 'prazo', 'decidido_por', 'decidido_em',
             'gravado_em')

FONTES_FRESCOR = ('Vendas', 'Estoque', 'Ads', 'Config. de ads', 'Experiência')
# Dias de idade a partir dos quais a fonte conta como atrasada (padrão 1 = não chegou hoje).
# Experiência (saúde do anúncio) só é coletada SEG e QUI desde 27/11/2026 (dieta de minutos
# do GitHub): o maior intervalo é qui -> seg (4 dias), então só acusa a partir de 4.
FOLGA_FRESCOR = {'Experiência': 4}

TODAS_AS_SQL = (SQL_LOJAS_ML, SQL_RESUMO, SQL_METAS, SQL_VENDAS_ANUNCIO,
                SQL_VENDAS_ANUNCIO_SHOPEE, SQL_EXISTE_VIEWS_SHOPEE, SQL_VIEWS_SHOPEE, SQL_PONTE,
                SQL_ESTOQUE_FOTO, SQL_ESTOQUE_SEMANA, SQL_ADS, SQL_CONFIG_MUDOU,
                SQL_ROAS_SUBIU, SQL_EXPERIENCIA, SQL_EXISTE_VISITAS, SQL_VISITAS, SQL_FRESCOR,
                SQL_EXISTE_HISTORICO, SQL_HISTORICO, SQL_HISTORICO_DIAS, SQL_GRAVAR_HISTORICO,
                SQL_EXISTE_CIENTE, SQL_CIENTES_ABERTOS, SQL_FECHAR_ABERTO,
                SQL_INSERIR_CIENTE, SQL_REATIVAR, SQL_EXISTE_ACOES, SQL_ACOES,
                SQL_ACOES_ABERTAS_ANTERIORES, SQL_RESPONSAVEIS, SQL_DECIDIR_ACAO)


def params(hoje, lojas, mkt=MARKETPLACE):
    p = janelas(hoje)
    p.update({'marketplace': mkt, 'lojas': list(lojas),
              'amanha': hoje + timedelta(days=1),
              'ini_hist': hoje - timedelta(days=DIAS_HISTORICO),
              'dias_ref': DIAS_REF_EXPERIENCIA, 'janela_views': JANELA_VIEWS_SHOPEE,
              'ano_mes': p['ontem'].strftime('%Y-%m'),
              'ini_roas': hoje - timedelta(days=DIAS_ROAS_SUBIU + 16),
              'roas_desde': hoje - timedelta(days=DIAS_ROAS_SUBIU),
              'encerram': list(MOTIVOS_ENCERRAM_ACAO)})
    return p


# ============================================================
# LEITURA (só SELECT; cada fonte isolada: uma que falhe não derruba as outras)
# ============================================================

def _ler(conn, sql, p):
    """Uma consulta. Rollback SÓ no erro (a transação abortada não pode
    derrubar as leituras seguintes); no sucesso não gasta a ida e volta: a
    conexão volta ao pool com rollback no close."""
    cur = conn.cursor()
    try:
        cur.execute(sql, p)
        return cur.fetchall()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()


FONTES = {
    'resumo': SQL_RESUMO,
    'metas': SQL_METAS,
    'vendas': SQL_VENDAS_ANUNCIO,
    'ponte': SQL_PONTE,
    'foto': SQL_ESTOQUE_FOTO,
    'estoque_semana': SQL_ESTOQUE_SEMANA,
    'ads': SQL_ADS,
    'config': SQL_CONFIG_MUDOU,
    'roas_subiu': SQL_ROAS_SUBIU,
    'experiencia': SQL_EXPERIENCIA,
    'frescor': SQL_FRESCOR,
}


def fontes(mkt):
    """As consultas do dia de cada marketplace (a Shopee pega o anúncio pelo
    espelho e ainda não tem a "experiência de compra" do ML)."""
    f = dict(FONTES)
    if mkt == SHOPEE:
        f['vendas'] = SQL_VENDAS_ANUNCIO_SHOPEE
        f.pop('experiencia')
    return f


def ler_cientes(conn, lojas, mkt=MARKETPLACE):
    """Cientes abertos das lojas; None se a tabela não existe. Erro sobe."""
    if not _ler(conn, SQL_EXISTE_CIENTE, {})[0][0]:
        return None
    return _ler(conn, SQL_CIENTES_ABERTOS, {'marketplace': mkt, 'lojas': list(lojas)})


def ler_plano(conn, hoje, lojas, mkt=MARKETPLACE):
    """(ações do ciclo mais recente de cada loja, {loja: responsável}, ações MARCADAS
    de planos anteriores ainda sem resposta que encerra) relidas a cada carga (a
    caixinha muda a cada clique); None se a etapa 2 não existe. As anteriores
    abertas só a tela lê (precisam de sinal_ciente, que o usuário do job não lê)."""
    if not _ler(conn, SQL_EXISTE_ACOES, {})[0][0]:
        return None
    p = {'marketplace': mkt, 'lojas': list(lojas), 'amanha': hoje + timedelta(days=1),
         'encerram': list(MOTIVOS_ENCERRAM_ACAO)}
    acoes = [dict(zip(ACAO_COLS, r)) for r in _ler(conn, SQL_ACOES, p)]
    abertas = [dict(zip(ACAO_COLS, r)) for r in _ler(conn, SQL_ACOES_ABERTAS_ANTERIORES, p)]
    return acoes, dict(_ler(conn, SQL_RESPONSAVEIS, p)), abertas


def ler_tudo(conn, hoje, lojas, mkt=MARKETPLACE):
    """{fonte: linhas} e {fonte: exceção}: a leitura do DIA (vai para a
    memória). Visitas só se a view existir (None = ainda não existe). Os
    cientes NÃO entram aqui: mudam a cada clique (ler_cientes)."""
    p = params(hoje, lojas, mkt)
    dados, erros = {}, {}
    for nome, sql in fontes(mkt).items():
        try:
            dados[nome] = _ler(conn, sql, p)
        except Exception as e:  # noqa: BLE001 — vira aviso por bloco na tela
            erros[nome] = e
    try:
        dados['composicao'] = _ler(conn, ep.SQL_COMPOSICAO, {})
        dados['mapa'] = dict(_ler(conn, ep.SQL_MAPEAMENTO, {}))
    except Exception as e:  # noqa: BLE001
        erros['composicao'] = e
    try:
        if _ler(conn, SQL_EXISTE_HISTORICO, {})[0][0]:
            dados['historico'] = _ler(conn, SQL_HISTORICO, p)
            dados['historico_dias'] = [r[0] for r in _ler(conn, SQL_HISTORICO_DIAS, p)]
        else:
            dados['historico'] = None           # SQL da v1.3 ainda não aplicado
    except Exception as e:  # noqa: BLE001
        erros['historico'] = e
    existe, sql_v = ((SQL_EXISTE_VIEWS_SHOPEE, SQL_VIEWS_SHOPEE) if mkt == SHOPEE
                     else (SQL_EXISTE_VISITAS, SQL_VISITAS))
    try:
        if _ler(conn, existe, {})[0][0]:
            dados['visitas'] = _ler(conn, sql_v, p)
        else:
            dados['visitas'] = None
    except Exception as e:  # noqa: BLE001
        erros['visitas'] = e
    try:
        if _ler(conn, SQL_EXISTE_ACOES, {})[0][0]:
            dados['acoes'] = _ler(conn, SQL_ACOES, p)
        else:
            dados['acoes'] = None               # SQL da etapa 2 ainda não aplicado
    except Exception as e:  # noqa: BLE001
        erros['acoes'] = e
    # Fecha a transação de leitura já aqui: sem isto ela segura AccessShareLock
    # em ~10 tabelas até o close (auditor 06/10, R2). Uma ida e volta só.
    try:
        conn.rollback()
    except Exception:  # noqa: BLE001
        pass
    return dados, erros


# ============================================================
# CONTAS (sem banco)
# ============================================================

def _f(v):
    return float(v) if v is not None else 0.0


def _brl(v):
    return ep._brl(v)


def _dec(v, casas=1):
    return f'{v:.{casas}f}'.replace('.', ',')


def _pct(v):
    return f'{v * 100:+.0f}%'.replace('.', ',')


def anuncio_da_campanha(id_campanha, campanha=None):
    """No ML cada campanha é um anúncio só: 'MLB4639959197 Torx + Allen'."""
    for t in (id_campanha, campanha):
        m = re.match(r'\s*(MLB\d+)', t or '')
        if m:
            return m.group(1)
    return None


def objeto_campanha(anuncio, campanha, dia):
    """Objeto do ciente de mudança de ROAS/orçamento: MLB@data; campanha sem
    MLB vira camp:<hash curto do nome>@data (nome comprido não pode estourar o
    varchar(120) e derrubar o lote)."""
    data = f"{pd.Timestamp(dia):%Y-%m-%d}"
    if anuncio:
        return f"{anuncio}@{data}"
    h = hashlib.sha1((campanha or '').encode('utf-8')).hexdigest()[:12]
    return f"camp:{h}@{data}"


def agregar_vendas(vendas):
    """[(loja, anuncio, sku, rec_sem, rec_base, qtd_ritmo, qtd_30, rec_30, margem_30
    [, pedidos_30 [, dias_base]])] -> (por_anuncio, por_anuncio_sku).
    dias_base = as DATAS com venda na base (lista) ou a contagem; o anúncio fica com
    o nº de dias DISTINTOS entre os SKUs (não a soma); None quando a linha não traz.
    Serve a MIN_DIAS_VENDA_BASE.
    por_anuncio[(loja, anuncio)]: R$ somados (R$ pode somar), SKUs, e
    unidades/margem por unidade SÓ quando o anúncio vendeu um SKU único.
    margem_30_tot e pedidos_30 servem à margem POR PEDIDO (Shopee): R$ ÷
    pedidos não soma unidade de produto nenhum. pedidos_30 vem contado por
    SKU, então um pedido com 2 SKUs do mesmo anúncio conta 2 (margem por
    pedido um pouco menor: o alarme erra para o lado de avisar)."""
    por_sku = {}
    an = {}
    for linha in vendas:
        loja, anuncio, sku, rs, rb, qr, q30, r30, m30 = linha[:9]
        ped30 = linha[9] if len(linha) > 9 else 0
        dias_base = linha[10] if len(linha) > 10 else None
        por_sku[(loja, anuncio, sku)] = {'qtd_ritmo': _f(qr), 'qtd_30': _f(q30),
                                         'rec_30': _f(r30)}
        a = an.setdefault((loja, anuncio), {'rec_sem': 0.0, 'rec_base': 0.0, 'rec_30': 0.0,
                                            'skus': set(), 'qtd_30': 0.0, 'margem_30': None,
                                            'margem_30_tot': None, 'pedidos_30': 0.0,
                                            'dias_base': None})
        a['pedidos_30'] += _f(ped30)
        if isinstance(dias_base, int):
            a['dias_base'] = max(a['dias_base'] or 0, dias_base)
        elif dias_base is not None:
            a.setdefault('_dias', set()).update(dias_base)
            a['dias_base'] = max(a['dias_base'] or 0, len(a['_dias']))
        if m30 is not None:
            a['margem_30_tot'] = (a['margem_30_tot'] or 0.0) + float(m30)
        a['rec_sem'] += _f(rs)
        a['rec_base'] += _f(rb)
        a['rec_30'] += _f(r30)
        if _f(q30) > 0 or _f(rs) > 0 or _f(rb) > 0:
            a['skus'].add(sku)
        if _f(q30) > 0:
            a['qtd_30'] += _f(q30)
            if m30 is not None:
                a['margem_30'] = (a['margem_30'] or 0.0) + float(m30)
    for a in an.values():
        a['sku_unico'] = len(a['skus']) == 1
        if not a['sku_unico']:
            a['qtd_30'], a['margem_30'] = None, None
    return an, por_sku


def _d(x):
    return f"{pd.Timestamp(x):%d/%m}"


def _periodo_semanas(j):
    return f"{_d(j['sem_ini'])}–{_d(j['fim'])} × {_d(j['base_ini'])}–{_d(j['base_fim'])}"


def _sinal(loja, tipo, anuncio, skus, numero, sugestao, em_jogo, urgente=False,
           familia='', regra='', objeto=None, medida=None, periodo='', cor='',
           informativo=False):
    """regra + loja + objeto = a chave do Ciente; medida = o número que diz se
    o sinal piorou depois do ciente (ver piorou()). cor = faixa da queda
    ('vermelho', 'laranja', 'amarelo' ou ''); informativo = não pede resposta
    (mostra a causa; fica na tela até o Ciente ou DIAS_ROAS_SUBIU dias)."""
    return {'loja': loja, 'tipo': tipo, 'anuncio': anuncio or '',
            'skus': tuple(sorted(skus or ())), 'numero': numero,
            'sugestao': sugestao, 'em_jogo': float(em_jogo or 0),
            'urgente': urgente, 'familia': familia, 'regra': regra,
            'objeto': objeto if objeto is not None else (anuncio or ''),
            'medida': None if medida is None else float(medida), 'voltou': '',
            'periodo': periodo, 'cor': cor, 'informativo': informativo}


def _rel(a):
    return a['rec_base'] >= RECEITA_MIN_RELEVANTE


def faixa_queda(sem, base_sem, tamanho=None):
    """Faixa da queda da semana contra a média semanal da base. 'vermelho' /
    'laranja' (anúncio de R$ RECEITA_SEM_FAIXA_ALTA/sem ou mais), '' (faixa do meio:
    só a régua de QUEDA_VENDA, sem cor) ou None (não é queda para o tamanho).
    tamanho = R$/sem da base que define a faixa (padrão: a própria base; as visitas
    usam a receita do anúncio)."""
    tamanho = base_sem if tamanho is None else tamanho
    if tamanho >= RECEITA_SEM_FAIXA_ALTA:
        if sem <= (1 - QUEDA_VERMELHO) * base_sem:
            return 'vermelho'
        if sem <= (1 - QUEDA_LARANJA) * base_sem:
            return 'laranja'
        return None
    return '' if sem < QUEDA_VENDA * base_sem else None


def venda_migrou(chave, por_anuncio, comp, base_sem):
    """A venda foi para outro anúncio da mesma peça/loja (outra cor, variação)?
    Verdade quando os irmãos (anúncios que dividem peça com ele na mesma loja)
    GANHARAM pelo menos MIGRACAO_MIN_GANHO do que ele perdeu. Irmão estável não
    prova migração (anúncio de R$ 2.000/sem que zera ao lado de irmão de R$ 20.000/sem
    estável continua queda). Sem irmão: falso."""
    loja, _anuncio = chave
    pecas = set()
    for sku in por_anuncio[chave]['skus']:
        pecas.update(p for p, _q in ep.pecas_do_sku(sku, comp))
    if not pecas:
        return False
    irmaos = []
    for (l, an), x in por_anuncio.items():
        if l != loja or (l, an) == chave:
            continue
        if any(p in pecas for sku in x['skus'] for p, _q in ep.pecas_do_sku(sku, comp)):
            irmaos.append(x)
    if not irmaos:
        return False
    perda = base_sem - por_anuncio[chave]['rec_sem']
    ganho = sum(x['rec_sem'] - x['rec_base'] / SEMANAS_BASE for x in irmaos)
    return perda > 0 and ganho >= MIGRACAO_MIN_GANHO * perda


def _txt_roas(v):
    return _dec(float(v)).removesuffix(',0')


def sinais_vendas(por_anuncio, j, performance=None, comp=None, roas_subiu=None,
                  visitas=None):
    """Alta e queda de venda por anúncio, semana × média semanal da base.
    performance: {(loja, anuncio): {'performance', 'proj_fat', 'meta_fat'}} (módulo
    Performance; só o anúncio com meta cadastrada entra, e só ele pode ficar
    amarelo). comp: composição de kits (família por peça). roas_subiu:
    {(loja, anuncio): (dia, antes, agora)} — a queda vira informativo. visitas:
    {(loja, anuncio): variação de visitas}, mostrada junto da venda."""
    out = []
    performance = performance or {}
    comp = comp or {}
    roas_subiu = roas_subiu or {}
    visitas = visitas or {}
    for chave, a in por_anuncio.items():
        loja, anuncio = chave
        if not _rel(a):
            continue
        if a.get('dias_base') is not None and a['dias_base'] < MIN_DIAS_VENDA_BASE:
            continue                    # venda em rajadas: a janela deslizante engana
        base_sem = a['rec_base'] / SEMANAS_BASE
        sem = a['rec_sem']
        periodo = f"{j['sem_ini']:%d/%m}–{j['fim']:%d/%m}"
        var = sem / base_sem - 1
        vis = f"; visitas {_pct(visitas[chave])}" if visitas.get(chave) is not None else ''
        cor = faixa_queda(sem, base_sem)
        if cor is not None and venda_migrou(chave, por_anuncio, comp, base_sem):
            cor = None                  # vendendo as outras cores/variações
        if cor is not None:
            rotulo = f"Queda {cor}" if cor else "Queda"
            txt = (f"{rotulo}: semana {periodo} {_brl(sem)} × média {_brl(base_sem)}/sem "
                   f"({_pct(var)}){vis}")
            sug = "Ver Full/estoque, preço, posição e se o ads foi mexido"
            info = False
            # a foto de config do dia D traz o que a gestora mudou em D-1: só explica a
            # queda a subida cuja foto é até o último dia da semana (rise depois da
            # semana não causou a queda dela)
            if chave in roas_subiu and pd.Timestamp(roas_subiu[chave][0]).date() <= j['fim']:
                dia, antes, agora = roas_subiu[chave]
                txt = (f"Venda {_pct(var)} (semana {periodo} {_brl(sem)} × média "
                       f"{_brl(base_sem)}/sem) depois que o ROAS objetivo subiu de "
                       f"{_txt_roas(antes)} para {_txt_roas(agora)} em "
                       f"{pd.Timestamp(dia):%d/%m}{vis}")
                sug = ("Informativo: a queda veio depois de subir o ROAS objetivo "
                       "(escolha da gestora). Acompanhar; não pede resposta")
                info = True
            out.append(_sinal(
                loja, 'VENDAS', anuncio, a['skus'], txt, sug, base_sem - sem,
                regra='vendas_queda', medida=var, periodo=_periodo_semanas(j),
                cor=cor, informativo=info))
            continue
        if sem > ALTA_VENDA * base_sem:
            out.append(_sinal(
                loja, 'VENDAS', anuncio, a['skus'],
                f"Alta: semana {periodo} {_brl(sem)} × média {_brl(base_sem)}/sem "
                f"({_pct(var)})",
                "Garantir Full para o novo ritmo; campanha não travar no orçamento",
                sem - base_sem, regra='vendas_alta', medida=var,
                periodo=_periodo_semanas(j)))
            continue
        p = performance.get(chave)
        if (base_sem >= RECEITA_SEM_FAIXA_ALTA and p and p.get('performance') is not None
                and p['performance'] < PERF_CORTE_AMARELO):
            falta = max(_f(p.get('meta_fat')) - _f(p.get('proj_fat')), 0.0)
            out.append(_sinal(
                loja, 'VENDAS', anuncio, a['skus'],
                f"Amarelo, fora do projetado: performance do mês {p['performance']:.0f}% "
                f"da meta (projeção {_brl(_f(p.get('proj_fat')))} × meta "
                f"{_brl(_f(p.get('meta_fat')))}); semana {periodo} {_brl(sem)} × média "
                f"{_brl(base_sem)}/sem ({_pct(var)}){vis}",
                "Ver o ritmo do mês contra a meta do anúncio (estoque, preço, ads)",
                falta, regra='vendas_queda', medida=var, periodo=_periodo_semanas(j),
                cor='amarelo'))
    return out


def _ponte_mapeada(ponte, mapa):
    """[(loja, anuncio, estoque_id, sku, em_full)] com o SKU corrigido
    (dim_sku_mapeamento, um salto, igual às vendas)."""
    return [(l, a, e, mapa.get(s, s) if s else s, bool(f)) for l, a, e, s, f in ponte]


def estoques(ponte):
    """{(loja, estoque_id): {'anuncios': set, 'skus': set, 'em_full': bool}}"""
    out = {}
    for loja, anuncio, eid, sku, em_full in ponte:
        e = out.setdefault((loja, eid), {'anuncios': set(), 'skus': set(), 'em_full': False})
        e['anuncios'].add(anuncio)
        if sku:
            e['skus'].add(sku)
        e['em_full'] |= em_full
    return out


def venda_do_estoque(loja, e, por_sku):
    """Venda de um estoque_id: cada anúncio dele × cada SKU dele (mesmo
    produto). Devolve qtd_ritmo, qtd_30, rec_30, venda/dia = max(ritmo ÷ 7,
    30d ÷ 30) e o anúncio que vende (o de maior venda em 30d, senão o primeiro).
    Usada aqui e na aba Full por loja (full_por_loja.py): a regra é uma só."""
    vend = {}
    for a in e['anuncios']:
        for s in e['skus']:
            v = por_sku.get((loja, a, s))
            if v:
                vend[a] = vend.get(a, {'qtd_ritmo': 0.0, 'qtd_30': 0.0, 'rec_30': 0.0})
                for k in vend[a]:
                    vend[a][k] += v[k]
    qtd_ritmo = sum(v['qtd_ritmo'] for v in vend.values())
    qtd_30 = sum(v['qtd_30'] for v in vend.values())
    rec_30 = sum(v['rec_30'] for v in vend.values())
    return {'qtd_ritmo': qtd_ritmo, 'qtd_30': qtd_30, 'rec_30': rec_30,
            'dia': max(qtd_ritmo / JANELA_RITMO_FULL, qtd_30 / JANELA_PISO_FULL),
            'anuncio': (max(vend, key=lambda a: vend[a]['qtd_30']) if vend
                        else sorted(e['anuncios'])[0])}


def sinais_full(foto, ponte, por_sku, ads_por_anuncio, j, mkt=MARKETPLACE):
    """Cobertura do Full POR estoque_id. foto: [(loja, eid, data, full, transf,
    recebidas[, galpao])]; ponte já mapeada. Mesma regra no ML e na Shopee:
    sem Full o anúncio ainda vende pelo galpão, mas muito menos; Full E galpão
    zerados = ruptura (para de vender)."""
    est = estoques(ponte)
    out = []
    for linha in foto:
        loja, eid, data, full, transf, recebidas = linha[:6]
        galpao = linha[6] if len(linha) > 6 else None
        e = est.get((loja, eid))
        if not e or not e['em_full']:
            continue
        v = venda_do_estoque(loja, e, por_sku)
        qtd_ritmo, qtd_30, rec_30, dia, anuncio = (v['qtd_ritmo'], v['qtd_30'], v['rec_30'],
                                                   v['dia'], v['anuncio'])
        ads_ontem = sum(_f(ads_por_anuncio.get((loja, a), {}).get('gasto_ontem'))
                        for a in e['anuncios'])
        full, transf, recebidas = int(full), int(transf), int(recebidas)
        galpao = None if galpao is None else int(galpao)
        txt_transf = f"; {transf} em transferência" if transf else ''
        if galpao is None:
            txt_galpao = ''
        elif galpao == 0:
            txt_galpao = "; galpão 0: quando o Full acabar, para de vender"
        else:
            txt_galpao = (f"; galpão {galpao} un. (sem Full vende muito menos: queda forte "
                          "esperada)")
        periodo = f"foto {_d(data)} · venda {_d(j['ritmo_ini'])}–{_d(j['fim'])}"
        if full == 0 and galpao == 0 and (dia > 0 or ads_ontem > 0):
            # Full E galpão zerados: para de vender
            out.append(_sinal(
                loja, 'FULL', anuncio, e['skus'],
                f"RUPTURA — Full e galpão zerados: vai parar de vender{txt_transf}"
                + (f" (ads ligado: gasto ontem {_brl(ads_ontem)})" if ads_ontem > 0 else ''),
                ("Pausar o ads até repor e repor o estoque já" if ads_ontem > 0
                 else "Repor o estoque já"),
                rec_30, urgente=True, regra='full_ruptura', objeto=anuncio, medida=rec_30,
                periodo=periodo))
        elif full == 0 and ads_ontem > 0:
            # galpão > 0 (ou desconhecido): ainda vende, então NÃO pausar
            out.append(_sinal(
                loja, 'FULL', anuncio, e['skus'],
                f"Full zerado com ads ligado (gasto ontem {_brl(ads_ontem)} = ads do anúncio, "
                f"todas as variações){txt_transf}{txt_galpao}",
                "Repor o Full já; o ads está pagando clique com conversão menor — avalie "
                "reduzir (não pausar: ainda vende pelo galpão)",
                max(rec_30, ads_ontem), urgente=True, regra='full_zerado_ads', objeto=eid,
                medida=ads_ontem, periodo=f"foto {_d(data)} · ads {_d(j['ontem'])}"))
        elif dia > 0:
            dias = (full + transf) / dia
            if dias < FULL_ATENCAO_DIAS:
                urg = dias < FULL_URGENTE_DIAS
                out.append(_sinal(
                    loja, 'FULL', anuncio, e['skus'],
                    f"{dias:.0f} dias de Full ({full} disp. + {transf} em transf. ÷ "
                    f"{_dec(dia)}/dia; 7d {_dec(qtd_ritmo / JANELA_RITMO_FULL)}/dia, "
                    f"30d {_dec(qtd_30 / JANELA_PISO_FULL)}/dia){txt_galpao}",
                    ("Repor o Full já: sem ele vai vender muito menos" if urg
                     else "Programar envio ao Full"),
                    rec_30, urgente=urg, regra='full_cobertura', objeto=eid, medida=full,
                    periodo=periodo))
        if recebidas > 0:
            out.append(_sinal(
                loja, 'FULL', anuncio, e['skus'],
                f"Envio entrou no Full em {pd.Timestamp(data):%d/%m}: +{recebidas} un. "
                f"(Full agora {full})",
                "Conferir se o ads/preço voltou ao normal", rec_30, regra='full_envio',
                objeto=f"{eid}@{pd.Timestamp(data):%Y-%m-%d}", medida=recebidas,
                periodo=f"foto {_d(data)}"))
    return out


def dias_com_estoque(estoque_semana, ponte, so_full=False):
    """{(loja, anuncio): nº de dias da semana com estoque}. Padrão: estoque
    TOTAL — dia com Full > 0 OU galpão > 0 (o anúncio vende pelos dois; galpão
    só como sim/não, nunca somado). so_full=True: só os dias com Full > 0 (para
    o texto). Anúncio fora do Full: só o galpão."""
    por_est = {}
    for loja, anuncio, eid, _sku, em_full in ponte:
        por_est.setdefault((loja, eid), []).append((anuncio, em_full))
    dias = {}
    for loja, eid, data, full, galpao in estoque_semana:
        for anuncio, em_full in por_est.get((loja, eid), ()):
            if so_full:
                tem = em_full and (full or 0) > 0
            elif em_full:
                tem = (full or 0) > 0 or (galpao or 0) > 0
            else:
                tem = (galpao or 0) > 0
            if tem:
                dias.setdefault((loja, anuncio), set()).add(data)
    return {k: len(v) for k, v in dias.items()}


def _roas(v, mkt):
    """ROAS objetivo 0 na Shopee = lance automático."""
    if mkt == SHOPEE and _f(v) == 0:
        return 'automático'
    return _dec(_f(v))


def sinais_ads(ads, config, por_anuncio, dias_estoque, j, com_estoque=True,
               mkt=MARKETPLACE, lojas_com_estoque=None, dias_full=None, em_full=None):
    """ads: {(loja, anuncio): dict}; config: linhas de SQL_CONFIG_MUDOU.
    com_estoque=False (a leitura do estoque da semana falhou) ou loja fora de
    lojas_com_estoque (sem estoque no banco, ex. Shopee hoje): a espiral não é
    julgada, porque sem estoque não dá para separar espiral de ruptura.
    em_full: {(loja, anuncio)} dos anúncios no Full; se o Full faltou em algum dia da
    semana a espiral não acende (a causa é a ruptura)."""
    out = []
    for loja, idc, camp, d_antes, d_agora, r0, r1, o0, o1, *resto in config:
        item_id = resto[0] if resto else None
        anuncio = item_id or anuncio_da_campanha(idc, camp)
        a = por_anuncio.get((loja, anuncio), {})
        partes = []
        if r0 != r1:
            partes.append(f"ROAS objetivo {_roas(r0, mkt)} → {_roas(r1, mkt)}")
        if o0 != o1:
            partes.append(f"orçamento {_brl(_f(o0))} → {_brl(_f(o1))}/dia")
        out.append(_sinal(
            loja, 'ADS', anuncio or camp, a.get('skus'),
            "Mudou ontem: " + '; '.join(partes) + f" (foto de {pd.Timestamp(d_antes):%d/%m} → hoje)",
            "Acompanhar venda e TACOS nos próximos 3 dias", a.get('rec_30', 0.0),
            regra='ads_config', objeto=objeto_campanha(anuncio, camp, d_agora),
            periodo=f"foto {_d(d_antes)} → {_d(d_agora)}", informativo=True))

    semana = 7
    for (loja, anuncio), d in ads.items():
        a = por_anuncio.get((loja, anuncio), {'rec_sem': 0.0, 'rec_base': 0.0,
                                               'rec_30': 0.0, 'skus': set(),
                                               'qtd_30': None, 'margem_30': None,
                                               'margem_30_tot': None, 'pedidos_30': 0.0,
                                               'sku_unico': False})
        # gasto com zero venda de ads há N dias
        if (int(d.get('dias_com_gasto') or 0) >= DIAS_GASTO_SEM_VENDA
                and _f(d.get('unid_recente')) == 0
                and _f(d.get('gasto_recente')) >= MIN_GASTO_SEM_VENDA):
            out.append(_sinal(
                loja, 'ADS', anuncio, a['skus'],
                f"{DIAS_GASTO_SEM_VENDA} dias com gasto e zero venda de ads "
                f"({_brl(_f(d.get('gasto_recente')))})",
                "Rever ROAS objetivo ou pausar a campanha", _f(d.get('gasto_recente')),
                regra='ads_sem_venda', medida=_f(d.get('gasto_recente')),
                periodo=f"{_d(j['recente_ini'])}–{_d(j['ontem'])}"))

        # custo por venda acima da margem: por UNIDADE no ML (só SKU único);
        # por PEDIDO na Shopee (a Shopee só informa pedidos de ads)
        unid, gasto, cliques = _f(d.get('unid_ads_30')), _f(d.get('gasto_30')), _f(d.get('cliques_30'))
        por_pedido = MARKETPLACES.get(mkt, {}).get('unidade_ads') == 'pedido'
        if por_pedido:
            base_ok = a.get('pedidos_30') and a.get('margem_30_tot') is not None
            margem_un = a['margem_30_tot'] / a['pedidos_30'] if base_ok else None
        else:
            base_ok = (a.get('sku_unico') and a.get('qtd_30')
                       and a.get('margem_30') is not None)
            margem_un = a['margem_30'] / a['qtd_30'] if base_ok else None
        if base_ok and unid >= MIN_UNID_ADS_CUSTO:
            custo_un = gasto / unid
            if custo_un > margem_un:
                cpc = gasto / cliques if cliques else None
                conv = unid / cliques if cliques else None
                if por_pedido:
                    txt = (f"Custo por PEDIDO de ads {_brl(custo_un)}"
                           + (f" (CPC {_brl(cpc)} ÷ conversão {conv * 100:.1f}% por clique)"
                              .replace('.', ',') if cpc is not None else '')
                           + f" × margem por PEDIDO {_brl(margem_un)} (30d). A Shopee "
                           "informa pedidos de ads, não unidades.")
                else:
                    txt = (f"Custo por venda de ads {_brl(custo_un)}/un"
                           + (f" (CPC {_brl(cpc)} ÷ conversão {conv * 100:.1f}%)".replace('.', ',')
                              if cpc is not None else '')
                           + f" × margem {_brl(margem_un)}/un (30d)")
                out.append(_sinal(loja, 'ADS', anuncio, a['skus'], txt,
                                  "Subir ROAS objetivo (cada venda de ads dá prejuízo)",
                                  (custo_un - margem_un) * unid, regra='ads_custo',
                                  medida=custo_un - margem_un,
                                  periodo=f"{_d(j['piso_ini'])}–{_d(j['fim'])}"))

        # espiral: gasto cortado E venda caindo — só com estoque a semana toda
        gasto_base_sem = _f(d.get('gasto_base')) / SEMANAS_BASE
        rec_base_sem = a['rec_base'] / SEMANAS_BASE
        if (com_estoque and (lojas_com_estoque is None or loja in lojas_com_estoque)
                and gasto_base_sem >= MIN_GASTO_BASE_ESPIRAL and _rel(a)
                and _f(d.get('gasto_sem')) < ESPIRAL_QUEDA_GASTO * gasto_base_sem
                and a['rec_sem'] < ESPIRAL_QUEDA_VENDA * rec_base_sem):
            tacos_sem = _f(d.get('gasto_sem')) / a['rec_sem'] if a['rec_sem'] else None
            tacos_base = gasto_base_sem / rec_base_sem if rec_base_sem else None
            dias = dias_estoque.get((loja, anuncio), 0)
            queda = rec_base_sem - a['rec_sem']
            if dias >= semana:
                if ((loja, anuncio) in (em_full or ())
                        and (dias_full or {}).get((loja, anuncio), 0) < semana):
                    continue            # Full faltou na semana: a causa é a ruptura, não o ads
                out.append(_sinal(
                    loja, 'ADS', anuncio, a['skus'],
                    f"Espiral: gasto de ads {_brl(_f(d.get('gasto_sem')))} × média "
                    f"{_brl(gasto_base_sem)}/sem e venda {_pct(a['rec_sem'] / rec_base_sem - 1)}"
                    + (f"; TACOS {tacos_sem * 100:.1f}% (era {tacos_base * 100:.1f}%)".replace('.', ',')
                       if tacos_sem is not None and tacos_base is not None else ''),
                    "Com estoque a semana toda: devolver o investimento aos poucos (+20–30%/ciclo)",
                    queda, regra='ads_espiral', medida=queda, periodo=_periodo_semanas(j)))
            else:
                com_full = (dias_full or {}).get((loja, anuncio))
                out.append(_sinal(
                    loja, 'FULL', anuncio, a['skus'],
                    f"Ruptura: estoque (Full ou galpão) em só {dias} de 7 dias da semana"
                    + (f", Full em {com_full}" if com_full is not None else '')
                    + f"; venda {_pct(a['rec_sem'] / rec_base_sem - 1)} e ads cortado — a "
                    "causa é estoque",
                    "Repor estoque antes de mexer no ads", queda, urgente=True,
                    regra='full_ruptura', objeto=anuncio, medida=queda,
                    periodo=_periodo_semanas(j)))
    return out


def familias(ponte, comp):
    """{(loja, anuncio): set(peças)} pela composição (kit → peças; o resto é
    ele mesmo)."""
    out = {}
    for loja, anuncio, _eid, sku, _f_ in ponte:
        if sku:
            out.setdefault((loja, anuncio), set()).update(p for p, _q in ep.pecas_do_sku(sku, comp))
    return out


def sinais_experiencia(saude, ponte, comp, por_anuncio):
    """saude: [(loja, anuncio, data, valor, texto, valor_ref, texto_ref)]."""
    fam = familias(ponte, comp)
    nota = {(l, a): (v, t, vr, tr) for l, a, _dt, v, t, vr, tr in saude}
    data_nota = {(l, a): dt for l, a, dt, _v, _t, _vr, _tr in saude}

    def periodo(k):
        dt = data_nota.get(k)
        return (f"nota {_d(pd.Timestamp(dt) - timedelta(days=DIAS_REF_EXPERIENCIA))} → {_d(dt)}"
                if dt is not None else '')

    def piorou(k):
        v, _t, vr, _tr = nota[k]
        return v is not None and vr is not None and float(v) < float(vr)

    # membros de cada família (mesma loja, mesma peça) que têm nota
    membros = {}
    for k in nota:
        for peca in fam.get(k, ()):
            membros.setdefault((k[0], peca), set()).add(k)

    def principal(loja, peca, ks):
        # o anúncio da própria peça; senão o de maior receita
        proprios = [k for k in ks if por_anuncio.get(k, {}).get('skus') == {peca}]
        cand = proprios or list(ks)
        return max(cand, key=lambda k: (por_anuncio.get(k, {}).get('rec_30', 0.0), k[1]))

    def texto_familia(loja, peca):
        ks = membros[(loja, peca)]
        if len(ks) < 2:
            return ''
        distintas = sorted({float(nota[k][0]) for k in ks if nota[k][0] is not None})
        p = principal(loja, peca, ks)
        v_p = nota[p][0]
        return (f"{peca}: {len(ks)} anúncios, notas {', '.join(f'{n:.0f}' for n in distintas)}"
                f" · principal {p[1]} em {'—' if v_p is None else f'{float(v_p):.0f}'}")

    out, cobertos = [], set()
    for (loja, peca), ks in sorted(membros.items(), key=lambda x: -len(x[1])):
        pioraram = sorted(k for k in ks if piorou(k) and k not in cobertos)
        if len(pioraram) >= MIN_ANUNCIOS_FAMILIA:
            cobertos |= set(pioraram)
            em_jogo = sum(por_anuncio.get(k, {}).get('rec_30', 0.0) for k in pioraram)
            de_para = '; '.join(f"{k[1]} {float(nota[k][2]):.0f}→{float(nota[k][0]):.0f}"
                                for k in pioraram)
            out.append(_sinal(
                loja, 'EXPERIÊNCIA', ', '.join(k[1] for k in pioraram), {peca},
                f"{len(pioraram)} anúncios da mesma peça pioraram em "
                f"{DIAS_REF_EXPERIENCIA} dias: {de_para}",
                "Ver o que muda entre os anúncios (kit, embalagem, reclamação, prazo)",
                em_jogo, familia=texto_familia(loja, peca), regra='exp_familia',
                objeto=f"peça:{peca}", medida=len(pioraram), periodo=periodo(pioraram[0])))
    for k in sorted(nota):
        if k in cobertos or not piorou(k):
            continue
        v, t, vr, tr = nota[k]
        a = por_anuncio.get(k, {})
        textos = [texto_familia(k[0], p) for p in sorted(fam.get(k, ()))
                  if (k[0], p) in membros]
        out.append(_sinal(
            k[0], 'EXPERIÊNCIA', k[1], a.get('skus') or set(),
            f"Experiência de compra {float(vr):.0f} ({tr or '—'}) → {float(v):.0f} ({t or '—'}) "
            f"em {DIAS_REF_EXPERIENCIA} dias",
            "Abrir o anúncio no ML e ver a ação principal sugerida",
            a.get('rec_30', 0.0), familia=' | '.join(x for x in textos if x),
            regra='exp_anuncio', medida=float(v), periodo=periodo(k)))
    return out


def sinais_visitas(visitas, por_anuncio, j):
    out = []
    for loja, anuncio, vs, vb in visitas:
        a = por_anuncio.get((loja, anuncio))
        if not a or not _rel(a):
            continue
        base_sem = _f(vb) / SEMANAS_BASE
        sem = _f(vs)
        if base_sem <= 0:
            continue
        cor = faixa_queda(sem, base_sem, a['rec_base'] / SEMANAS_BASE)
        if cor is not None:
            txt, sug, regra = ("Queda de visitas" + (f" {cor}" if cor else ''),
                               "Ver posição, preço, ads e se o anúncio foi pausado", 'visitas_queda')
        elif sem > ALTA_VENDA * base_sem:
            txt, sug, regra = ("Alta de visitas",
                               "Ver se a conversão acompanha (preço, estoque)", 'visitas_alta')
        else:
            continue
        out.append(_sinal(
            loja, 'VISITAS', anuncio, a['skus'],
            f"{txt}: semana {sem:.0f} × média {base_sem:.0f}/sem ({_pct(sem / base_sem - 1)})",
            sug, a['rec_base'] / SEMANAS_BASE, regra=regra, medida=sem / base_sem - 1,
            periodo=_periodo_semanas(j), cor=cor or ''))
    return out


def nota_das_novas(rating, aval, rating_ref, aval_ref):
    """(nota média só das avaliações novas da janela, nº de novas). O
    rating_star da Shopee é a média da VIDA do anúncio: tira-se a parte que já
    existia em D-30. None quando falta dado ou não houve avaliação nova."""
    if None in (rating, aval, rating_ref, aval_ref):
        return None, 0
    # rating 0 com avaliações > 0 (ou fora de 1..5) é dado inválido, não nota
    for r, c in ((rating, aval), (rating_ref, aval_ref)):
        if int(c) > 0 and not 1 <= float(r) <= 5:
            return None, 0
    novas = int(aval) - int(aval_ref)
    if novas <= 0:
        return None, max(novas, 0)
    return (float(rating) * int(aval) - float(rating_ref) * int(aval_ref)) / novas, novas


def sinais_views_shopee(views, por_anuncio, j):
    """views: [(loja, item, data, views_30d, rating, aval, views_ref, rating_ref,
    aval_ref)], ref = a foto de data − 30 (exata). Visualização de PÁGINA, não
    visitante: nunca comparar com a visita única do ML."""
    out = []
    for loja, item, data, v, r, c, v_ref, r_ref, c_ref in views:
        a = por_anuncio.get((loja, item))
        dt = pd.Timestamp(data)
        jan = JANELA_VIEWS_SHOPEE
        periodo = (f"{_d(dt - timedelta(days=jan - 1))}–{_d(dt)} × "
                   f"{_d(dt - timedelta(days=2 * jan - 1))}–{_d(dt - timedelta(days=jan))}")
        if a and _rel(a) and v_ref is not None and _f(v_ref) > 0 and v is not None:
            var = _f(v) / _f(v_ref) - 1
            regra = ('visitas_queda' if _f(v) < QUEDA_VENDA * _f(v_ref)
                     else 'visitas_alta' if _f(v) > ALTA_VENDA * _f(v_ref) else None)
            if regra:
                conv = (f"; conversão {a['pedidos_30'] / _f(v) * 100:.1f}% pedidos por "
                        "visualização".replace('.', ',') if _f(v) > 0 and a.get('pedidos_30')
                        else '')
                out.append(_sinal(
                    loja, 'VISITAS', item, a['skus'],
                    f"Visualizações de página (30d) {int(_f(v))} × {int(_f(v_ref))} nos 30 dias "
                    f"anteriores ({_pct(var)}){conv}",
                    ("Ver posição, preço, ads e se o anúncio foi pausado" if regra == 'visitas_queda'
                     else "Ver se a conversão acompanha (preço, estoque)"),
                    a['rec_30'], regra=regra, medida=var, periodo=periodo))
        nota, novas = nota_das_novas(r, c, r_ref, c_ref)
        if nota is not None and novas >= MIN_AVAL_NOVAS and nota <= _f(r_ref) - QUEDA_NOTA_SHOPEE:
            out.append(_sinal(
                loja, 'EXPERIÊNCIA', item, (a or {}).get('skus') or set(),
                f"Nota das {novas} avaliações novas em 30d: {_dec(nota)} × média anterior "
                f"{_dec(_f(r_ref))} (média da vida toda hoje {_dec(_f(r))}; conta avaliações "
                "com comentário: aproximação)",
                "Ler as avaliações novas no Seller Center (produto, embalagem, prazo)",
                (a or {}).get('rec_30', 0.0), regra='exp_anuncio', medida=nota,
                periodo=periodo))
    return out


def sinais_acoes(linhas, hoje):
    """Um sinal 'ads_acao' por ação que a responsável marcou ("vou executar") no
    plano do ciclo mais recente da loja. Chave do Ciente = 'acao:<id>'. Prazo
    vencido = urgente e vermelho. Não tem R$ em jogo (fica na seção própria da
    loja, fora das 10 vagas por R$). 'desde' = o dia em que o ciclo foi gravado
    (a entrega à gestora), não o histórico do job: o job não grava as ações de
    ciclos anteriores, e sem isto elas viravam "🆕 hoje" todo dia."""
    out = []
    for r in linhas or []:
        a = r if isinstance(r, dict) else dict(zip(ACAO_COLS, r))
        if not a['vai_executar']:
            continue
        prazo = pd.Timestamp(a['prazo']).date()
        vencido = hoje > prazo
        out.append({**_sinal(
            a['loja'], 'AÇÃO ADS', a['codigo_anuncio'] or '',
            (a['sku'],) if a['sku'] else (),
            f"{a['ciclo']} · {a['objeto']}: {a['acao']}",
            f"Esperado: {a['numero_esperado']}. Prazo {prazo:%d/%m}"
            + (" (vencido)" if vencido else "") + f". Dono: {a['dono']}.",
            0, urgente=vencido, regra='ads_acao', objeto=f"acao:{a['id']}",
            periodo=f"{pd.Timestamp(a['periodo_ini']):%d/%m}–{pd.Timestamp(a['periodo_fim']):%d/%m}",
            cor='vermelho' if vencido else ''),
            'desde': pd.Timestamp(a['gravado_em']).date()})
    return out


def com_acoes_do_plano(sinais, plano, hoje):
    """Troca as ações da leitura em memória (até TTL_LEITURA_S de idade) pelas
    do plano relido agora: ciclo atual + anteriores sem resposta, uma vez cada.
    Com as duas juntas, um ciclo gravado dentro da janela da memória fazia a
    mesma ação entrar duas vezes. Sem plano (erro na leitura ou etapa 2 ausente)
    ficam as da memória."""
    if plano is None:
        return sinais
    acoes, _resp, abertas = plano
    unicas = {a['id']: a for a in list(acoes) + list(abertas)}
    return ([x for x in sinais if x['regra'] != 'ads_acao']
            + sinais_acoes(list(unicas.values()), hoje))


def lojas_das_acoes(lojas, responsaveis, usuario, role, ve_todas):
    """(lojas em que o usuário VÊ as ações, lojas em que ele DECIDE e responde).
    Decide: a responsável da loja (dim_loja_responsavel_ads) ou ADMIN. Vê: quem
    decide e quem vê todas as lojas. A Larissa (GESTOR com as 14 lojas em
    dim_usuario_lojas) NÃO vê as ações da Shopee: lá a responsável é a Patricia."""
    decide = {l for l in lojas if role == 'ADMIN'
              or (usuario and responsaveis.get(l) == usuario)}
    ve = decide | ({l for l in lojas} if ve_todas else set())
    return ve, decide


def prazo_padrao(acao, hoje):
    """Prazo sugerido na caixinha: o "checar em" do analista; se já passou, hoje + 7."""
    c = pd.Timestamp(acao['checar_em']).date()
    return c if hoje <= c <= hoje + timedelta(days=PRAZO_ACAO_MAX) \
        else hoje + timedelta(days=PRAZO_ACAO_PADRAO)


def tabela_plano(acoes, nomes):
    return pd.DataFrame({
        'Anúncio': [a['codigo_anuncio'] or '' for a in acoes],
        'SKU': [a['sku'] or '' for a in acoes],
        'Produto': [a['nome_produto'] or nomes.get(a['sku'] or '', '') or a['objeto']
                    for a in acoes],
        'Ação': [a['acao'] for a in acoes],
        'Número esperado': [a['numero_esperado'] for a in acoes],
        'Checar em': [f"{pd.Timestamp(a['checar_em']):%d/%m}" for a in acoes],
        'Dono': [a['dono'] for a in acoes],
        'Situação': [(f"✔ marcada por {a['decidido_por']} em "
                      f"{pd.Timestamp(a['decidido_em']):%d/%m}, prazo "
                      f"{pd.Timestamp(a['prazo']):%d/%m}") if a['vai_executar'] else ''
                     for a in acoes],
    })


def gravar_decisoes(conn, itens, usuario, hoje, ids_permitidos):
    """A ÚNICA gravação da caixinha. itens = [(id_acao, prazo)]. Valida antes de
    tocar no banco (usuário, prazo hoje..hoje+60, ação de loja em que ele
    decide); grava numa transação só; ação já decidida fica como estava (o
    gatilho do banco confere a responsável de novo). Devolve quantas gravou."""
    erros = []
    if not (usuario or '').strip():
        erros.append("Usuário não identificado.")
    for id_acao, prazo in itens:
        if id_acao not in ids_permitidos:
            erros.append(f"Ação {id_acao}: sem permissão para decidir.")
        if prazo is None or prazo < hoje or prazo > hoje + timedelta(days=PRAZO_ACAO_MAX):
            erros.append(f"Ação {id_acao}: prazo entre hoje e {PRAZO_ACAO_MAX} dias.")
    if erros:
        raise ValueError(' '.join(erros))
    cur = conn.cursor()
    n = 0
    try:
        for id_acao, prazo in itens:
            cur.execute(SQL_DECIDIR_ACAO, {'id_acao': id_acao, 'prazo': prazo, 'usuario': usuario})
            n += cur.rowcount
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
    return n


def ads_por_anuncio(linhas):
    cols = ('gasto_sem', 'gasto_base', 'gasto_ontem', 'gasto_recente', 'dias_com_gasto',
            'unid_recente', 'gasto_30', 'unid_ads_30', 'cliques_30')
    return {(r[0], r[1]): dict(zip(cols, r[2:])) for r in linhas}


def _bloco(nome, erros, padrao, f, *args, **kw):
    """Roda uma parte da montagem; se quebrar, guarda o erro em `erros[nome]`
    e devolve `padrao`. Um bloco quebrado não derruba os outros (R3)."""
    try:
        return f(*args, **kw)
    except Exception as e:  # noqa: BLE001 — vira st.error do bloco na tela
        erros[nome] = e
        return padrao


def roas_que_subiu(linhas):
    """{(loja, anuncio): (dia, antes, agora)} da SQL_ROAS_SUBIU (a subida mais
    recente de cada anúncio)."""
    out = {}
    for loja, idc, camp, dia, antes, agora, item_id in linhas or []:
        anuncio = item_id or anuncio_da_campanha(idc, camp)
        if not anuncio:
            continue
        atual = out.get((loja, anuncio))
        if atual is None or pd.Timestamp(dia) > pd.Timestamp(atual[0]):
            out[(loja, anuncio)] = (dia, antes, agora)
    return out


def variacao_visitas(linhas):
    """{(loja, anuncio): semana ÷ média semanal da base − 1} das visitas do ML."""
    out = {}
    for loja, anuncio, vs, vb in linhas or []:
        base = _f(vb) / SEMANAS_BASE
        if base > 0:
            out[(loja, anuncio)] = _f(vs) / base - 1
    return out


def _performance_por_anuncio(performance, por_anuncio):
    """A performance do módulo Performance na chave do Sinais. ML/Amazon: o
    código do anúncio é o mesmo. Shopee: as metas vêm tanto por item_id quanto por
    SKU; a meta por SKU só vale para o anúncio que é o ÚNICO daquele SKU na loja
    (com dois anúncios do mesmo SKU a meta é da soma, não de um deles)."""
    if not performance:
        return {}
    por_sku = {}
    for (loja, anuncio), a in por_anuncio.items():
        for sku in a['skus']:
            por_sku.setdefault((loja, sku), set()).add(anuncio)
    out = {}
    for (loja, anuncio), a in por_anuncio.items():
        p = performance.get((loja, anuncio))
        if p is None and len(a['skus']) == 1:
            sku = next(iter(a['skus']))
            if por_sku.get((loja, sku)) == {anuncio}:
                p = performance.get((loja, sku))
        if p is not None:
            out[(loja, anuncio)] = p
    return out


def ler_performance(engine, hoje, lojas, mkt=MARKETPLACE):
    """{(loja, codigo_anuncio): {'performance', 'proj_fat', 'meta_fat'}} do módulo
    Performance (construir_tabela_performance), só dos anúncios com meta em
    dim_metas_anuncio. A conta é a do módulo; aqui só se fixa o DIA: realizado até D-1
    (DIAS_ATRASO_API), nunca "hoje". Mês com menos de MIN_DIAS_MES_PROJECAO dias
    fechados não projeta (projetar 2 dias é ruído)."""
    import calendar
    import performance_utils as pu
    fim = janelas(hoje)['fim']
    out = {}
    if fim.day < MIN_DIAS_MES_PROJECAO and fim.month == hoje.month:
        return out
    ano_mes = fim.strftime('%Y-%m')
    dias_mes = calendar.monthrange(fim.year, fim.month)[1]
    for loja in lojas:
        meta = pu.buscar_meta_loja_vigente(engine, loja, ano_mes)
        modelo = (meta or {}).get('modelo_projecao') or 'Linear'
        df = pu.construir_tabela_performance(
            engine, loja, mkt, ano_mes, modelo, dias_vendas_override=fim.day,
            dias_mes_override=dias_mes, data_fim=fim)
        if df is None or df.empty:
            continue
        for r in df.itertuples():
            if r.performance is not None and not pd.isna(r.performance) and r.meta_qtd > 0:
                out[(loja, r.codigo_anuncio)] = {'performance': float(r.performance),
                                                 'proj_fat': float(r.proj_fat),
                                                 'meta_fat': float(r.meta_fat)}
    return out


def montar_sinais(dados, hoje, mkt=MARKETPLACE):
    """(sinais, erros_por_bloco), a partir do que ler_tudo leu. Fonte que não
    veio (erro de leitura) só deixa de gerar os seus sinais; bloco que quebra
    na conta aparece em erros_por_bloco e os outros seguem."""
    j = janelas(hoje)
    erros = {}
    mapa = dados.get('mapa') or {}
    comp = _bloco('experiencia', erros, {}, ep.agrupar_composicao,
                  dados.get('composicao') or [])
    por_anuncio, por_sku = _bloco('vendas', erros, ({}, {}), agregar_vendas,
                                  dados.get('vendas') or [])
    ponte = _bloco('full', erros, [], _ponte_mapeada, dados.get('ponte') or [], mapa)
    ads = _bloco('ads', erros, {}, ads_por_anuncio, dados.get('ads') or [])

    sinais = []
    if 'vendas' in dados and 'vendas' not in erros:
        sinais += _bloco('vendas', erros, [], sinais_vendas, por_anuncio, j,
                         performance=_performance_por_anuncio(dados.get('performance'), por_anuncio),
                         comp=comp, roas_subiu=roas_que_subiu(dados.get('roas_subiu')),
                         visitas=(None if mkt == SHOPEE
                                  else variacao_visitas(dados.get('visitas'))))
    if 'foto' in dados and 'ponte' in dados and 'vendas' in dados and 'full' not in erros:
        sinais += _bloco('full', erros, [], sinais_full, dados['foto'], ponte, por_sku, ads, j,
                         mkt)
    if ('ads' in dados or 'config' in dados) and 'ads' not in erros:
        dias_est = _bloco('ads', erros, {}, dias_com_estoque,
                          dados.get('estoque_semana') or [], ponte)
        dias_full = _bloco('ads', erros, {}, dias_com_estoque,
                           dados.get('estoque_semana') or [], ponte, True)
        sinais += _bloco('ads', erros, [], sinais_ads, ads, dados.get('config') or [],
                         por_anuncio, dias_est, j,
                         com_estoque='estoque_semana' in dados and 'ponte' in dados,
                         mkt=mkt, lojas_com_estoque={r[0] for r in dados.get('foto') or []},
                         dias_full=dias_full,
                         em_full={(l, a) for l, a, _e, _s, f in ponte if f})
    if 'experiencia' in dados and 'experiencia' not in erros:
        sinais += _bloco('experiencia', erros, [], sinais_experiencia,
                         dados['experiencia'], ponte, comp, por_anuncio)
    if dados.get('visitas'):
        if mkt == SHOPEE:
            sinais += _bloco('visitas', erros, [], sinais_views_shopee, dados['visitas'],
                             por_anuncio, j)
        else:
            sinais += _bloco('visitas', erros, [], sinais_visitas, dados['visitas'],
                             por_anuncio, j)

    sinais = unir_rupturas(sinais)

    # Queda que veio depois de subir o ROAS objetivo é informativo (escolha da
    # gestora): a espiral do mesmo anúncio não acende.
    por_roas = {(s['loja'], s['anuncio']) for s in sinais
                if s['regra'] == 'vendas_queda' and s['informativo']}
    sinais = [s for s in sinais
              if not (s['regra'] == 'ads_espiral' and (s['loja'], s['anuncio']) in por_roas)]

    # Espiral/ruptura explicam a queda: o sinal genérico de VENDAS do mesmo
    # anúncio sai, para não ocupar duas linhas das 10.
    explicados = {(s['loja'], s['anuncio']) for s in sinais
                  if s['regra'] in ('ads_espiral', 'full_ruptura')}
    sinais = [s for s in sinais
              if not (s['regra'] == 'vendas_queda'
                      and (s['loja'], s['anuncio']) in explicados)]
    if dados.get('acoes'):
        sinais += _bloco('acoes', erros, [], sinais_acoes, dados['acoes'], hoje)
    return sinais, erros


def unir_rupturas(sinais):
    """Uma linha de RUPTURA por anúncio (objeto = anúncio nas duas origens).
    A da foto de hoje (Full e galpão zerados) vem primeiro; variações do mesmo
    anúncio somam o R$ em jogo; a ruptura da semana entra no texto. A medida
    (base da piora do Ciente) passa a ser o R$ em jogo da linha unida."""
    grupos, ordem = {}, []
    for x in sinais:
        if x['regra'] != 'full_ruptura':
            ordem.append(x)
            continue
        chave = (x['loja'], x['objeto'])
        if chave not in grupos:
            grupos[chave] = []
            ordem.append(chave)
        grupos[chave].append(x)
    out = []
    for item in ordem:
        if isinstance(item, dict):
            out.append(item)
            continue
        g = grupos[item]
        if len(g) == 1:
            out.append(g[0])
            continue
        hoje = [x for x in g if x['numero'].startswith('RUPTURA')]
        semana = [x for x in g if not x['numero'].startswith('RUPTURA')]
        base = dict(hoje[0] if hoje else semana[0])
        em_jogo = sum(x['em_jogo'] for x in hoje) if hoje else 0.0
        em_jogo = max([em_jogo] + [x['em_jogo'] for x in semana])
        skus = set()
        for x in g:
            skus |= set(x['skus'])
        txt = base['numero']
        if len(hoje) > 1:
            txt += f" (+{len(hoje) - 1} variação(ões) do anúncio)"
        if hoje and semana:
            txt += "; na semana: " + semana[0]['numero'].split(': ', 1)[-1]
        base.update({'numero': txt, 'em_jogo': em_jogo, 'medida': em_jogo,
                     'skus': tuple(sorted(skus)), 'urgente': True})
        out.append(base)
    return out


def piorou(regra, agora, antes):
    """O sinal silenciado piorou desde o ciente? (medida de hoje × medida no
    ciente). Alta, envio que entrou e mudança de ROAS/orçamento nunca
    "pioram": só voltam pela data."""
    if agora is None or antes is None:
        return False
    agora, antes = float(agora), float(antes)
    if regra == 'full_cobertura':                       # un. no Full: zerou
        return antes > 0 and agora <= 0
    if regra in ('full_zerado_ads', 'ads_sem_venda'):   # gasto de ads
        return agora > antes and agora >= PIORA_FATOR_GASTO * antes
    if regra in ('full_ruptura', 'ads_espiral', 'ads_custo', 'full_parado'):  # R$
        return agora > antes and agora >= PIORA_FATOR_RS * antes
    if regra in ('vendas_queda', 'visitas_queda'):      # variação (−0,55 = −55%)
        return agora <= antes - PIORA_QUEDA_PP or (agora <= -1.0 < antes)
    if regra == 'exp_anuncio':                          # nota
        # CALIBRAR ([MESTRE ANÁLISES], auditor 05/10): hoje QUALQUER queda de
        # nota reativa (75 -> 65 já volta). Pode virar "caiu de faixa".
        return agora < antes
    if regra == 'exp_familia':                          # nº de anúncios piorados
        return agora > antes
    return False


def texto_medida(regra, v):
    if v is None:
        return '—'
    v = float(v)
    if regra == 'full_cobertura':
        return f"{int(v)} un. no Full"
    if regra in ('vendas_queda', 'visitas_queda', 'vendas_alta', 'visitas_alta'):
        return _pct(v)
    if regra == 'exp_anuncio':
        return f"nota {v:.0f}"
    if regra == 'exp_familia':
        return f"{int(v)} anúncios"
    if regra == 'full_envio':
        return f"{int(v)} un."
    return _brl(v)


CIENTE_COLS = ('id', 'loja', 'regra', 'objeto', 'motivo', 'nota', 'silenciar_ate',
               'medida_no_ciente', 'texto_no_ciente', 'criado_por', 'criado_em')


def aplicar_cientes(sinais, cientes, hoje):
    """(ativos, silenciados). Sinal com ciente aberto e dentro da data sai dos
    ativos; volta com selo quando a data passou ou quando piorou."""
    por_chave = {}
    for linha in cientes or []:
        c = dict(zip(CIENTE_COLS, linha))
        por_chave[(c['loja'], c['regra'], c['objeto'])] = c
    ativos, silenciados = [], []
    for s in sinais:
        c = por_chave.get((s['loja'], s['regra'], s['objeto']))
        if c is None:
            ativos.append(s)
            continue
        ate = pd.Timestamp(c['silenciar_ate']).date()
        quando = f"{pd.Timestamp(c['criado_em']):%d/%m}"
        if s['regra'] == 'ads_acao' and c['motivo'] in MOTIVOS_ENCERRAM_ACAO:
            silenciados.append({**s, 'ciente': c})   # respondida: não volta pela data
        elif piorou(s['regra'], s['medida'], c['medida_no_ciente']):
            ativos.append({**s, 'ciente_voltou': c['id'], 'voltou': (
                f"🔁 piorou: {texto_medida(s['regra'], c['medida_no_ciente'])} → "
                f"{texto_medida(s['regra'], s['medida'])} (ciente de {quando}, "
                f"{MOTIVOS.get(c['motivo'], c['motivo'])})")})
        elif ate < hoje:
            selo = ''
            if (hoje - ate).days <= DIAS_SELO_VENCIDO:
                selo = (f"🔁 silêncio venceu em {ate:%d/%m} "
                        f"({MOTIVOS.get(c['motivo'], c['motivo'])})")
            ativos.append({**s, 'voltou': selo})
        else:
            silenciados.append({**s, 'ciente': c})
    return ativos, silenciados


def validar_ciente(motivo, nota, ate, hoje, regra=None):
    erros = []
    if motivo not in MOTIVOS:
        erros.append("Escolha o motivo.")
    elif motivo in MOTIVOS_SO_ACAO and regra != 'ads_acao':
        erros.append(f'"{MOTIVOS[motivo]}" vale só para {REGRAS["ads_acao"]}.')
    if motivo == 'outro' and not (nota or '').strip():
        erros.append('Motivo "Outro" pede uma nota.')
    if ate is None or ate < hoje:
        erros.append("A data de silêncio não pode ser no passado.")
    elif ate > hoje + timedelta(days=DIAS_SILENCIO_MAX):
        erros.append(f"Silêncio de no máximo {DIAS_SILENCIO_MAX} dias.")
    return erros


def gravar_cientes(conn, itens, usuario, hoje, lojas_permitidas, mkt=MARKETPLACE,
                   lojas_acao=()):
    """A ÚNICA gravação de ciente (formulário da tela e Excel). Ciente de ação da
    análise de ads ('ads_acao') só nas lojas_acao (a responsável da loja ou ADMIN).
    itens = [(sinal, motivo, nota, ate)]: cada um com o seu motivo/nota/data.
    Valida tudo antes de tocar no banco; grava numa transação só (ciente
    aberto na mesma chave é encerrado como 'substituido'). Medida e texto vêm
    do SINAL (cálculo de hoje), nunca de quem chama. Devolve quantos gravou."""
    erros = []
    if not (usuario or '').strip():
        erros.append("Usuário não identificado.")
    for s, motivo, nota, ate in itens:
        for e in validar_ciente(motivo, nota, ate, hoje, s['regra']):
            erros.append(f"{s['loja']} · {s['objeto']}: {e}")
        if len(s['objeto']) > 120:
            erros.append(f"Chave do sinal longa demais: {s['objeto'][:40]}…")
    if erros:
        raise ValueError(' '.join(erros))
    fora = sorted({s['loja'] for s, *_r in itens if s['loja'] not in lojas_permitidas})
    if fora:
        raise PermissionError(f"Sem permissão nas lojas: {', '.join(fora)}")
    fora = sorted({s['loja'] for s, *_r in itens
                   if s['regra'] == 'ads_acao' and s['loja'] not in lojas_acao})
    if fora:
        raise PermissionError("Ação da análise de ads: só a responsável da loja responde "
                              f"({', '.join(fora)})")
    cur = conn.cursor()
    try:
        for s, motivo, nota, ate in itens:
            p = {'marketplace': mkt, 'loja': s['loja'], 'regra': s['regra'],
                 'objeto': s['objeto'], 'motivo': motivo,
                 'nota': (nota or '').strip() or None, 'silenciar_ate': ate,
                 'medida': s['medida'], 'texto': s['numero'], 'usuario': usuario}
            cur.execute(SQL_FECHAR_ABERTO, p)
            cur.execute(SQL_INSERIR_CIENTE, p)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
    return len(itens)


# ============================================================
# EXCEL DE IDA E VOLTA (v1.2)
# ============================================================

COLUNAS_EXCEL = ('Loja', 'Regra', 'Objeto', 'Tipo', 'O que é', 'SKU', 'Produto', 'Anúncio',
                 'O que disparou', 'Período', 'Aparece desde', 'R$ em jogo',
                 'Status', 'Motivo', 'Nota', 'Silenciar até')
EDITAVEIS_EXCEL = ('Status', 'Motivo', 'Nota', 'Silenciar até')
OBRIGATORIAS_EXCEL = ('Loja', 'Regra', 'Objeto') + EDITAVEIS_EXCEL


def excel_sinais(sinais, nomes, hoje, mkt=MARKETPLACE):
    """xlsx com os sinais: a chave (Loja, Regra, Objeto) e os dados do sinal
    travados; Status/Motivo/Nota/Silenciar até livres, com lista suspensa."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Protection
    from openpyxl.utils import get_column_letter
    from openpyxl.worksheet.datavalidation import DataValidation

    wb = Workbook()
    ws = wb.active
    ws.title = 'Sinais'
    ws.append(list(COLUNAS_EXCEL))
    for sn in sinais:
        produto = ' / '.join(nomes.get(x) or '(sem cadastro)' for x in sn['skus'])
        ws.append([sn['loja'], sn['regra'], sn['objeto'], sn['tipo'],
                   REGRAS.get(sn['regra'], sn['regra'])
                   + (' (informativo)' if sn.get('informativo') else ''),
                   ', '.join(sn['skus']), produto,
                   sn['anuncio'], sn['numero'], sn.get('periodo', ''),
                   sn.get('desde_txt', '—'), round(sn['em_jogo'], 2), None, None, None, None])
    ultima = max(len(sinais) + 1, 2)
    col = {c: get_column_letter(i + 1) for i, c in enumerate(COLUNAS_EXCEL)}
    dv_status = DataValidation(type='list', formula1='"Ciente"', allow_blank=True)
    # "Feito" só aparece na lista das linhas de ação da análise de ads (auditor R2)
    dv_motivo = DataValidation(
        type='list', formula1='"' + ','.join(MOTIVOS[m] for m in motivos_para(['x'])) + '"',
        allow_blank=True)
    dv_motivo_acao = DataValidation(
        type='list', formula1='"' + ','.join(MOTIVOS[m] for m in motivos_para(['ads_acao'])) + '"',
        allow_blank=True)
    ws.add_data_validation(dv_status)
    ws.add_data_validation(dv_motivo)
    ws.add_data_validation(dv_motivo_acao)
    dv_status.add(f"{col['Status']}2:{col['Status']}{ultima}")
    for r, sn in enumerate(sinais, start=2):
        (dv_motivo_acao if sn['regra'] == 'ads_acao' else dv_motivo).add(f"{col['Motivo']}{r}")
    if not sinais:
        dv_motivo.add(f"{col['Motivo']}2")
    livre = PatternFill('solid', fgColor='FFF2CC')
    for nome in EDITAVEIS_EXCEL:
        for r in range(2, ultima + 1):
            c = ws[f"{col[nome]}{r}"]
            c.protection = Protection(locked=False)
            c.fill = livre
            if nome == 'Silenciar até':
                c.number_format = 'DD/MM/YYYY'
    for r in range(2, ultima + 1):
        ws[f"{col['R$ em jogo']}{r}"].number_format = '#,##0.00'
    for c in ws[1]:
        c.font = Font(bold=True)
    larguras = {'Loja': 12, 'Regra': 16, 'Objeto': 22, 'Tipo': 12, 'O que é': 22, 'SKU': 16,
                'Produto': 30, 'Anúncio': 16, 'O que disparou': 60, 'Período': 24,
                'Aparece desde': 22,
                'R$ em jogo': 12, 'Status': 10, 'Motivo': 22, 'Nota': 30, 'Silenciar até': 14}
    for nome, w in larguras.items():
        ws.column_dimensions[col[nome]].width = w
    ws.freeze_panes = 'A2'
    ws.protection.sheet = True
    ws.protection.formatColumns = False
    ws.protection.autoFilter = False
    ws.auto_filter.ref = f"A1:{col['Silenciar até']}{ultima}"

    ins = wb.create_sheet('Instruções')
    for linha in (
            [f"Sinais do Dia — {MARKETPLACES.get(mkt, {}).get('aba', mkt)} — gerado em "
             f"{hoje:%d/%m/%Y}"], [],
            ["Preencha só as colunas amarelas (Status, Motivo, Nota, Silenciar até)."],
            ['Status: "Ciente" para responder ao sinal; vazio = linha ignorada.'],
            ["Motivo: " + ' / '.join(MOTIVOS.values()) + '. "Outro" pede Nota. "Feito" só '
             'nas linhas de ' + REGRAS['ads_acao'] + '.'],
            [f"Silenciar até: dd/mm/aaaa, de hoje até {DIAS_SILENCIO_MAX} dias; vazio = "
             f"{DIAS_SILENCIO_PADRAO} dias."],
            ["Não mude Loja, Regra e Objeto: são a chave do sinal."],
            ["Ao subir, a tela mostra uma PRÉVIA e grava só as linhas ok. Sinal que não "
             "existe mais hoje é recusado."]):
        ins.append(linha)
    ins.column_dimensions['A'].width = 100
    bio = io.BytesIO()
    wb.save(bio)
    return bio.getvalue()


def ler_excel(conteudo):
    """[{coluna: valor, '_linha': n}] das linhas não vazias da aba Sinais.
    Recusa arquivo acima de EXCEL_MAX_BYTES e lê no máximo EXCEL_MAX_LINHAS."""
    if len(conteudo) > EXCEL_MAX_BYTES:
        raise ValueError(f"arquivo de {len(conteudo) / 1024 / 1024:.1f} MB; o limite é "
                         f"{EXCEL_MAX_BYTES // 1024 // 1024} MB (use o Excel baixado aqui).")
    from openpyxl import load_workbook
    wb = load_workbook(io.BytesIO(conteudo), data_only=True, read_only=True)
    ws = wb['Sinais'] if 'Sinais' in wb.sheetnames else wb.active
    linhas = []
    for r in ws.iter_rows(values_only=True):
        linhas.append(r)
        if len(linhas) > EXCEL_MAX_LINHAS + 1:
            raise ValueError(f"mais de {EXCEL_MAX_LINHAS} linhas; suba no máximo "
                             f"{EXCEL_MAX_LINHAS} (o Excel baixado aqui tem bem menos).")
    if not linhas:
        raise ValueError("Planilha vazia.")
    cab = [str(c).strip() if c is not None else '' for c in linhas[0]]
    faltam = [c for c in OBRIGATORIAS_EXCEL if c not in cab]
    if faltam:
        raise ValueError("Faltam as colunas: " + ', '.join(faltam))
    out = []
    for n, r in enumerate(linhas[1:], start=2):
        if all(v is None or str(v).strip() == '' for v in r):
            continue
        d = dict(zip(cab, r))
        d['_linha'] = n
        out.append(d)
    return out


def _motivo_excel(v):
    t = str(v or '').strip().lower()
    for cod, rot in MOTIVOS.items():
        if t in (cod, rot.lower()):
            return cod
    return None


def _data_excel(v, hoje):
    if v is None or str(v).strip() == '':
        return hoje + timedelta(days=DIAS_SILENCIO_PADRAO)
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    t = str(v).strip()
    for fmt in ('%d/%m/%Y', '%Y-%m-%d', '%d/%m/%y'):
        try:
            return datetime.strptime(t, fmt).date()
        except ValueError:
            pass
    raise ValueError(t)


def previa_excel(linhas, sinais_hoje, lojas_permitidas, hoje):
    """(itens para gravar_cientes, DataFrame da prévia). Só linhas com Status.
    O sinal (medida, texto) vem de `sinais_hoje`, nunca do arquivo."""
    por_chave = {(x['loja'], x['regra'], x['objeto']): x for x in sinais_hoje}
    itens, previa, vistas = [], [], {}
    for d in linhas:
        loja, regra, objeto = (str(d.get(k) or '').strip() for k in ('Loja', 'Regra', 'Objeto'))
        status = str(d.get('Status') or '').strip()
        if not status:
            continue
        base = {'Linha': d['_linha'], 'Loja': loja, 'Regra': REGRAS.get(regra, regra),
                'Objeto': objeto, 'Motivo': '', 'Até': ''}

        def recusa(motivo_recusa):
            previa.append({**base, 'Resultado': '❌ ' + motivo_recusa})

        if status.lower() != 'ciente':
            recusa('Status deve ser "Ciente" (ou vazio para ignorar a linha)')
            continue
        if loja not in lojas_permitidas:
            recusa('loja fora do seu perfil')
            continue
        chave = (loja, regra, objeto)
        if chave in vistas:
            recusa(f'sinal repetido no arquivo (já na linha {vistas[chave]})')
            continue
        vistas[chave] = d['_linha']
        sinal = por_chave.get(chave)
        if sinal is None:
            recusa('o sinal não existe mais hoje')
            continue
        motivo = _motivo_excel(d.get('Motivo'))
        try:
            ate = _data_excel(d.get('Silenciar até'), hoje)
        except ValueError:
            recusa('"Silenciar até" ilegível (use dd/mm/aaaa)')
            continue
        nota = str(d.get('Nota') or '').strip()
        erros = validar_ciente(motivo, nota, ate, hoje, regra)
        if erros:
            recusa(' '.join(erros))
            continue
        itens.append((sinal, motivo, nota, ate))
        previa.append({**base, 'Motivo': MOTIVOS[motivo], 'Até': f"{ate:%d/%m/%Y}",
                       'Resultado': '✅ ok'})
    return itens, pd.DataFrame(previa, columns=['Linha', 'Loja', 'Regra', 'Objeto', 'Motivo',
                                                'Até', 'Resultado'])


def reativar_ciente(conn, id_ciente, usuario, lojas_permitidas, mkt=MARKETPLACE):
    """Encerra um ciente ('reativado'): o sinal volta a aparecer. Só nas lojas
    do usuário. Devolve quantas linhas mudou (0 ou 1)."""
    if not (usuario or '').strip():
        raise ValueError("Usuário não identificado.")
    cur = conn.cursor()
    try:
        cur.execute(SQL_REATIVAR, {'id': id_ciente, 'usuario': usuario,
                                   'marketplace': mkt,
                                   'lojas': list(lojas_permitidas)})
        n = cur.rowcount
        conn.commit()
        return n
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()


def pode_dar_ciente():
    from permissoes import get_nivel_acesso
    return get_nivel_acesso('sinais') in ('completo', 'parcial')


def filtrar_sinais(sinais, texto, nomes):
    """Filtro por texto (A3): fica o sinal cujo SKU, nome do produto, anúncio,
    texto ou sugestão contém TODAS as palavras digitadas (sem diferenciar
    maiúscula). Texto vazio = tudo."""
    palavras = (texto or '').lower().split()
    if not palavras:
        return list(sinais)

    def alvo(s):
        partes = list(s['skus']) + [nomes.get(x) or '' for x in s['skus']]
        partes += [s['anuncio'], s['numero'], s['sugestao'], s.get('familia') or '']
        return ' '.join(partes).lower()
    return [s for s in sinais if all(p in alvo(s) for p in palavras)]


def sinais_da_loja(sinais, loja, limite=MAX_SINAIS_POR_LOJA):
    """(os `limite` primeiros por R$ em jogo, o resto). Urgente desempata."""
    da_loja = sorted((s for s in sinais if s['loja'] == loja),
                     key=lambda s: (-s['em_jogo'], not s['urgente'], s['tipo'], s['anuncio']))
    return da_loja[:limite], da_loja[limite:]


def resumo_lojas(linhas_resumo, metas, lojas, hoje):
    j = janelas(hoje)
    por = {r[0]: r for r in linhas_resumo}
    meta, meta_mes = {}, {}
    for linha in metas:                       # (loja, meta[, mês de origem]) — C60
        meta[linha[0]] = _f(linha[1])
        meta_mes[linha[0]] = linha[2] if len(linha) > 2 else None
    import calendar
    dias_mes = calendar.monthrange(j['ontem'].year, j['ontem'].month)[1]
    out = {}
    for loja in lojas:
        _l, ontem, mesmo_dia, mes = por.get(loja, (loja, None, None, None))
        media = _f(mesmo_dia) / SEMANAS_BASE
        m = meta.get(loja)
        out[loja] = {
            'ontem': _f(ontem),
            'media_mesmo_dia': media,
            'var_ontem': (_f(ontem) / media - 1) if media > 0 else None,
            'mes': _f(mes),
            'meta': m if m else None,
            'meta_mes': meta_mes.get(loja) if m else None,
            'pct_meta': (_f(mes) / m) if m else None,
            'esperado_linear': (m * j['ontem'].day / dias_mes) if m else None,
        }
    return out


def lojas_carga_pendente(linhas_frescor, lojas, hoje):
    """Lojas cuja carga de vendas de HOJE ainda não entrou (a última gravação
    de venda é de antes de hoje): o D-1 delas pode estar incompleto. A
    data_processamento é regravada a cada carga, então diz SE a carga do dia
    rodou (não serve para medir quanto a venda atrasa). Loja sem venda nenhuma
    nos últimos dias não conta como pendente."""
    ult = {l: u for f, l, u in linhas_frescor if f == 'Vendas'}
    return {l for l in lojas
            if ult.get(l) is not None and pd.Timestamp(ult[l]).date() < hoje}


def lojas_upload_atrasado(linhas_frescor, lojas, hoje):
    """{loja: última data de venda} das lojas SÓ de upload (sem venda pela API
    no período) cuja última venda é de antes de ontem. Até UPLOAD_MAX_DIAS a
    loja é comparada com janelas até essa data (reler_vendas_upload); acima,
    as regras de venda são suspensas."""
    api = {l for f, l, u in linhas_frescor if f == 'Vendas' and u is not None}
    ult = {l: pd.Timestamp(u).date() for f, l, u in linhas_frescor
           if f == 'Último dia de venda (upload)' and u is not None}
    ontem = hoje - timedelta(days=1)
    return {l: ult[l] for l in lojas if l not in api and l in ult and ult[l] < ontem}


def upload_suspenso(ultimo, hoje):
    """Último upload com mais de UPLOAD_MAX_DIAS dias de atraso (contra ontem)."""
    return (hoje - timedelta(days=1) - ultimo).days > UPLOAD_MAX_DIAS


def reler_vendas_upload(conn, dados, sinais, hoje, lojas, mkt):
    """Para cada loja só de upload atrasada (até UPLOAD_MAX_DIAS): troca os
    sinais de VENDA dela pelos calculados com janelas que terminam no último
    dia com upload. Devolve (sinais, {loja: último dia})."""
    ate = {}
    for loja, ultimo in lojas_upload_atrasado(dados.get('frescor') or [], lojas, hoje).items():
        if upload_suspenso(ultimo, hoje):
            continue
        hoje_l = ultimo + timedelta(days=1)
        vendas = _ler(conn, fontes(mkt)['vendas'], params(hoje_l, [loja], mkt))
        por_an, _ = agregar_vendas(vendas)
        novos = sinais_vendas(por_an, janelas(hoje_l),
                              comp=ep.agrupar_composicao(dados.get('composicao') or []))
        sinais = [x for x in sinais
                  if not (x['loja'] == loja and x['regra'] in REGRAS_DE_VENDA)] + novos
        ate[loja] = ultimo
    return sinais, ate


def aparece_desde(sinais, historico, dias_job, hoje):
    """Marca em cada sinal 'desde' (data em que a sequência começou) e
    'desde_txt' ("🆕 hoje" / "há N dias (desde dd/mm)"). historico: [(data,
    loja, regra, objeto)] dos dias anteriores; dias_job: os dias em que o job
    rodou no marketplace — só eles contam (dia sem execução não quebra).
    Sinal que já traz 'desde' (a ação de ads) fica com ele."""
    por_dia = {}
    for d, loja, regra, objeto in historico or []:
        por_dia.setdefault(pd.Timestamp(d).date(), set()).add((loja, regra, objeto))
    dias = sorted({pd.Timestamp(d).date() for d in dias_job or []} | set(por_dia),
                  reverse=True)
    dias = [d for d in dias if d < hoje]
    out = []
    for x in sinais:
        chave = (x['loja'], x['regra'], x['objeto'])
        desde = x.get('desde') or hoje
        if not x.get('desde'):
            for d in dias:
                if chave in por_dia.get(d, ()):
                    desde = d
                else:
                    break
        n = (hoje - desde).days
        out.append({**x, 'desde': desde,
                    'desde_txt': '🆕 hoje' if n == 0 else f"há {n} dias (desde {desde:%d/%m})"})
    return out


def sinais_da_loja_hoje(pacote, lojas, hoje):
    """A montagem final dos sinais do dia, a MESMA na tela e no job do
    histórico: suspende a venda das lojas com carga pendente ou upload muito
    atrasado. Devolve (sinais, pendentes {loja: motivo}, upload_ate {loja: dia})."""
    frescor = pacote['dados'].get('frescor') or []
    pendentes = {l: 'carga' for l in lojas_carga_pendente(frescor, lojas, hoje)}
    pendentes.update({l: f"upload:{d:%d/%m}" for l, d in
                      lojas_upload_atrasado(frescor, lojas, hoje).items()
                      if upload_suspenso(d, hoje)})
    sinais = suspender_venda_pendente(pacote['sinais'], pendentes)
    return sinais, pendentes, pacote.get('upload_ate') or {}


def gravar_historico(conn, sinais, dia, mkt):
    """Grava os sinais do dia em sinal_historico (upsert pela chave), numa
    transação só. Só o job chama isto; a tela nunca. Devolve quantos."""
    cur = conn.cursor()
    try:
        cur.executemany(SQL_GRAVAR_HISTORICO, [
            {'data': dia, 'marketplace': mkt, 'loja': x['loja'], 'regra': x['regra'],
             'objeto': x['objeto'], 'medida': x['medida'], 'em_jogo': round(x['em_jogo'], 2)}
            for x in sinais])
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
    return len(sinais)


def sinais_hoje_para_historico(engine, hoje, mkt):
    """(sinais do dia, nº de lojas, sem_projecao) com a montagem da tela, para o
    job. Leitura com fonte obrigatória em erro levanta (_LeituraIncompleta): o
    histórico não grava dia pela metade. Só a projeção do Performance
    (FONTES_OPCIONAIS_HISTORICO) pode faltar: grava sem o amarelo e
    sem_projecao=True. Não lê nomes de produto (o usuário do job não lê
    dim_produtos)."""
    lojas = _ler_lojas_ml(engine, mkt)
    pacote = _ler_pacote(engine, hoje, tuple(lojas), mkt, com_nomes=False)
    # As ações da análise de ads podem faltar na LEITURA e na MONTAGEM (auditor R4):
    # o dia grava sem elas.
    if (set(pacote['erros']) - FONTES_OPCIONAIS_HISTORICO
            or set(pacote['erros_bloco']) - FONTES_OPCIONAIS_HISTORICO):
        raise _LeituraIncompleta(pacote)
    sinais, _p, _u = sinais_da_loja_hoje(pacote, lojas, hoje)
    # Sem as ações da análise de ads o dia grava sem elas (aviso só da projeção).
    return sinais, len(lojas), 'performance' in pacote['erros']


def suspender_venda_pendente(sinais, pendentes):
    """Tira os sinais que comparam janelas de venda das lojas com carga
    pendente (voltam quando a carga entrar)."""
    return [x for x in sinais
            if not (x['loja'] in pendentes and x['regra'] in REGRAS_DE_VENDA)]


def avaliar_frescor(linhas, lojas, agora):
    """[(nível, texto)] por loja: 'atrasado' quando a fonte não chegou hoje e já
    passou da HORA_COLETA_COMPLETA; 'cedo' antes disso. Fonte sem nenhum dado
    em 10 dias (ex.: loja sem ads) não acusa atraso."""
    ult = {(l, f): u for f, l, u in linhas}
    out = {}
    for loja in lojas:
        avisos = []
        for fonte in FONTES_FRESCOR:
            u = ult.get((loja, fonte))
            if u is None:
                continue
            if (agora.date() - pd.Timestamp(u).date()).days >= FOLGA_FRESCOR.get(fonte, 1):
                nivel = 'atrasado' if agora.hour >= HORA_COLETA_COMPLETA else 'cedo'
                avisos.append((nivel, f"{fonte}: último dado {pd.Timestamp(u):%d/%m %H:%M}"))
        out[loja] = avisos
    return out


# ============================================================
# PERMISSÃO
# ============================================================

def restricao_de_lojas(engine):
    """None = vê todas as lojas; lista = só estas. Lista VAZIA = usuário
    restrito sem loja cadastrada: NÃO vê nada (o bug conhecido do card aberto,
    em que lista vazia vira "sem restrição", não se repete aqui)."""
    from permissoes import ve_todas_lojas, get_lojas_usuario
    if ve_todas_lojas():
        return None
    return list(get_lojas_usuario(engine) or [])


def lojas_visiveis(lojas_ml, restricao):
    return list(lojas_ml) if restricao is None else [l for l in lojas_ml if l in restricao]


# ============================================================
# TELA
# ============================================================

ROTULO_FONTE = {
    'resumo': 'resumo de vendas', 'metas': 'metas', 'vendas': 'vendas por anúncio',
    'ponte': 'anúncios × estoque', 'foto': 'foto do Full', 'estoque_semana': 'estoque da semana',
    'ads': 'ads', 'config': 'mudanças de ROAS/orçamento',
    'roas_subiu': 'subidas de ROAS objetivo', 'performance': 'projeção do mês (Performance)',
    'experiencia': 'experiência de compra',
    'frescor': 'datas de chegada', 'composicao': 'composição de kits', 'visitas': 'visitas',
    'ciente': 'cientes registrados', 'historico': 'histórico dos sinais',
    'acoes': 'ações da análise de ads', 'plano': 'plano de ação da análise de ads',
}

ROTULO_BLOCO = {'vendas': 'VENDAS', 'full': 'FULL', 'ads': 'ADS',
                'experiencia': 'EXPERIÊNCIA', 'visitas': 'VISITAS', 'ciente': 'CIENTE',
                'historico': '"APARECE DESDE"'}

ICONE = {'VENDAS': '📉', 'FULL': '📦', 'ADS': '📣', 'EXPERIÊNCIA': '⭐', 'VISITAS': '👀',
         'AÇÃO ADS': '📋'}
ICONE_COR = {'vermelho': '🟥', 'laranja': '🟧', 'amarelo': '🟨'}


def tabela_sinais(sinais, nomes):
    def produto(skus):
        return ' / '.join(nomes.get(s) or '(sem cadastro)' for s in skus) if skus else ''
    return pd.DataFrame({
        'Loja': [s['loja'] for s in sinais],
        'Tipo': [('🔴 ' if s['urgente'] else '') + ICONE_COR.get(s.get('cor'), '')
                 + ('ℹ️ ' if s.get('informativo') else '')
                 + ICONE.get(s['tipo'], '') + ' ' + s['tipo'] for s in sinais],
        'SKU': [', '.join(s['skus']) for s in sinais],
        'Produto': [produto(s['skus']) for s in sinais],
        'Anúncio': ['(por SKU)' if s['anuncio'].startswith('SKU:') else s['anuncio']
                    for s in sinais],
        'O que disparou': [s['numero'] for s in sinais],
        'Período': [s.get('periodo', '') for s in sinais],
        'Aparece desde': [s.get('desde_txt', '—') for s in sinais],
        'Sugestão': [s['sugestao'] for s in sinais],
        'R$ em jogo': [_brl(s['em_jogo']) for s in sinais],
        'Família (mesma peça, mesma loja)': [s['familia'] for s in sinais],
        'Situação': [s.get('voltou', '') for s in sinais],
    })


def cientes_silenciando(cientes_loja, ativos, hoje):
    """Cientes que estão calando algo hoje: abertos, dentro da data e cujo
    sinal NÃO voltou por piora (esse já está nos ativos com o selo)."""
    voltaram = {x.get('ciente_voltou') for x in ativos}
    return [c for c in cientes_loja
            if pd.Timestamp(c['silenciar_ate']).date() >= hoje and c['id'] not in voltaram]


def tabela_silenciados(silenciados, cientes_loja, hoje, nomes, ativos=()):
    """Cientes que estão calando algo, com o motivo à vista; diz se o sinal
    ainda dispara hoje."""
    disparando = {(x['regra'], x['objeto']): x for x in silenciados}
    linhas = []
    for c in cientes_silenciando(cientes_loja, ativos, hoje):
        linhas.append({
            'Regra': REGRAS.get(c['regra'], c['regra']),
            'Objeto': c['objeto'],
            'Motivo': MOTIVOS.get(c['motivo'], c['motivo']),
            'Nota': c['nota'] or '',
            'Silenciado até': f"{pd.Timestamp(c['silenciar_ate']):%d/%m/%Y}",
            'Quem': c['criado_por'],
            'Quando': f"{pd.Timestamp(c['criado_em']):%d/%m %H:%M}",
            'Hoje': ('ainda dispara' if (c['regra'], c['objeto']) in disparando
                     else 'não disparou hoje'),
            'Número no ciente': texto_medida(c['regra'], c['medida_no_ciente']),
            'Número agora': (texto_medida(c['regra'], disparando[(c['regra'], c['objeto'])]['medida'])
                             if (c['regra'], c['objeto']) in disparando else '—'),
            'No ciente': c['texto_no_ciente'] or '',
        })
    return pd.DataFrame(linhas)


AJUDA_DIA_FECHADO = ("Pode subir com pagamentos aprovados depois (boleto/Pix) e cair "
                     "com cancelamentos e devoluções.")


def _rotulo_meta(r, ontem):
    """'Meta do mês' ou, se a meta veio de outro mês (C60), 'Meta do mês (meta de
    nov/2026, herdada)'."""
    mes = r.get('meta_mes')
    if not mes or str(mes) == ontem.strftime('%Y-%m'):
        return "Meta do mês"
    import performance_utils as pu
    return f"Meta do mês ({pu.rotulo_meta_herdada(str(mes), ontem.strftime('%Y-%m'))})"


def _render_resumo(st, loja, r, ontem, pendente=False, rotulo='carga pendente'):
    c1, c2, c3 = st.columns(3)
    if pendente:
        c1.metric(f"Venda de ontem ({ontem:%d/%m})", rotulo,
                  help="As vendas desta loja ainda não chegaram até ontem: o número de ontem "
                       "pode estar incompleto e não é comparado.")
        c2.metric("Mês até ontem", _brl(r['mes']), help=f"Pode faltar a carga de hoje. "
                  f"{AJUDA_DIA_FECHADO}")
        if r['meta']:
            c3.metric(_rotulo_meta(r, ontem), _brl(r['meta']))
        else:
            c3.metric("Meta do mês", "não cadastrada", help="Cadastrar na aba Performance.")
        return
    c1.metric(f"Venda de ontem ({ontem:%d/%m})", _brl(r['ontem']),
              None if r['var_ontem'] is None else _pct(r['var_ontem']) + " vs mesmo dia da semana",
              help=f"Dia fechado. {AJUDA_DIA_FECHADO} Comparada com a média dos "
                   f"{SEMANAS_BASE} mesmos dias da semana anteriores "
                   f"({_brl(r['media_mesmo_dia'])}).")
    c2.metric("Mês até ontem", _brl(r['mes']), help=f"Dias fechados. {AJUDA_DIA_FECHADO}")
    if r['meta']:
        c3.metric(_rotulo_meta(r, ontem), _brl(r['meta']),
                  f"{r['pct_meta'] * 100:.0f}% atingido · esperado linear "
                  f"{_brl(r['esperado_linear'])}", delta_color='off')
    else:
        c3.metric("Meta do mês", "não cadastrada", help="Cadastrar na aba Performance.")


def _no_streamlit():
    """True só rodando dentro do Streamlit (nos testes: sem memória, sem fragmento)."""
    try:
        from streamlit.runtime import exists
        return exists()
    except Exception:  # noqa: BLE001
        return False


class _LeituraIncompleta(Exception):
    """Leitura com alguma fonte em erro: devolvida, mas NÃO guardada em memória."""

    def __init__(self, pacote):
        super().__init__('leitura incompleta')
        self.pacote = pacote


def _ler_lojas_ml(_engine, mkt=MARKETPLACE):
    conn = _engine.raw_connection()
    try:
        return [r[0] for r in _ler(conn, SQL_LOJAS_ML, {'marketplace': mkt})]
    finally:
        conn.close()


def _ler_pacote(_engine, hoje, lojas, mkt=MARKETPLACE, com_nomes=True):
    """A leitura do DIA (tudo menos os cientes) + os sinais montados."""
    t0 = time.perf_counter()
    conn = _engine.raw_connection()
    try:
        dados, erros = ler_tudo(conn, hoje, list(lojas), mkt)
        parciais = []
        if mkt == MARKETPLACE:          # a contagem de fotos de estoque_peca é só do ML
            try:
                parciais = [x for x in ep.fotos_parciais(ep.ler_contagens(conn))
                            if x[0] in lojas]
            except Exception:  # noqa: BLE001
                pass
        try:
            dados['performance'] = ler_performance(_engine, hoje, list(lojas), mkt)
        except Exception as e:  # noqa: BLE001 — sem projeção só não há o amarelo
            erros['performance'] = e
        sinais, erros_bloco = montar_sinais(dados, hoje, mkt)
        upload_ate = {}
        try:
            sinais, upload_ate = reler_vendas_upload(conn, dados, sinais, hoje, lojas, mkt)
        except Exception as e:  # noqa: BLE001
            erros_bloco['vendas'] = e
        nomes = {}
        if com_nomes:
            try:
                nomes = ep.ler_nomes(conn, {x for sn in sinais for x in sn['skus']})
            except Exception:  # noqa: BLE001
                nomes = {}
    finally:
        conn.close()
    return {'dados': dados, 'erros': {k: str(v) for k, v in erros.items()},
            'erros_bloco': {k: str(v) for k, v in erros_bloco.items()},
            'parciais': parciais, 'sinais': sinais, 'nomes': nomes,
            'upload_ate': upload_ate,
            'lido_em': datetime.now(BRT), 'segundos': time.perf_counter() - t0}


def _ler_pacote_completo(_engine, hoje, lojas, mkt=MARKETPLACE):
    pacote = _ler_pacote(_engine, hoje, lojas, mkt)
    if pacote['erros'] or pacote['erros_bloco']:
        raise _LeituraIncompleta(pacote)
    return pacote


def _lojas_para_memoria(_engine, mkt=MARKETPLACE):
    return _ler_lojas_ml(_engine, mkt)


def _pacote_para_memoria(_engine, hoje, lojas, mkt=MARKETPLACE):
    return _ler_pacote_completo(_engine, hoje, lojas, mkt)


_MEMORIA = {}


def _memoria(nome):
    """st.cache_data criado uma vez por função (chave: hoje + lojas +
    marketplace; o engine não entra na chave)."""
    f = _MEMORIA.get(nome)
    if f is None:
        import streamlit
        alvo = {'lojas': _lojas_para_memoria, 'pacote': _pacote_para_memoria}[nome]
        f = streamlit.cache_data(ttl=TTL_LEITURA_S, show_spinner=False, max_entries=64)(alvo)
        _MEMORIA[nome] = f
    return f


def limpar_memoria():
    for f in _MEMORIA.values():
        f.clear()


def obter_lojas_ml(engine, mkt=MARKETPLACE):
    return _memoria('lojas')(engine, mkt) if _no_streamlit() else _ler_lojas_ml(engine, mkt)


def obter_pacote(engine, hoje, lojas, mkt=MARKETPLACE):
    """(pacote, veio_da_memoria)."""
    if not _no_streamlit():
        return _ler_pacote(engine, hoje, tuple(lojas), mkt), False
    antes = datetime.now(BRT)
    try:
        pacote = _memoria('pacote')(engine, hoje, tuple(lojas), mkt)
    except _LeituraIncompleta as e:
        return e.pacote, False
    return pacote, pacote['lido_em'] < antes


def _como_fragmento(f):
    """Cada loja num st.fragment: marcar uma caixa recarrega só aquela loja."""
    if _no_streamlit():
        import streamlit
        return streamlit.fragment(f)
    return f


def _render_mercado_livre(st, engine):
    _render_marketplace(st, engine, MARKETPLACE)


def _render_marketplace(st, engine, mkt=MARKETPLACE):
    cfg = MARKETPLACES[mkt]
    sigla = cfg['sigla']
    t_ini = time.perf_counter()
    tempos = []
    agora = datetime.now(BRT)
    hoje = agora.date()

    restricao = restricao_de_lojas(engine)
    if restricao is not None and not restricao:
        st.caption("Nenhuma loja atribuída ao seu perfil.")
        return

    t = time.perf_counter()
    try:
        lojas_ml = obter_lojas_ml(engine, mkt)
    except Exception:  # noqa: BLE001
        st.error("Não consegui ler a lista de lojas agora. Tente de novo em instantes.")
        return
    tempos.append(('Lista de lojas', time.perf_counter() - t))
    lojas = lojas_visiveis(lojas_ml, restricao)
    if not lojas:
        st.caption(f"Nenhuma loja da aba {cfg['aba']} atribuída ao seu perfil.")
        return

    t = time.perf_counter()
    pacote, da_memoria = obter_pacote(engine, hoje, lojas, mkt)
    tempos.append(('Leitura do dia ' + (f"(da memória, lida às {pacote['lido_em']:%H:%M})"
                                        if da_memoria else "(do banco)"),
                   time.perf_counter() - t))
    dados, erros, erros_bloco = pacote['dados'], pacote['erros'], dict(pacote['erros_bloco'])
    sinais, nomes, parciais = pacote['sinais'], pacote['nomes'], pacote['parciais']

    t = time.perf_counter()
    cientes_linhas, erro_ciente, plano = None, False, None
    try:
        conn = engine.raw_connection()
        try:
            cientes_linhas = ler_cientes(conn, lojas, mkt)
            try:
                plano = ler_plano(conn, hoje, lojas, mkt)
            except Exception:  # noqa: BLE001 — sem o plano, o resto da tela segue
                conn.rollback()
                erros = {**erros, 'plano': 'erro'}
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        erro_ciente = True
        erros = {**erros, 'ciente': 'erro'}
    tempos.append(('Cientes e plano de ação (relidos a cada carga)', time.perf_counter() - t))
    sinais, pendentes, upload_ate = sinais_da_loja_hoje(pacote, lojas, hoje)
    acoes_plano, responsaveis, _abertas = plano if plano else ([], {}, [])
    # R6: ações marcadas de planos anteriores ainda sem resposta seguem como sinal.
    # Todas as ações saem do plano relido agora, nunca da leitura em memória.
    sinais = _bloco('acoes', erros_bloco, sinais, com_acoes_do_plano, sinais, plano, hoje)
    if dados.get('historico') is not None:
        sinais = _bloco('historico', erros_bloco, sinais, aparece_desde, sinais,
                        dados['historico'], dados.get('historico_dias'), hoje)
    ativos, silenciados = _bloco('ciente', erros_bloco, (sinais, []), aplicar_cientes,
                                 sinais, cientes_linhas or [], hoje)

    # Ações da análise de ads: só quem decide a loja (ou vê todas) as enxerga.
    import streamlit
    from permissoes import _get_role, ve_todas_lojas
    usuario = (streamlit.session_state.get('usuario') or {}).get('username', '')
    lojas_ver_acoes, lojas_acao = lojas_das_acoes(lojas, responsaveis, usuario, _get_role(),
                                                  ve_todas_lojas())
    ativos = [x for x in ativos if x['regra'] != 'ads_acao' or x['loja'] in lojas_ver_acoes]
    silenciados = [x for x in silenciados
                   if x['regra'] != 'ads_acao' or x['loja'] in lojas_ver_acoes]

    j = janelas(hoje)
    c_txt, c_bt = st.columns([5, 1])
    c_txt.caption(
        f"Dado de {j['ontem']:%d/%m} (ontem, dia fechado). Os sinais de venda comparam a "
        f"semana {j['sem_ini']:%d/%m}–{j['fim']:%d/%m} com a média semanal de "
        f"{j['base_ini']:%d/%m}–{j['base_fim']:%d/%m}. Loja cuja carga de vendas de hoje "
        "ainda não entrou fica com os sinais de venda suspensos (\"carga pendente\"). "
        f"Leitura de {pacote['lido_em']:%H:%M}.")
    if c_bt.button("🔄 Atualizar dados", key=f"sin_atualizar_{sigla}"):
        limpar_memoria()
        st.rerun()
    if erros:
        st.error("Não consegui ler agora: " + ', '.join(ROTULO_FONTE.get(k, k) for k in erros)
                 + ". Os sinais dessas fontes ficaram de fora; o resto está abaixo.")
    for bloco in erros_bloco:
        st.error(f"Os sinais de {ROTULO_BLOCO.get(bloco, bloco)} não puderam ser montados "
                 "agora; os outros blocos estão abaixo.")
    if mkt == SHOPEE:
        if not dados.get('foto') and 'foto' not in erros:
            st.info("📦 Estoque/Full da Shopee: em construção (a [DADOS SHOPEE] está levando "
                    "o estoque ao sistema). Até lá não há sinal de Full nem de espiral.")
        if dados.get('visitas') is None and 'visitas' not in erros:
            st.info("👀 Visualizações de página (30d) e nota da Shopee: em construção.")
        st.caption("Na Shopee, ads informa PEDIDOS, não unidades: o custo por venda de ads é "
                   "por pedido, comparado com a margem por pedido do anúncio. Visualização de "
                   "página (Shopee) não é visita única (ML): as duas nunca se comparam. A nota "
                   "das avaliações novas conta só avaliações com comentário (aproximação).")
    elif dados.get('visitas') is None and 'visitas' not in erros:
        st.info("👀 Visitas: coleta de visitas em construção.")
    com_ciente = cientes_linhas is not None and not erro_ciente and 'ciente' not in erros_bloco
    pode = com_ciente and pode_dar_ciente()
    if cientes_linhas is None and not erro_ciente and pode_dar_ciente():
        st.caption("Ciente: aguardando a tabela sinal_ciente (SQL da v1.1 ainda não aplicado).")
    cientes = [dict(zip(CIENTE_COLS, r)) for r in cientes_linhas or []]

    frescor = avaliar_frescor(dados.get('frescor') or [], lojas, agora)
    resumo = resumo_lojas(dados.get('resumo') or [], dados.get('metas') or [], lojas, hoje)
    datas_foto = {r[0]: r[2] for r in dados.get('foto') or []}
    atrasadas = set(ep.lojas_atrasadas(datas_foto, hoje, agora))
    base_ctx = {'frescor': frescor, 'atrasadas': atrasadas, 'datas_foto': datas_foto,
                'parciais': parciais, 'erros': erros, 'resumo': resumo, 'nomes': nomes,
                'j': j, 'hoje': hoje, 'engine': engine, 'lojas': lojas, 'pode': pode,
                'com_ciente': com_ciente, 'silenciados': silenciados, 'ativos': ativos,
                'lido_em': pacote['lido_em'], 'pendentes': pendentes, 'mkt': mkt,
                'upload_ate': upload_ate, 'usuario': usuario,
                'plano': {l: [a for a in acoes_plano if a['loja'] == l] for l in lojas},
                'responsaveis': responsaveis, 'lojas_ver_acoes': lojas_ver_acoes,
                'lojas_acao': lojas_acao}

    try:
        _render_excel(st, ativos, silenciados, nomes, base_ctx)
    except Exception:  # noqa: BLE001
        st.error("Excel indisponível agora; os sinais abaixo seguem valendo.")

    filtro = st.text_input("🔎 Filtrar sinais (SKU, produto, anúncio ou texto)",
                           key=f"sin_filtro_{sigla}",
                           help="Mostra só os sinais que contêm todas as palavras. O Excel "
                                "continua com todos.")
    ativos_tela = filtrar_sinais(ativos, filtro, nomes)
    if filtro.strip():
        st.caption(f"Filtro ativo: {len(ativos_tela)} de {len(ativos)} sinais.")

    t = time.perf_counter()
    fragmento = _como_fragmento(_render_loja_seguro)
    for loja in lojas:
        st.markdown("---")
        st.subheader(loja)
        fragmento(st, loja, ativos_tela, {**base_ctx,
                                     'cientes': [c for c in cientes if c['loja'] == loja]})
    tempos.append(('Tela (4 lojas)' if len(lojas) == 4 else f'Tela ({len(lojas)} lojas)',
                   time.perf_counter() - t))
    tempos.append(('Total desta carga', time.perf_counter() - t_ini))
    _render_tempos(st, tempos, pacote, da_memoria)


def _render_tempos(st, tempos, pacote, da_memoria):
    from permissoes import _get_role
    if _get_role() != 'ADMIN':
        return
    with st.expander("⏱ tempos desta carga (só ADMIN)"):
        linhas = [{'Etapa': e, 'Segundos': f"{x:.2f}"} for e, x in tempos]
        if not da_memoria:
            linhas.append({'Etapa': '  (a leitura do banco em si)',
                           'Segundos': f"{pacote['segundos']:.2f}"})
        st.dataframe(pd.DataFrame(linhas), hide_index=True, use_container_width=True)
        st.caption("Marcar uma caixa recarrega só a loja (fragmento): não passa por aqui.")


def _excel_em_cache(ativos, nomes, ctx):
    """Bytes do Excel guardados na sessão até a leitura ou os cientes mudarem
    (gerar a cada clique deixaria a tela lenta de novo)."""
    import streamlit
    versao = streamlit.session_state.get('sin_versao', 0)
    chave = (ctx['lido_em'].isoformat(), versao, tuple(ctx['lojas']), len(ativos))
    mkt = ctx.get('mkt', MARKETPLACE)
    nome = f"sin_xlsx_{MARKETPLACES[mkt]['sigla']}"
    guardado = streamlit.session_state.get(nome)
    if not guardado or guardado[0] != chave:
        ordem = sorted(ativos, key=lambda x: (x['loja'], -x['em_jogo']))
        guardado = (chave, excel_sinais(ordem, nomes, ctx['hoje'], mkt))
        streamlit.session_state[nome] = guardado
    return guardado[1]


def _render_excel(st, ativos, silenciados, nomes, ctx):
    import streamlit
    hoje = ctx['hoje']
    mkt = ctx.get('mkt', MARKETPLACE)
    sigla = MARKETPLACES[mkt]['sigla']
    versao = streamlit.session_state.get('sin_versao', 0)
    with st.expander("📥 Excel: baixar os sinais e subir cientes"):
        st.download_button(
            "Baixar Excel dos sinais", data=_excel_em_cache(ativos, nomes, ctx),
            file_name=f"sinais_{sigla}_{hoje:%Y-%m-%d}.xlsx",
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            key=f"sin_xlsx_baixar_{sigla}")
        if not ctx['pode']:
            st.caption("Seu perfil pode baixar, mas não subir cientes.")
            return
        arq = st.file_uploader("Subir o Excel preenchido (Status, Motivo, Nota, Silenciar até)",
                               type=['xlsx'], key=f"sin_xlsx_subir_{sigla}_{versao}")
        if arq is None:
            return
        try:
            linhas = ler_excel(arq.getvalue())
        except Exception as e:  # noqa: BLE001
            st.error(f"Não consegui ler o arquivo: {e}")
            return
        itens, previa = previa_excel(linhas, ativos + silenciados, ctx['lojas'], hoje)
        if previa.empty:
            st.info('Nenhuma linha com Status "Ciente" no arquivo.')
            return
        st.markdown("**Prévia** (nada foi gravado ainda)")
        st.dataframe(previa, hide_index=True, use_container_width=True)
        recusadas = len(previa) - len(itens)
        if not itens:
            st.warning("Nenhuma linha ok para gravar.")
            return
        rotulo = f"Gravar {len(itens)} ciente(s)"
        if recusadas:
            rotulo += f" — as {recusadas} recusada(s) ficam de fora"
        if st.button(rotulo, key=f"sin_xlsx_gravar_{sigla}_{versao}"):
            usuario = (streamlit.session_state.get('usuario') or {}).get('username', '')
            conn = ctx['engine'].raw_connection()
            try:
                n = gravar_cientes(conn, itens, usuario, hoje, ctx['lojas'], mkt,
                                   lojas_acao=ctx.get('lojas_acao', ()))
            except Exception:  # noqa: BLE001
                st.error("Não consegui gravar agora; nada foi gravado. Tente de novo.")
                return
            finally:
                conn.close()
            streamlit.session_state['sin_versao'] = versao + 1
            st.success(f"Ciente registrado em {n} sinal(is).")
            st.rerun()


def _render_loja_seguro(st, loja, ativos, ctx):
    try:
        _render_loja(st, loja, ativos, ctx)
    except Exception:  # noqa: BLE001 — uma loja quebrada não esconde as outras
        st.error(f"{loja}: não consegui mostrar esta loja agora; as outras seguem.")


def _editor(st, sinais, nomes, chave, pode):
    """Tabela de sinais; com permissão, uma coluna "Ciente" para marcar.
    Devolve os sinais marcados."""
    df = tabela_sinais(sinais, nomes)
    if not pode:
        st.dataframe(df, use_container_width=True, hide_index=True)
        return []
    df.insert(0, 'Ciente', False)
    ed = st.data_editor(df, key=chave, hide_index=True, use_container_width=True,
                        disabled=[c for c in df.columns if c != 'Ciente'])
    return [sinais[i] for i in range(len(sinais)) if bool(ed['Ciente'].iloc[i])]


def _render_form_ciente(st, loja, marcados, ctx, chave=''):
    import streamlit
    hoje = ctx['hoje']
    with st.form(key=f"sin_form_{loja}{chave}"):
        st.markdown(f"**Ciente em {len(marcados)} sinal(is) da {loja}**")
        motivo = st.selectbox("Motivo", motivos_para([x['regra'] for x in marcados]),
                              format_func=MOTIVOS.get, key=f"sin_mot_{loja}{chave}")
        nota = st.text_input("Nota (obrigatória em \"Outro\")", key=f"sin_nota_{loja}{chave}")
        ate = st.date_input("Silenciar até", value=hoje + timedelta(days=DIAS_SILENCIO_PADRAO),
                            min_value=hoje, max_value=hoje + timedelta(days=DIAS_SILENCIO_MAX),
                            format="DD/MM/YYYY", key=f"sin_ate_{loja}{chave}")
        if not st.form_submit_button("Registrar ciente"):
            return
    erros = sorted({e for r in {x['regra'] for x in marcados}
                    for e in validar_ciente(motivo, nota, ate, hoje, r)})
    if erros:
        st.error(' '.join(erros))
        return
    usuario = (streamlit.session_state.get('usuario') or {}).get('username', '')
    conn = ctx['engine'].raw_connection()
    try:
        n = gravar_cientes(conn, [(x, motivo, nota, ate) for x in marcados], usuario, hoje,
                           ctx['lojas'], ctx.get('mkt', MARKETPLACE),
                           lojas_acao=ctx.get('lojas_acao', ()))
    except Exception:  # noqa: BLE001
        st.error("Não consegui registrar o ciente agora; nada foi gravado. Tente de novo.")
        return
    finally:
        conn.close()
    streamlit.session_state['sin_versao'] = streamlit.session_state.get('sin_versao', 0) + 1
    st.success(f"Ciente registrado em {n} sinal(is).")
    st.rerun()


def _render_acoes(st, loja, ativos, ctx, versao):
    """Seção da loja: as ações marcadas (sinal 'ads_acao', respondidas no Ciente)
    e o plano do ciclo com a caixinha. Devolve as ações marcadas para o Ciente."""
    nomes, hoje = ctx['nomes'], ctx['hoje']
    decide = loja in ctx.get('lojas_acao', ())
    em_execucao = [x for x in ativos if x['loja'] == loja and x['regra'] == 'ads_acao']
    marcados = []
    if em_execucao:
        st.markdown(f"**📋 Ações da análise de ads em execução ({len(em_execucao)})**")
        st.caption("Responda no Ciente: \"Feito\", \"Decisão proposital\" (não vou fazer) ou "
                   "\"Alarme falso\" encerram a ação; \"Já em andamento\" volta na data.")
        marcados = _editor(st, em_execucao, nomes, f"sin_ed_acao_{loja}_{versao}",
                           ctx['pode'] and decide)
        if marcados and ctx.get('com_ciente'):
            # o formulário das ações fica logo abaixo delas (no teste de 22/10 ele
            # aparecia no fim do bloco, depois do plano, e parecia não abrir)
            _render_form_ciente(st, loja, marcados, ctx, chave='_acao')
            marcados = []
    plano = (ctx.get('plano') or {}).get(loja) or []
    if plano:
        _render_plano(st, loja, plano, ctx, decide, versao)
    return marcados


def _render_plano(st, loja, plano, ctx, decide, versao):
    import streamlit
    hoje, nomes = ctx['hoje'], ctx['nomes']
    a0 = plano[0]
    resp = ctx.get('responsaveis', {}).get(loja, '(sem responsável cadastrada)')
    abertas = [a for a in plano if not a['vai_executar']]
    titulo = (f"📋 Plano de ação da análise de ads — {a0['ciclo']} "
              f"({pd.Timestamp(a0['periodo_ini']):%d/%m}–{pd.Timestamp(a0['periodo_fim']):%d/%m})"
              f" · {len(plano)} ações, {len(abertas)} sem decisão · responsável: {resp}")
    with st.expander(titulo, expanded=decide and bool(abertas)):
        df = tabela_plano(plano, nomes)
        if not decide or not abertas:
            st.dataframe(df, use_container_width=True, hide_index=True)
            if not decide:
                st.caption(f"Só {resp} marca as ações desta loja.")
            return
        # já marcadas aparecem marcadas e com o prazo gravado (desmarcar não muda nada)
        df.insert(0, 'Vou executar', [bool(a['vai_executar']) for a in plano])
        df.insert(1, 'Prazo', [pd.Timestamp(a['prazo']).date() if a['vai_executar']
                               else prazo_padrao(a, hoje) for a in plano])
        travadas = [i for i, a in enumerate(plano) if a['vai_executar']]
        ed = st.data_editor(
            df, key=f"sin_plano_{loja}_{versao}", hide_index=True, use_container_width=True,
            disabled=[c for c in df.columns if c not in ('Vou executar', 'Prazo')],
            column_config={
                'Prazo': st.column_config.DateColumn(
                    'Prazo', format="DD/MM/YYYY", min_value=hoje,
                    max_value=hoje + timedelta(days=PRAZO_ACAO_MAX)),
                'Vou executar': st.column_config.CheckboxColumn(
                    'Vou executar', help="Marque as que você vai executar e clique OK. "
                                         "As marcadas viram sinal com prazo.")})
        st.caption("Ações já marcadas (✔ na Situação) não mudam por aqui.")
        if not st.button("OK — registrar as marcadas", key=f"sin_plano_ok_{loja}_{versao}"):
            return
        itens = [(plano[i]['id'], pd.Timestamp(ed['Prazo'].iloc[i]).date())
                 for i in range(len(plano))
                 if bool(ed['Vou executar'].iloc[i]) and i not in travadas]
        if not itens:
            st.warning("Nenhuma ação nova marcada.")
            return
        conn = ctx['engine'].raw_connection()
        try:
            n = gravar_decisoes(conn, itens, ctx.get('usuario', ''), hoje,
                                {a['id'] for a in abertas})
        except ValueError as e:
            st.error(str(e))
            return
        except Exception:  # noqa: BLE001
            st.error("Não consegui registrar agora; nada foi gravado. Tente de novo.")
            return
        finally:
            conn.close()
    limpar_memoria()          # o sinal da ação nasce da leitura do dia
    streamlit.session_state['sin_versao'] = versao + 1
    st.success(f"{n} ação(ões) registrada(s): viram sinal com prazo.")
    st.rerun()


def _render_silenciados(st, loja, ctx):
    import streamlit
    sil = [x for x in ctx['silenciados'] if x['loja'] == loja]
    ativos = [x for x in ctx['ativos'] if x['loja'] == loja]
    df = tabela_silenciados(sil, ctx['cientes'], ctx['hoje'], ctx['nomes'], ativos)
    if df.empty:
        return
    with st.expander(f"👁 Em acompanhamento ({len(df)})"):
        st.caption("Sinais com Ciente: saem da lista de alertas e ficam aqui, com o número "
                   "do dia do Ciente × o de agora, até o fim do silêncio.")
        st.dataframe(df, use_container_width=True, hide_index=True)
        if not ctx['pode']:
            return
        abertos = cientes_silenciando(ctx['cientes'], ativos, ctx['hoje'])
        escolha = st.selectbox(
            "Reativar (o sinal volta a aparecer)", [c['id'] for c in abertos],
            format_func=lambda i: next(f"{REGRAS.get(c['regra'], c['regra'])} · {c['objeto']}"
                                       for c in abertos if c['id'] == i),
            key=f"sin_reat_{loja}")
        if st.button("Reativar", key=f"sin_reat_btn_{loja}"):
            usuario = (streamlit.session_state.get('usuario') or {}).get('username', '')
            conn = ctx['engine'].raw_connection()
            try:
                reativar_ciente(conn, escolha, usuario, ctx['lojas'], ctx.get('mkt', MARKETPLACE))
            except Exception:  # noqa: BLE001
                st.error("Não consegui reativar agora; nada mudou.")
                return
            finally:
                conn.close()
            st.rerun()


def _render_loja(st, loja, ativos, ctx):
    frescor, atrasadas, datas_foto = ctx['frescor'], ctx['atrasadas'], ctx['datas_foto']
    parciais, erros, resumo, nomes, j = (ctx['parciais'], ctx['erros'], ctx['resumo'],
                                         ctx['nomes'], ctx['j'])
    avisos = frescor.get(loja, [])
    atr = [t for n, t in avisos if n == 'atrasado']
    cedo = [t for n, t in avisos if n == 'cedo']
    if atr:
        st.warning("⚠️ O coletor de hoje ainda não trouxe: " + '; '.join(atr))
    elif cedo:
        st.caption("⏳ O coletor do dia pode ainda não ter rodado: " + '; '.join(cedo))
    if loja in atrasadas:
        st.warning(f"⚠️ Foto do estoque atrasada: {pd.Timestamp(datas_foto[loja]):%d/%m}.")
    for l, n_ult, ult, n_ant, ant in parciais:
        if l == loja:
            st.warning(f"⚠️ Foto do estoque possivelmente PARCIAL: {n_ult} estoques em "
                       f"{pd.Timestamp(ult):%d/%m} contra {n_ant} em {pd.Timestamp(ant):%d/%m}.")

    motivo_pend = (ctx.get('pendentes') or {}).get(loja)
    pendente = motivo_pend is not None
    if motivo_pend == 'carga':
        st.warning(f"⏳ Carga pendente: as vendas de hoje ainda não entraram nesta loja. "
                   f"A venda de {j['ontem']:%d/%m} pode estar incompleta; os sinais de venda "
                   "ficam suspensos até a carga entrar (clique em \"Atualizar dados\").")
    elif pendente:
        st.warning(f"⏳ Upload atrasado: a última venda desta loja (upload) é de "
                   f"{motivo_pend.split(':', 1)[1]}, há mais de {UPLOAD_MAX_DIAS} dias. Os "
                   "sinais de venda ficam suspensos até um upload mais novo.")
    ate_upload = (ctx.get('upload_ate') or {}).get(loja)
    if ate_upload is not None:
        st.caption(f"📤 Dados até {ate_upload:%d/%m} (upload): os sinais de venda comparam a "
                   "semana que termina nessa data.")
    if 'resumo' in erros:
        st.error("Resumo indisponível agora.")
    else:
        try:
            if ate_upload is not None:
                _render_resumo(st, loja, resumo[loja], j['ontem'], True,
                               f"upload até {ate_upload:%d/%m}")
            else:
                _render_resumo(st, loja, resumo[loja], j['ontem'], pendente,
                               'upload atrasado' if pendente and motivo_pend != 'carga'
                               else 'carga pendente')
        except Exception:  # noqa: BLE001
            st.error("Resumo indisponível agora.")

    import streamlit
    versao = streamlit.session_state.get('sin_versao', 0)
    try:
        alertas = [x for x in ativos if not x.get('informativo') and x['regra'] != 'ads_acao']
        infos = sorted((x for x in ativos if x['loja'] == loja and x.get('informativo')),
                       key=lambda x: -x['em_jogo'])
        top, resto = sinais_da_loja(alertas, loja)
        if not top:
            st.success("Nenhum sinal hoje.")
            marcados = []
        else:
            marcados = _editor(st, top, nomes, f"sin_ed_{loja}_{versao}", ctx['pode'])
            if resto:
                with st.expander(f"Mais {len(resto)} sinais (menor R$ em jogo)"):
                    marcados += _editor(st, resto, nomes, f"sin_ed_resto_{loja}_{versao}",
                                        ctx['pode'])
        if infos:
            with st.expander(f"ℹ️ Informativos ({len(infos)}): não pedem resposta", expanded=True):
                st.caption("A causa já é conhecida (ex.: ROAS objetivo subiu de propósito). "
                           "Ficam aqui até o Ciente ou até a causa sair da janela de "
                           f"{DIAS_ROAS_SUBIU} dias.")
                marcados += _editor(st, infos, nomes, f"sin_ed_info_{loja}_{versao}",
                                    ctx['pode'])
    except Exception:  # noqa: BLE001
        st.error("Tabela de sinais indisponível agora para esta loja.")
        return
    if loja in ctx.get('lojas_ver_acoes', ()):
        try:
            marcados += _render_acoes(st, loja, ativos, ctx, versao)
        except Exception:  # noqa: BLE001
            st.error("Ações da análise de ads indisponíveis agora para esta loja; "
                     "os sinais acima seguem valendo.")
    if ctx['com_ciente']:
        try:
            if marcados:
                _render_form_ciente(st, loja, marcados, ctx)
            _render_silenciados(st, loja, ctx)
        except Exception:  # noqa: BLE001
            st.error("Ciente indisponível agora para esta loja; os sinais acima seguem valendo.")


def render(engine):
    import streamlit as st

    st.title("📡 Sinais do Dia")
    st.caption("Painel diário: o que mudou ontem em cada loja, ordenado pelo R$ em jogo. "
               "Marque \"Ciente\" para responder a um sinal e silenciá-lo até uma data; "
               "os limiares estão em calibragem.")
    aba_ml, aba_shopee, aba_full, aba_semana = st.tabs(
        ["Mercado Livre", "Shopee", "Full por loja", "Semana"])
    with aba_ml:
        try:
            _render_mercado_livre(st, engine)
        except Exception:  # noqa: BLE001
            st.error("Os sinais do Mercado Livre não carregaram agora. Tente de novo em "
                     "instantes; se persistir, avise o time do sistema.")
    with aba_shopee:
        try:
            _render_marketplace(st, engine, SHOPEE)
        except Exception:  # noqa: BLE001
            st.error("Os sinais da Shopee não carregaram agora. Tente de novo em instantes; "
                     "se persistir, avise o time do sistema.")
    with aba_full:
        try:
            import full_por_loja
            full_por_loja.render(st, engine)
        except Exception:  # noqa: BLE001
            st.error("A aba Full por loja não carregou agora. Tente de novo em instantes; "
                     "se persistir, avise o time do sistema.")
    with aba_semana:
        try:
            import performance_semana
            performance_semana.render(st, engine)
        except Exception:  # noqa: BLE001
            st.error("A aba Semana não carregou agora. Tente de novo em instantes; "
                     "se persistir, avise o time do sistema.")
