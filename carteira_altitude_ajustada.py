# -*- coding: utf-8 -*-
r"""Carteira do Altitude FIM (ALTFIM59055) com o FIDC Altitude PM explodido.

Replica o livro de fluxos e a aba `carteira` do altitude.xlsx (regras R1-R23) e gera um HTML autocontido (pagina e
JS embutidos no fim deste arquivo, constante HTML; sem rede, sem dependencias externas).

Uso (CMD, na pasta codigos_max):
    .venv\Scripts\python.exe carteira_altitude_ajustada.py                          # SQL (somente SELECT), D-1, com cache
    .venv\Scripts\python.exe carteira_altitude_ajustada.py --ate 2026-12-14
    .venv\Scripts\python.exe carteira_altitude_ajustada.py --xlsx altitude.xlsx      # extratos da planilha, sem SQL
    .venv\Scripts\python.exe carteira_altitude_ajustada.py --raw-dir CAMINHO         # reprocessa um snapshot salvo
    .venv\Scripts\python.exe carteira_altitude_ajustada.py --xlsx altitude.xlsx --conferir altitude.xlsx
    .venv\Scripts\python.exe carteira_altitude_ajustada.py --atributos tickers_grupos_emissores.xlsx
    .venv\Scripts\python.exe carteira_altitude_ajustada.py --base-tir 365            # TIR em dias corridos/365 (XIRR do Excel)
    .venv\Scripts\python.exe carteira_altitude_ajustada.py --cache so | recarregar | off
    .venv\Scripts\python.exe carteira_altitude_ajustada.py --sql-paralelo 5          # consultas em paralelo (so se o try_retry abrir uma conexao por chamada)
"""
from __future__ import annotations

import argparse
import hashlib
import io
import itertools
import json
import logging
import math
import os
import re
import sys
import time
import webbrowser
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

# ======================================================================================
# 1. PARAMETROS DE NEGOCIO
# ======================================================================================
FUNDO = 'ALTFIM59055'          # perspectiva do relatorio (R1)
FUNDO_PM = 'ITALTITUDEPM'      # FIDC explodido
from config_local import DB_PRINCIPAL, DB_CADASTRO
BANCO = DB_PRINCIPAL
INICIO = '2026-07-29'          # inicio do Altitude (corte inferior das consultas)
PASTA = Path(__file__).resolve().parent / 'carteira_altitude_fluxos'
CAPITAL_COMPROMETIDO = 793_768_000.0   # R$ (valor oficial informado em 15/12/2026). Usado em "% do capital comprometido".
ZERO_INCLUI_AUSENTE = True        # R6, regra do zero: ativo AUSENTE na posicao do dia conta como 0 (False = so linha presente com 0)
SNAP_MESES = 3                    # seletor de data: todo dia com posicao nos ultimos SNAP_MESES meses + o ultimo dia com posicao de cada mes
LIMITE_QUEBRA_CAIXA = 1_000_000   # R$: quebra entre saldo de abertura e fechamento anterior que vira ajuste inferido (R9)
TOL_AJUSTE_INFERIDO = 0.05        # a queda da posicao do fundo de caixa precisa bater com a quebra em ate 5%
TOL_CHECAGEM = 1.0                # R$: tolerancia das checagens que "devem ser 0"
DIAS_CURTOS = 60                  # TIR anualizada com menos dias corridos que isso recebe aviso
TAXA_PLAUSIVEL = (0.0, 0.40)      # taxa de emissao (decimal) aceita para CDI+/PRE/IPCA+; fora disso nao e usada
LOG = logging.getLogger('carteira_fluxos')
DEC_PCT_HTML = 1                  # casas decimais dos percentuais no HTML (o Excel mantem 2)
# Convencao de tempo da TIR (e do CDI+ = TIR / TIR do CDI): 252 = dias uteis (convencao do mercado brasileiro para
# CDI, pre e IPCA+; e a mesma da curva) ou 365 = dias corridos (o XIRR do Excel). --base-tir sobrescreve.
BASE_TIR = 252
# Cache dos dados brutos do SQL (R23). Pasta: --cache-dir > CARTEIRA_CACHE_DIR > CE_DADOS_DIR/cache_carteira_altitude > PASTA/cache.
CACHE_JANELA_DIAS = 7             # series (vcra, operacoes, posicoes, indices): dias finais recarregados do SQL a cada execucao
CACHE_COMPLETO_DIAS = 7           # series: de quantos em quantos dias recarregar tudo (pega lancamentos retroativos antigos)
CACHE_TTL_HORAS = 12              # cadastro e taxas: validade do cache (so ativos novos sao consultados dentro desse prazo)

# Fontes e excecoes opcionais
ARQUIVO_ATRIBUTOS = None          # xlsx curado (ticker, grupo economico, emissor); tambem via --atributos
# Excecoes manuais de atributos: {'ID': {'grupo': '...', 'emissor': '...'}}. Tem prioridade sobre qualquer fonte.
ATRIBUTOS_MANUAIS: dict[str, dict[str, str]] = {}
# Limites do regulamento para a pagina (fracao do PL), ex.: {'grupo_max_pl': 0.15}. Vazio = sem checagem; nao invente valores.
LIMITES: dict[str, float] = {}
# Retorno alvo manual, em PONTOS PERCENTUAIS ('*' no fim = prefixo). Mesma tabela do CASE da consulta de taxas.
# Valor simples = CDI+; para outro indexador use (valor, 'IPCA+'), ex.: 'TEPA*': (14.0, 'IPCA+').
# Prioridade do retorno alvo: ALVO_MANUAL > spread da posicao explodida (ultimo valor <> 0) > spread de
# VIEW_FUNDOS_DADOS_ATIVOS > aba 'taxas' da planilha (so no modo --xlsx). O spread depende do indexador do ativo:
# IPCA+ usa spread_ipca; CDI+ (e PRE, que so tem referencia em CDI) usa spread_cdi. Nunca um no lugar do outro.
ALVO_MANUAL = {'ITAUTITLISSEN': 4.1, 'ITAUTITLISSUB': 9.5, 'TEPA*': 14.0, 'SARIASR1': 10.0, 'SGAVA111': 7.0,
               'SSTTARUM': 12.0, 'SGAMA21*': 12.0}
# Colunas que a tabela da carteira (HTML) e a aba Carteira do Excel NAO podem perder; o script falha se faltar alguma.
COLUNAS_OBRIGATORIAS = ['Grupo econômico', 'Emissor', 'Ticker', 'Rating', 'Duration (anos)', 'Retorno alvo', 'Carrego (spread)', 'Taxa de emissão', 'Início da posição', 'Desembolso total',
                        'Aporte primário', 'Compra secundário', 'IOF / custos', 'Vendas', 'Amortização', 'Juros recebidos',
                        'Valor retornado', 'Fluxo líquido', 'MTM', 'Saldo na curva', 'Efeito MTM', 'Resultado líquido',
                        'TIR c/ MTM', 'TIR s/ MTM', 'CDI+ c/ MTM', 'CDI+ s/ MTM', 'DPI', 'TVPI', '% PL',
                        'Desembolso / compromisso']

# ======================================================================================
# 2. TABELAS DE REGRAS (equivalentes as tabelas editaveis da planilha, secao 5)
# ======================================================================================
# 5A. Classificacao dos lancamentos do vcra por MTTP_CD (Regras + RegrasFIDC; a primeira ocorrencia vale)
REGRAS_MTTP = {
    121: 'Aplicações / compras', 81: 'Aplicações / compras', 141: 'Aplicações / compras', 131: 'Aplicações / compras',
    1: 'IOF', 2: 'IOF',
    122: 'Resgates / vendas', 952: 'Resgates / vendas', 82: 'Resgates / vendas', 83: 'Resgates / vendas',
    142: 'Resgates / vendas',
    965: 'Amortizações', 262: 'Rendimentos',
    43: 'Cotistas', 919: 'Cotistas', 951: 'Cotistas', 170: 'Cotistas', 172: 'Cotistas', 16: 'Cotistas',
    41: 'Despesas', 603: 'Despesas', 156: 'Despesas', 158: 'Despesas', 159: 'Despesas', 54: 'Despesas', 48: 'Despesas',
    881: 'Ajuste de saldo',
    251: 'Saldo (excluido)',
}
# MTTP adicionais que aparecem so no vcra do FIDC (RegrasFIDC)
REGRAS_MTTP_FIDC = {
    84: 'Rendimentos', 92: 'Rendimentos', 86: 'Amortizações',
    93: 'Termo (neutro)', 94: 'Termo (neutro)', 99: 'Termo (neutro)', 88: 'Termo (neutro)',
    889: 'Despesas', 31: 'Despesas',
}
CATEGORIAS_FUNDO = {'Cotistas', 'Despesas', 'Ajuste de saldo'}     # ID = FUNDO (nao pertencem a um ativo)
MTTP_APORTE = {43, 919, 951}          # aportes de cotistas (KPI)
MTTP_DISTRIB = {170, 172, 16}         # distribuicoes a cotistas (KPI)

# 5B. De-para ticker do vcra -> ID da linha. A chave "TICKER|MTTP" vale antes da chave "TICKER".
MAPA_TICKER = {
    'DEBNC GCB SEC': 'VEII24',
    'SIALTITU': FUNDO_PM,
    'NULL|965': FUNDO_PM,                 # R11: amortizacao sem ticker e do FIDC Altitude PM
    '59264': 'ITAUTITLISSUB',
    '57740': 'FICFI57740',
    '54582': 'ZERARF54582',
    '58877': 'VERFIM58877',
    'CB056055': 'caixa_eur',
    'C/C-EUR': 'caixa_eur',
}
# Resolvido automaticamente (e auditado): ticker contendo TESOURO -> TPF; ticker == ID conhecido; sufixo numerico unico.

# Linhas de caixa do FIM (valor = posicao; fluxo e resultado proprios - R8)
CAIXA_IDS = {
    'FICFI57740': 'Dolomitas Centralizador (cota)',
    'ZERARF54582': 'Itaú Zeragem',
    'VERFIM58877': 'Vértice Cash Enhanced IP FIF CP',
    'TPF': 'Títulos públicos e compromissadas (FIM)',
    'caixa_eur': 'Caixa EUR',
}
# Regra de MTM das linhas de caixa: ativos da posicao (curinga * permitido) somados na linha. (R6)
MTM_CAIXA = {
    'FICFI57740': ['FICFI57740'],      # R10: CaixaCPROutros NAO entra no Caixa; vai para 'Saldos do fundo'
    'ZERARF54582': ['ZERARF54582'],
    'VERFIM58877': ['VERFIM58877'],
    'TPF': ['BRSTN*', 'OVERPRE*'],
    'caixa_eur': ['caixa_eur'],
}
ATIVOS_EXCLUIR = {'HAPV18'}
TICKERS_EXCLUIR = {'HAPV18'}
ID_CAIXA_BRL = 'caixa_brl'
ORDEM_CLASSES = ['Crédito – FIDC', 'Crédito – FIDC/Fiagro', 'Crédito – Debênture', 'Crédito – Debênture/NC',
                 'Fundos investidos']
PRIMARIO_MANUAL = {'DC26000003G91X'}
CLASSE_OVERRIDE: dict[str, str] = {}      # excecoes manuais: {'ID': 'Classe'}
ROTULO_PM = 'via FIDC Altitude PM'
ROTULO_DIRETO = 'Direto'

REGRAS_TEXTO = [
    ('R1', 'Perspectiva: tudo é medido pelo caixa do Altitude FIM. A fonte dos fluxos é o vcra (movimento efetivo da tesouraria). Boletas só geram fluxo para o FIDC Altitude PM (explodido), e servem de atributo (grupo econômico, indexador, taxa de emissão) para os demais.'),
    ('R2', 'Data base = última data com posição válida (D-1), ou a última até --data AAAA-MM-DD (mesmo que --ate). Só entram fluxos com data ≤ data base. '
           'Seletor de data da aba Carteira: o script também calcula a carteira em outras datas (todo dia com posição nos últimos '
           + str(SNAP_MESES) + ' meses antes da data base e o último dia com posição de cada mês desde o início do fundo), com as mesmas regras, como se a data base fosse '
           'aquela: fluxos até a data, MTM da posição do dia (regra do zero, R6), participação do FIDC do dia, curva e TIRs até a data. Grupo, emissor e taxas são os da data base. '
           'As outras abas ficam na data base.'),
    ('R3', 'Cada lançamento do vcra é classificado pelo MTTP_CD (tabela 5A). Saldos (MTTP 251) não são fluxo. Nenhum lançamento pode ficar sem categoria ou sem ativo (checagem).'),
    ('R4', 'Fluxos de ativos são atribuídos à linha pelo ticker do vcra (tabela 5B), porque o vcra não usa o código IAM.'),
    ('R5', 'Sinais na ótica do fundo: negativo = saída de caixa; positivo = entrada. Desembolso total = aporte primário + compra secundário (Vendas ficam em coluna própria). Aplicação em cotas de fundo (MTTP 121) = aporte primário, mesmo sem IPO na boleta (emissão de cotas, inclusive aportes posteriores). Compra de título (MTTP 01 / boletas do FIDC) = aporte primário só se a boleta for IPO; senão, compra secundária, salvo DC26000003G91X (primário). IOF é custo de aquisição. Valor retornado = vendas + amortização + juros recebidos.'),
    ('R6', 'MTM = total_nav_moeda_fundo da posição na data base: posição direta do FIM + posição do FIDC Altitude PM × participação do FIM no FIDC. Fundos investidos são avaliados pela cota. '
           'Regra do zero (vale para cada ativo, no FIM direto e no FIDC Altitude PM, em qualquer data exibida): se o total_nav_moeda_fundo do ativo vem 0 '
           + ('ou o ativo some da posição ' if ZERO_INCLUI_AUSENTE else '') + 'nesse dia, usa-se o valor da data de posição anterior da mesma fonte; se o anterior também for 0'
           + (' ou ausente' if ZERO_INCLUI_AUSENTE else '') + ', fica 0 (um passo só, nunca encadeia). '
           'Proteção: não se revive a posição se houve venda, resgate, amortização ou compra do ativo entre a data anterior e o dia (livro de fluxos ou boletas '
           'de VIEW_FUNDOS_OPERACOES, pela data de operação ou de liquidação): aí o 0 é real (a posição acabou ou mudou) e fica 0, com alerta. '
           'O valor revivido aparece com ⚠ "MTM estimado" (data usada no tooltip), entra no MTM, nos totais, na TIR (indicativa) e no % PL. '
           'O PL e a participação do FIM no FIDC continuam os da fonte; a diferença vai para "Saldos do fundo" como contrapartida do MTM estimado, '
           'e as checagens de PL e da explosão do FIDC descontam essa contrapartida.'),
    ('R7', 'FIDC Altitude PM explodido: fluxos = boletas do FIDC (data da liquidação) × participação; cupons (MTTP 84/92) e amortizações de principal (MTTP 86) do vcra do FIDC são atribuídos à debênture pelo "Op:" do lote de compra, e cada lote é ligado à boleta de mesmo valor ou à boleta que é a soma de 2 a 5 lotes do mesmo dia (ex.: CGEE23 = L192170 + L192171). Compras e vendas do vcra são cobertas pelas boletas (sem dupla contagem).'),
    ('R8', 'Fundos de caixa (Zeragem, Dolomitas, Vértice), títulos públicos / compromissadas e caixa EUR têm fluxo e resultado próprios.'),
    ('R9', 'Ajuste inferido: quebra entre o saldo de abertura do dia e o fechamento anterior (vcra), acima do limite e compatível com a variação da posição de um fundo de caixa, pode gerar um ajuste inferido, não uma operação confirmada. Aparece marcada como INFERIDO e pode ser desligada (--sem-inferidos).'),
    ('R10', 'CaixaCPROutros não entra no Caixa nem em nenhum ativo: fica em "Saldos do fundo" (linha "CPR outros"), com alerta quando passa do limite. Costuma ser resgate/aplicação em trânsito ou posição que sumiu da fonte; o PL continua fechando.'),
    ('R11', 'Amortização sem ticker (MTTP 965) é atribuída ao FIDC Altitude PM (tabela 5B, chave NULL|965).'),
    ('R12', 'TIR = XIRR dos fluxos da linha com o MTM na data base como fluxo final, com o tempo medido em anos na convenção BASE_TIR: 252 dias úteis (padrão; é a convenção de CDI, pré e IPCA+ no Brasil e a mesma da curva) ou 365 dias corridos (XIRR do Excel). Sem capital investido, "–". Com menos de ' + str(DIAS_CURTOS) + ' dias corridos entre o 1º fluxo e a data base a anualização recebe aviso.'),
    ('R13', 'Benchmark CDI por PME: cada fluxo é capitalizado pelo CDI diário (indices, pnl_perc) da data do fluxo (inclusive) até a data base (exclusive). Spread = (1+TIR)/(1+TIR CDI)−1, com as duas TIRs na mesma base (BASE_TIR).'),
    ('R14', 'DPI = retornado ÷ investido; TVPI = (retornado + MTM) ÷ investido; % PL = MTM ÷ PL do fundo na data base.'),
    ('R15', 'Retorno alvo (pontos percentuais ÷ 100, exibido com o indexador do ativo): ALVO_MANUAL (CDI+, ou o indexador informado) > spread da posição explodida (último valor ≠ 0) > spread de VIEW_FUNDOS_DADOS_ATIVOS; valores acima de 50% viram "verificar". O spread segue o indexador do ativo: IPCA+ usa spread_ipca; CDI+ usa spread_cdi; PRE (que só tem referência em CDI) usa spread_cdi e aparece como CDI+. Nunca se troca um pelo outro: IPCA+ sem spread_ipca fica em branco, com alerta. ALVO_MANUAL aceita (valor, indexador); sem indexador vale CDI+. O retorno alvo é editável no HTML (R21). Carrego = o mesmo spread, sem o ALVO_MANUAL: é uma referência editável no HTML. Taxa de emissão = CADASTRO_ATIVOS_CE (÷100) ou FUNDOS_CADASTRO_ATIVOS, só se plausível (0 a 40%); sem cadastro, média ponderada das boletas de IPO com taxa. Indexador da taxa de emissão = o do cadastro. Grupo econômico, emissor e ticker vêm das boletas/cadastro (grafias iguais ignorando maiúsculas e pontuação são unificadas).'),
    ('R16', 'Saldo na curva: debêntures e CRs usam a taxa de emissão (CDI+: CDI diário × (1+taxa)^(du/252); IPCA+: IPCA(base)/IPCA(fluxo) × (1+taxa)^(du/252); PRE: (1+taxa)^(du/252)); sem taxa de emissão a curva = MTM e a linha fica marcada, sem TIR s/ MTM. FIDCs, fiagros e fundos usam a cota do administrador: curva = MTM, e TIR s/ MTM e CDI+ s/ MTM são iguais às c/ MTM. Se o retorno alvo de um ativo for editado no HTML, a curva dele passa a usar o valor editado (R21).'),
    ('R17', 'Ponte: resultado da carteira + despesas pagas + ajustes + despesas provisionadas + diferenças de caixa = PL − fluxo líquido dos cotistas. A diferença deve ser 0.'),
    ('R18', 'Fora do escopo: boletas de câmbio (FX_*) e boletas dentro de fundos investidos, que não movimentam o caixa do FIM.'),
    ('R23', 'Cache dos dados brutos (SQL): vcra, operações, posições e índices ficam guardados em disco; a cada execução só os últimos CACHE_JANELA_DIAS dias (padrão 7) são consultados de novo e comparados com o que estava guardado (alterações na janela vão para o log). A cada CACHE_COMPLETO_DIAS (7) tudo é recarregado, para pegar lançamentos retroativos. Cadastro e taxas valem CACHE_TTL_HORAS (12 h) e só os ativos novos são consultados. --cache so não usa SQL; --cache recarregar refaz tudo; --cache off ignora o cache; --verificar-cache confere contagem e soma do trecho antigo no SQL. O resultado com cache é o mesmo da carga completa (testado linha a linha). A taxa de emissão e o spread de VIEW_FUNDOS_DADOS_ATIVOS agora vêm de consultas simples montadas em pandas (a consulta única com OUTER APPLY levava ~40 min).'),
    ('R22', 'Convenção de tempo (pesquisa): no Brasil, CDI, Selic, taxas pré e spreads de debêntures (DI + x%, IPCA + x%) são taxas anuais na base 252 dias úteis (ANBIMA, B3 e Banco Central, p.ex. Circular 3.850), e a ANBIMA desconta fluxos de CRI/debênture IPCA+ em 252 DU. O XIRR do Excel usa 365 dias corridos. Por isso a TIR e o CDI+ saem em base 252 por padrão: ficam comparáveis ao spread contratado e coerentes com a curva (R16), que já capitaliza em du/252. Em 365 o resultado é o do XIRR da planilha (--base-tir 365). As duas bases diferem pouco na média (252 du ≈ 365 dias corridos), mas divergem em períodos com muitos feriados.'),
    ('R19', 'Caixa é um ativo único: caixa do FIM (Zeragem, Vértice Cash Enhanced, títulos públicos/compromissadas, EUR, BRL), caixa do FIDC Altitude PM × participação e Dolomitas (só a cota), sem explodir. Saldos do fundo (despesas pagas e provisionadas, IOF retido, ajustes, CPR outros e diferenças de caixa) fecha o TOTAL com o PL.'),
    ('R20', 'Início da posição = data do primeiro desembolso do ativo no livro do FIM (aporte primário ou compra secundário; no FIDC, a data de liquidação da primeira boleta de compra). Sem compra no livro, vale o primeiro fluxo. O livro só vai até o início do fundo (INICIO): ativo que já estava na carteira antes disso e nunca teve compra no livro fica sem data ("–").'),
    ('R21', 'Retorno alvo e carrego são editáveis no HTML em pontos percentuais. Alvo editado tem prioridade na curva; carrego não altera a curva. Taxa de emissão é informativa e não pode ser editada no HTML. As edições de alvo e carrego são locais e entram no Excel exportado.'),
]


# ======================================================================================
# 3. UTILITARIOS
# ======================================================================================
def _norm_cols(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df.columns = [str(c).strip() for c in df.columns]
    return df.mask(df.isin(['NULL', 'None', '']))


def _dt(s: pd.Series) -> pd.Series:
    """Datas de qualquer origem (datetime, '2026-08-07', '2026-08-07 00:00:00', misturadas) sem virar NaT em silencio."""
    a = pd.to_datetime(s, errors='coerce', format='ISO8601')
    if a.isna().sum() == s.isna().sum():
        return a
    b = pd.to_datetime(s, errors='coerce', format='mixed')
    return b if b.isna().sum() < a.isna().sum() else a


def brl(x: float, d: int = 2) -> str:
    """Formato brasileiro: 1.234.567,89"""
    return f'{x:,.{d}f}'.replace(',', 'X').replace('.', ',').replace('X', '.')


def _sid(v) -> str | None:
    """Texto de identificador: 59264.0 -> '59264'; NaN/NULL -> None."""
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return None
    s = str(v).strip()
    return None if s.upper() in {'', 'NULL', 'NAN', 'NONE'} else re.sub(r'\.0$', '', s)


def _casa(padrao: str, valor: str) -> bool:
    """Curinga '*' no fim (LIKE 'x%')."""
    return str(valor).startswith(padrao[:-1]) if padrao.endswith('*') else str(valor) == padrao


def _indexador(v) -> str:
    """Indexador normalizado: 'Pré', 'PREFIXADO' -> PRE; 'CDI +' -> CDI+; '% CDI' -> %CDI."""
    v = str(v).strip().upper().replace(' ', '')
    return {'PRÉ': 'PRE', 'PREFIXADO': 'PRE', 'PRE-FIXADO': 'PRE', 'DI+': 'CDI+', '%DI': '%CDI'}.get(v, v)


def _ix(v):
    s = _sid(v)
    return _indexador(s) if s else None


def _num_texto(x):
    try:
        return None if x is None or (isinstance(x, float) and np.isnan(x)) else float(str(x).replace(',', '.'))
    except (TypeError, ValueError):
        return None


def _al(nivel, titulo, texto, ids=()) -> dict:
    """Alerta; ids = ativos a que ele se refere (a pagina liga o alerta a esses ativos, sem procurar o id no texto)."""
    return dict(nivel=nivel, titulo=titulo, texto=texto, ids=sorted(set(ids)))


def _msg(e, n=200) -> str:
    return (str(e).strip().splitlines() or [type(e).__name__])[0][:n]


_RE_TK = (re.compile(r'\[([^\]]+)\]'), re.compile(r'^(\S+)\s+-\s+'), re.compile(r'^IOF\s+.*?\s(\S+)$', re.I))


def ticker_do_vcra(ds) -> str | None:
    """Ticker do lançamento do vcra: [colchetes] > 'TICKER - ...' > 'IOF ... TICKER'."""
    s = str(ds).strip()
    m = _RE_TK[0].search(s)
    if m:
        return m.group(1).strip()
    m = _RE_TK[1].match(s) or _RE_TK[2].match(s)
    return m.group(1) if m else None


def op_do_vcra(ds) -> str:
    """Chave da operacao ('Op: G270867 ...' -> 'G270867'), sem sufixo de perna (A, A1, V1)."""
    m = re.search(r'Op:\s*(\S+)', str(ds))
    t = m.group(1) if m else ''
    return t[:-2] if t[-2:] in ('A1', 'V1') else t[:-1] if t.endswith('A') else t


def _try_retry():
    try:
        from sql_func import try_retry
    except ModuleNotFoundError as e:
        if e.name != 'sql_func':
            raise
        from Funcoes.sql_func import try_retry
    return try_retry


def _csv_gz(df: pd.DataFrame, arq: Path, **kw) -> None:
    """CSV gzip nivel 1 (o conteudo descomprimido e o mesmo do nivel 9 padrao, gravado ~5x mais rapido)."""
    df.to_csv(arq, index=False, encoding='utf-8', compression={'method': 'gzip', 'compresslevel': 1, 'mtime': 0}, **kw)


# ======================================================================================
# 4. CARGA DE DADOS: xlsx (extratos da planilha), SQL (somente leitura, com cache) e replay
# ======================================================================================
NOMES_DADOS = ('vcra_fim', 'vcra_pm', 'ops', 'pos_fim', 'pos_pm', 'indices', 'taxas', 'cadastro', 'ratings_altitude', 'duration_altitude')
ABAS_XLSX = {'vcra_fim': 'vcra', 'vcra_pm': 'vcra altitude pm', 'ops': 'trades', 'pos_fim': 'posicao',
             'pos_pm': 'posicao altitude pm', 'indices': 'indices', 'taxas': 'taxas'}


def carregar_xlsx(caminho: Path) -> dict:
    """Le os mesmos extratos que alimentam a planilha (cabecalho na linha 2, coluna B)."""
    dados = {}
    for chave, aba in ABAS_XLSX.items():
        df = pd.read_excel(caminho, sheet_name=aba, header=1, dtype=object)
        dados[chave] = _norm_cols(df.loc[:, ~df.columns.astype(str).str.startswith('Unnamed')])
        LOG.info('XLSX | %s: %s linhas', aba, len(df))
    dados['cadastro'] = pd.DataFrame()           # atributos vem das proprias boletas na planilha
    return dados


def ler_snapshot(pasta: Path) -> dict:
    dados = {}
    for n in NOMES_DADOS:
        arq = pasta / f'{n}.csv.gz'
        dados[n] = _norm_cols(pd.read_csv(arq, dtype=object, keep_default_na=False)) if arq.exists() else pd.DataFrame()
        if not arq.exists() and n not in ('ratings_altitude', 'duration_altitude'):
            LOG.warning('Snapshot sem %s', n)
    return dados


def _texto(df) -> pd.DataFrame:
    """Qualquer DataFrame vira texto (a mesma representacao do snapshot em disco): dado novo e dado do cache ficam iguais."""
    if df is None or len(df.columns) == 0:
        return pd.DataFrame()
    return pd.read_csv(io.StringIO(df.to_csv(index=False)), dtype=object, keep_default_na=False)


def _hash(txt: str) -> str:
    return hashlib.sha1(re.sub(r'\s+', ' ', txt).strip().encode('utf-8')).hexdigest()[:16]


def pasta_cache(cli: Path | None = None) -> Path:
    """--cache-dir > CARTEIRA_CACHE_DIR > CE_DADOS_DIR/cache_carteira_altitude > PASTA/cache."""
    ce = os.environ.get('CE_DADOS_DIR')
    return Path(cli or os.environ.get('CARTEIRA_CACHE_DIR') or (Path(ce) / 'cache_carteira_altitude' if ce else PASTA / 'cache'))


class CacheDados:
    """Cache em disco dos extratos brutos (R23): <pasta>/<nome>.csv.gz (texto) + manifesto.json.
    Series por data: a cada execucao so a janela final (janela dias) volta ao SQL; a cada completo_dias tudo e recarregado.
    Tabelas por ativo: valem ttl_horas e so os ativos novos sao consultados.
    Modos: auto | so (sem SQL) | recarregar (ignora e refaz) | off (nao le nem grava)."""

    def __init__(self, pasta, modo='auto', janela=CACHE_JANELA_DIAS, completo_dias=CACHE_COMPLETO_DIAS,
                 ttl_horas=CACHE_TTL_HORAS, verificar=False):
        if modo not in ('auto', 'so', 'recarregar', 'off'):
            raise ValueError(f'modo de cache invalido: {modo}')
        self.modo, self.janela, self.completo, self.ttl, self.verificar = modo, int(janela), int(completo_dias), float(ttl_horas), bool(verificar)
        self.pasta = Path(pasta) if pasta else None
        self.ativo = modo != 'off' and self.pasta is not None
        self.man, self.resumo = {}, []
        if self.ativo:
            self.pasta.mkdir(parents=True, exist_ok=True)
            arq = self.pasta / 'manifesto.json'
            if arq.exists():
                try:
                    self.man = json.loads(arq.read_text(encoding='utf-8'))
                except (OSError, ValueError):
                    LOG.warning('CACHE | manifesto ilegivel em %s: o cache sera refeito', arq)

    def _ler(self, nome, hash_, ini):
        """DataFrame (texto) do cache, se compativel com a consulta atual; senao None."""
        m = self.man.get(nome)
        if not self.ativo or self.modo not in ('auto', 'so') or not m or not (self.pasta / f'{nome}.csv.gz').exists():
            return None
        if m.get('hash') != hash_ or m.get('ini') != ini:
            LOG.info('CACHE | %s: a consulta mudou desde a ultima carga; carregando tudo de novo', nome)
            return None
        try:
            df = pd.read_csv(self.pasta / f'{nome}.csv.gz', dtype=object, keep_default_na=False)
        except Exception as e:                                              # noqa: BLE001
            LOG.warning('CACHE | %s ilegivel (%s); carregando tudo de novo', nome, e)
            return None
        if list(df.columns) != m.get('colunas'):
            LOG.warning('CACHE | %s: colunas do arquivo diferem do manifesto; carregando tudo de novo', nome)
            return None
        return df

    def _fim(self, nome, df, res, mudou, t0, n_cache, n_sql, info, **meta):
        """Grava o arquivo (so se mudou) e a entrada do manifesto (que vai ao disco em salvar()); registra o resumo; devolve res."""
        if self.ativo and self.modo != 'so':
            if mudou:
                arq = self.pasta / f'{nome}.csv.gz'
                _csv_gz(df, arq.with_name(arq.name + '.tmp'))
                os.replace(arq.with_name(arq.name + '.tmp'), arq)
            self.man[nome] = dict(colunas=list(df.columns), linhas=int(len(df)), carregado_em=datetime.now().isoformat(), **meta)
        self.resumo.append(dict(nome=nome, linhas=len(res), cache=n_cache, sql=n_sql, info=info, seg=round(time.time() - t0, 1)))
        return res

    def salvar(self):
        if self.ativo and self.modo != 'so':
            mf = self.pasta / 'manifesto.json'
            mf.with_name('manifesto.json.tmp').write_text(json.dumps(self.man, indent=1, ensure_ascii=False), encoding='utf-8')
            os.replace(mf.with_name('manifesto.json.tmp'), mf)

    def _consultar(self, nome, sql_de, selects, rodar, inicio=0):
        """Primeira variante de colunas que o SQL aceita (comeca pela que funcionou da ultima vez). -> (DataFrame texto, sql, variante)."""
        ultimo = None
        for k in list(range(inicio, len(selects))) + list(range(inicio)):
            cols, aviso = selects[k]
            q = sql_de(cols)
            try:
                return _texto(rodar(nome, q)), q, k
            except Exception as e:                                         # noqa: BLE001 - coluna inexistente, etc.
                ultimo = e
                LOG.warning('SQL | %s indisponivel com estas colunas: %s', nome, _msg(e))
                if aviso:
                    LOG.warning('%s', aviso)
        raise ultimo

    def _so(self, nome, cache):
        if cache is None:
            raise RuntimeError(f'CACHE | {nome}: nao ha cache valido; rode uma vez sem --cache so')
        return self.man[nome]

    # ---------------------------------------------------------------- series por data
    def serie(self, nome, col_data, col_valor, ini, ate, consulta, selects, rodar):
        """consulta(colunas, a, b) -> SQL com a <= data < b. Devolve (DataFrame texto de [ini, ate], consulta usada)."""
        t0, agora = time.time(), datetime.now()
        ini_ts, fim = pd.Timestamp(ini), pd.Timestamp(ate) + pd.Timedelta(days=1)
        h = _hash(consulta('*', '@INI', '@FIM'))
        cache = self._ler(nome, h, str(ini))
        m = self.man.get(nome, {})
        completa, query, n_cache, n_sql, mudou, sel = agora.isoformat(), '(cache)', 0, 0, False, m.get('sel', 0)
        if cache is not None and self.modo == 'auto' and (agora - datetime.fromisoformat(m['carga_completa_em'])).days >= self.completo:
            LOG.info('CACHE | %s: ultima carga completa ha mais de %s dias; carregando tudo de novo', nome, self.completo)
            cache = None
        dc = _dt(cache[col_data]) if cache is not None and len(cache) else None
        dmax = dc.max() if dc is not None else pd.NaT
        if self.modo == 'so':
            completa = self._so(nome, cache)['carga_completa_em']
            df, n_cache, info = cache, len(cache), 'somente cache'
        elif cache is not None and pd.notna(dmax) and pd.Timestamp(ate) < dmax - pd.Timedelta(days=self.janela):
            df, n_cache, info, completa = cache, len(cache), 'data base antiga: tudo do cache', m['carga_completa_em']
        else:
            novo = None
            if cache is not None and pd.notna(dmax):
                desde = max(ini_ts, min(pd.Timestamp(ate), dmax) - pd.Timedelta(days=self.janela))
                if self.verificar and desde > ini_ts and not self._verificar(nome, consulta, col_data, col_valor, cache, dc, ini_ts, desde, rodar):
                    cache = None
                else:
                    novo, query, sel = self._consultar(nome, lambda c: consulta(c, desde.date(), fim.date()), selects, rodar, sel)
                    if list(novo.columns) != list(cache.columns):
                        LOG.warning('CACHE | %s: as colunas da consulta mudaram; carregando tudo de novo', nome)
                        novo = None
            if novo is not None:
                novo[col_data] = _dt(novo[col_data]).dt.strftime('%Y-%m-%d').fillna('')
                dn, fora, jan = _dt(novo[col_data]), (dc < desde) | (dc >= fim), (dc >= desde) & (dc < fim)
                ca = Counter(cache[jan].itertuples(index=False, name=None))
                cn = Counter(novo[dn <= dmax].itertuples(index=False, name=None))
                sumiram, apareceram, n_novos = sum((ca - cn).values()), sum((cn - ca).values()), int((dn > dmax).sum())
                if sumiram or apareceram:
                    LOG.warning('CACHE | %s: a janela %s a %s mudou no SQL desde a ultima carga: %s linhas sumiram/foram alteradas, %s apareceram '
                                '(alem de %s de dias novos). Se algo estiver estranho nas checagens, rode com --cache recarregar.',
                                nome, desde.date(), ate, sumiram, apareceram, n_novos)
                df = pd.concat([cache[fora], novo], ignore_index=True)
                n_cache, n_sql, mudou, completa = int(fora.sum()), len(novo), True, m['carga_completa_em']
                info = f'janela desde {desde.date()}; dias novos: {n_novos} linhas; janela conferida: {int(jan.sum())} linhas, alteradas {max(sumiram, apareceram)}'
            else:
                df, query, sel = self._consultar(nome, lambda c: consulta(c, ini, fim.date()), selects, rodar)
                df[col_data] = _dt(df[col_data]).dt.strftime('%Y-%m-%d').fillna('')
                n_sql, mudou, info = len(df), True, 'carga completa'
        d = _dt(df[col_data])
        if mudou:
            o = np.argsort(d.fillna(pd.Timestamp.min).to_numpy(), kind='stable')
            df = df.assign(**{col_data: d.dt.strftime('%Y-%m-%d').fillna('')}).iloc[o].reset_index(drop=True)
            d = d.iloc[o].dt.normalize().reset_index(drop=True)
        return self._fim(nome, df, df[(d >= ini_ts) & (d < fim)].reset_index(drop=True), mudou, t0, n_cache, n_sql, info, hash=h, ini=str(ini),
                         carga_completa_em=completa, max_data=(str(d.max().date()) if d.notna().any() else ''), sel=sel), query

    def _verificar(self, nome, consulta, col_data, col_valor, cache, dc, ini_ts, desde, rodar) -> bool:
        """--verificar-cache: contagem e soma do trecho antigo no SQL contra o cache."""
        r = rodar(nome + ' (verificacao)', consulta(f'COUNT(*) AS n, SUM(CAST({col_valor} AS float)) AS s', ini_ts.date(), desde.date()))
        n_s, s_s = int(r['n'].iloc[0]), float(r['s'].iloc[0] or 0.0)
        ant = cache[(dc >= ini_ts) & (dc < desde)]
        s_c = float(pd.to_numeric(ant[col_valor], errors='coerce').sum())
        ok = n_s == len(ant) and abs(s_s - s_c) <= 1e-6 + 1e-8 * max(abs(s_s), abs(s_c))
        LOG.log(logging.INFO if ok else logging.WARNING, 'CACHE | %s: verificacao do trecho antigo (%s a %s): SQL %s linhas / %.2f | cache %s linhas / %.2f -> %s',
                nome, ini_ts.date(), desde.date(), n_s, s_s, len(ant), s_c, 'confere' if ok else 'DIVERGE; recarregando tudo')
        return ok

    # --------------------------------------------------------------- tabelas por ativo
    def estatico(self, nome, ids, consulta, selects, rodar, col_id='codigo_IAM_ativo'):
        """consulta(lista_sql_de_ids, colunas) -> SQL. Devolve (DataFrame texto com os ids pedidos, consulta usada)."""
        t0, agora = time.time(), datetime.now()
        ids = sorted({i for i in ids if i})
        if not ids:
            return pd.DataFrame(), '(sem ativos)'
        lista = lambda xs: ', '.join("'" + i.replace("'", "''") + "'" for i in xs)       # noqa: E731
        h = _hash(consulta("'@IDS'", '*'))
        cache = self._ler(nome, h, None)
        m = self.man.get(nome, {})
        completa, query, info, n_cache, n_sql, mudou, ids_ok, sel = agora.isoformat(), '(cache)', '', 0, 0, False, ids, m.get('sel', 0)
        if self.modo == 'so':
            completa = self._so(nome, cache)['carga_completa_em']
            df, n_cache, info = cache, len(cache), 'somente cache'
            falt = set(ids) - set(m.get('ids', []))
            if falt:
                LOG.warning('CACHE | %s: %s ativo(s) nao estao no cache e ficam sem dados: %s', nome, len(falt), ', '.join(sorted(falt)[:8]))
            ids_ok = m.get('ids', [])
        else:
            fresco = cache is not None and self.modo == 'auto' and agora - datetime.fromisoformat(m['carga_completa_em']) < timedelta(hours=self.ttl)
            if cache is not None and self.modo == 'auto' and not fresco:
                LOG.info('CACHE | %s: cache vencido (validade %s h); consultando todos os ativos de novo', nome, self.ttl)
            if fresco:
                ja = set(m.get('ids', []))
                novos = [i for i in ids if i not in ja]
                df, n_cache, info = cache, len(cache), 'tudo do cache'
                if novos:
                    novo, query, sel = self._consultar(nome, lambda c: consulta(lista(novos), c), selects, rodar, sel)
                    fresco = list(novo.columns) == list(cache.columns)
                    if fresco:
                        df, n_sql, mudou, info = pd.concat([cache[~cache[col_id].isin(novos)], novo], ignore_index=True), len(novo), True, f'{len(novos)} ativo(s) novo(s) consultado(s)'
                if fresco:
                    ids_ok, completa = sorted(ja | set(ids)), m['carga_completa_em']
            if not fresco:
                df, query, sel = self._consultar(nome, lambda c: consulta(lista(ids), c), selects, rodar)
                n_cache, n_sql, mudou, info = 0, len(df), True, f'carga completa ({len(ids)} ativos)'
        return self._fim(nome, df, df[df[col_id].isin(ids)].reset_index(drop=True) if col_id in df.columns else df, mudou, t0, n_cache, n_sql, info,
                         hash=h, ini=None, ids=ids_ok, carga_completa_em=completa, sel=sel), query


def montar_taxas(ids, ce: pd.DataFrame, cad: pd.DataFrame, dd: pd.DataFrame, fim_excl) -> pd.DataFrame:
    """Taxa de emissao, indexador e spreads por ativo (uma linha por id), em pandas sobre consultas simples:
      taxa_emissao = CADASTRO_ATIVOS_CE (x100; linha mais recente com taxa) > FUNDOS_CADASTRO_ATIVOS (ultimo valor_num);
      indexador    = o da mesma linha do CE > FUNDOS_CADASTRO_ATIVOS (ultimo valor_str);
      spread_dados(_ipca) = ultimo valor <> 0 de spread_cdi / spread_ipca em VIEW_FUNDOS_DADOS_ATIVOS (de INICIO ate a data base)."""
    out = pd.DataFrame({'codigo_IAM_ativo': list(ids)}).set_index('codigo_IAM_ativo')
    fim = pd.Timestamp(fim_excl)
    txt = lambda s: s.astype('string').str.strip().replace('', pd.NA)                     # noqa: E731

    def primeiro(df, ordem, asc):
        return df.sort_values(['codigo_IAM_ativo'] + ordem, ascending=[True] + asc, na_position='first', kind='mergesort') \
                 .drop_duplicates('codigo_IAM_ativo', keep='first').set_index('codigo_IAM_ativo')

    taxa = pd.Series(np.nan, index=out.index, dtype=float)
    ixd = pd.Series(pd.NA, index=out.index, dtype='object')
    if len(ce):
        c = ce.assign(data_emissao=_dt(ce['data_emissao']), taxa_emissao=pd.to_numeric(ce['taxa_emissao'], errors='coerce'), indexador=txt(ce['indexador']))
        c = primeiro(c[(c['data_emissao'] < fim) & c['taxa_emissao'].notna()], ['data_emissao', 'indexador', 'taxa_emissao'], [False, True, True])
        if len(c):
            taxa, ixd = c['taxa_emissao'].reindex(out.index), c['indexador'].astype(object).reindex(out.index)
    if len(cad):
        lg = cad[['codigo_IAM_ativo', 'campo', 'valor_str', 'valor_num', 'date_change']]
        lg = lg.assign(campo=lg['campo'].astype(str).str.strip().str.lower(), date_change=_dt(lg['date_change']),
                       valor_num=pd.to_numeric(lg['valor_num'], errors='coerce'), valor_str=txt(lg['valor_str']))
        lg = lg[lg['date_change'] < fim]
        lt = primeiro(lg[(lg['campo'] == 'taxa_emissao') & lg['valor_num'].notna()], ['date_change', 'valor_num'], [False, True])
        lx = primeiro(lg[(lg['campo'] == 'indexador') & lg['valor_str'].notna()], ['date_change', 'valor_str'], [False, True])
        if len(lt):
            taxa = taxa.fillna(lt['valor_num'].reindex(out.index))
        if len(lx):
            ixd = ixd.where(ixd.notna(), lx['valor_str'].astype(object).reindex(out.index))
    out['taxa_emissao'], out['indexador'] = taxa.round(6), ixd
    out['spread_dados'] = out['spread_dados_ipca'] = np.nan
    if len(dd):
        d = dd.assign(date=_dt(dd['date']))
        d = d[(d['date'] >= pd.Timestamp(INICIO)) & (d['date'] < fim)]
        for col, dest in (('spread_cdi', 'spread_dados'), ('spread_ipca', 'spread_dados_ipca')):
            if col in d.columns:
                v = pd.to_numeric(d[col], errors='coerce')
                s = d[v.notna() & (v != 0)].assign(_v=v)
                if len(s):
                    out[dest] = primeiro(s, ['date', '_v'], [False, True])['_v'].reindex(out.index).round(6)
    return out.reset_index()


def sql_snapshots(snapshot: Path, ate: date, cache: CacheDados | None = None, paralelo: int = 1) -> dict:
    """Consultas SOMENTE LEITURA (SELECT), todas limitadas por data, com cache em disco (R23). Duas ondas: as 6 series,
    depois as 5 tabelas por ativo (dependem dos ids da 1a onda). paralelo > 1 roda cada onda em threads."""
    cache = cache or CacheDados(None, 'off')
    fim_excl, ini = ate + timedelta(days=1), date.fromisoformat(INICIO)
    try_retry = _try_retry()

    def rodar(nome, query):
        LOG.info('SQL | %s', nome)
        bruto = try_retry(query, BANCO)
        if not isinstance(bruto, pd.DataFrame):
            raise RuntimeError(f'{nome}: SQL nao retornou DataFrame')
        return bruto

    def onda(tarefas):
        """{nome: funcao} -> {nome: resultado | excecao}, na ordem pedida."""
        def um(f):
            try:
                return f()
            except Exception as e:                                          # noqa: BLE001
                return e
        if paralelo > 1:
            with ThreadPoolExecutor(min(paralelo, 5)) as ex:
                return dict(zip(tarefas, ex.map(um, tarefas.values())))
        return {k: um(f) for k, f in tarefas.items()}

    def guardar(nome, df, query):
        """Snapshot da execucao (para replay); devolve o DataFrame normalizado."""
        (snapshot / f'{nome}.sql').write_text(str(query).strip(), encoding='utf-8')
        _csv_gz(df, snapshot / f'{nome}.csv.gz')
        LOG.info('OK | %s: %s linhas', nome, len(df))
        return _norm_cols(df)

    # ---------------- 1a onda: series por data
    q_vcra = lambda f: lambda c, a, b: f"SELECT {c} FROM dbo.VIEW_VCRADREC WHERE codigo_IAM_fundo = '{f}' AND DT >= '{a}' AND DT < '{b}'"   # noqa: E731
    q_pos = lambda f: lambda c, a, b: (f"SELECT {c} FROM dbo.VW_FUNDOS_POSICAO_EXPLODIDA_DOWN WHERE codigo_IAM_fundo = '{f}' "           # noqa: E731
                                       f"AND [date] >= '{a}' AND [date] < '{b}'")
    base_ops = 'date_operacao, date_liquidacao, codigo_IAM_fundo, codigo_IAM_ativo, tipo, exec_qt, exec_preco, exec_taxa, exec_financeiro, primario, indexador'
    cols_pos = '[date] AS [date], codigo_IAM_ativo, tipo, codigo_IAM_fundo, codigo_IAM_fundo_origem, total_nav_moeda_fundo, indexador, spread_cdi'
    sel_pos = [(cols_pos + ', spread_ipca', 'POSICAO | spread_ipca indisponivel em VW_FUNDOS_POSICAO_EXPLODIDA_DOWN: ativos IPCA+ ficam sem '
                                            'carrego/retorno alvo (o spread_cdi NAO e usado no lugar)'), (cols_pos, None)]
    series = {
        'vcra_fim': ('DT', 'VL', ini, q_vcra(FUNDO), [('codigo_IAM_fundo, DT, VL, DS, MTTP_CD', None)]),
        'vcra_pm': ('DT', 'VL', ini, q_vcra(FUNDO_PM), [('codigo_IAM_fundo, DT, VL, DS, MTTP_CD', None)]),
        'ops': ('date_liquidacao', 'exec_financeiro', ini,
                lambda c, a, b: (f"SELECT {c} FROM dbo.VIEW_FUNDOS_OPERACOES WHERE codigo_IAM_fundo IN ('{FUNDO}', '{FUNDO_PM}') "
                                 f"AND date_liquidacao >= '{a}' AND date_liquidacao < '{b}'"),
                [(base_ops + ', issuer, grupo_economico, grupo_economico_iam, ativo',
                  'OPS | colunas de atributos (issuer, grupo_economico...) indisponiveis na view; grupo e emissor virao so do cadastro'), (base_ops, None)]),
        'pos_fim': ('date', 'total_nav_moeda_fundo', ini, q_pos(FUNDO), sel_pos),
        'pos_pm': ('date', 'total_nav_moeda_fundo', ini, q_pos(FUNDO_PM), sel_pos),
        'indices': ('date', 'pnl_perc', (pd.Timestamp(INICIO) - pd.DateOffset(months=2)).date(),
                    lambda c, a, b: (f"SELECT {c} FROM dbo.FUNDOS_DADOS_INDICES WHERE codigo_IAM_indice IN ('CDI', 'IPCA') "
                                     f"AND [date] >= '{a}' AND [date] < '{b}'"),
                    [('[date] AS [date], codigo_IAM_indice, preco_limpo, pnl_perc', None)]),
    }
    r1 = onda({k: (lambda k=k, s=s: cache.serie(k, s[0], s[1], s[2], ate, s[3], s[4], rodar)) for k, s in series.items()})
    dados = {}
    for k, r in r1.items():
        if isinstance(r, Exception):
            cache.salvar()
            raise r
        dados[k] = guardar(k, *r)

    # ---------------- ativos de qualquer fonte -> cadastro; ativos que podem virar linha -> taxas, rating, duration
    tickers = {t for k in ('vcra_fim', 'vcra_pm') for t in dados[k]['DS'].map(ticker_do_vcra).dropna()}
    sid = lambda s: {_sid(x) for x in s.dropna()}                                            # noqa: E731
    ids = sorted(i for i in tickers | sid(dados['ops']['codigo_IAM_ativo']) | sid(dados['pos_fim']['codigo_IAM_ativo'])
                 | sid(dados['pos_pm']['codigo_IAM_ativo']) if i)
    pf, pp = dados['pos_fim'], dados['pos_pm']
    ids_tx = sid(dados['ops']['codigo_IAM_ativo']) | {t for t in tickers if re.fullmatch(r'[A-Za-z0-9_]+', t)}
    ids_tx |= {_sid(a) for a, t, o in zip(pf['codigo_IAM_ativo'], pf['tipo'], pf['codigo_IAM_fundo_origem']) if t in ('Fixed Income', 'Fund') and _sid(o) == FUNDO}
    ids_tx |= {_sid(a) for a, t in zip(pp['codigo_IAM_ativo'], pp['tipo']) if t in ('Fixed Income', 'Fund')}
    ids_tx = sorted(i for i in ids_tx if i and i != 'NULL' and not re.match(r'(OVERPRE|BRSTN)', i))
    sel_dd = 'codigo_IAM_ativo, [date] AS [date], TRY_CONVERT(decimal(19, 6), spread_cdi) AS spread_cdi'
    estaticos = {
        'cadastro': (ids, lambda l, c: (f"SELECT {c} FROM dbo.FUNDOS_CADASTRO_ATIVOS WHERE codigo_IAM_ativo IN ({l}) "
                                        f"AND campo IN ('indexador', 'taxa_emissao', 'issuer', 'grupo_economico', 'grupo_economico_ce', 'grupo_economico_iam', "
                                        f"'ativo', 'security_name', 'ticker_bolsa')"),
                     [('codigo_IAM_ativo, campo, valor_str, valor_num, date_change', None)]),
        'cadastro_ce': (ids_tx, lambda l, c: f"SELECT {c} FROM [{DB_CADASTRO}].[dbo].[CADASTRO_ATIVOS_CE] WHERE codigo_IAM_ativo IN ({l})",
                        [("codigo_IAM_ativo, data_emissao, TRY_CONVERT(decimal(28, 12), taxa_emissao) * 100 AS taxa_emissao, "
                          "NULLIF(LTRIM(RTRIM(indexador)), '') AS indexador", None)]),
        'dados_ativos': (ids_tx, lambda l, c: (f"SELECT {c} FROM dbo.VIEW_FUNDOS_DADOS_ATIVOS WHERE codigo_IAM_ativo IN ({l}) AND [date] >= '{INICIO}' "
                                               f"AND ({'TRY_CONVERT(decimal(19, 6), spread_cdi) <> 0' if 'ipca' not in c else 'TRY_CONVERT(decimal(19, 6), spread_cdi) <> 0 OR TRY_CONVERT(decimal(19, 6), spread_ipca) <> 0'})"),
                         [(sel_dd + ', TRY_CONVERT(decimal(19, 6), spread_ipca) AS spread_ipca',
                           'TAXAS | spread_ipca indisponivel em VIEW_FUNDOS_DADOS_ATIVOS: refazendo sem ele (IPCA+ nao usa spread_cdi)'), (sel_dd, None)]),
        'ratings_altitude': (ids_tx, lambda l, c: f"SELECT {c} FROM dbo.FUNDOS_CADASTRO_ATIVOS WHERE campo = 'rating_itau' AND codigo_IAM_ativo IN ({l})",
                             [('codigo_IAM_ativo, date_change, valor_str', None)]),
        'duration_altitude': (ids_tx, lambda l, c: (f"SELECT {c} FROM dbo.tbhh3003_anbima_debenture_mercado_secundario "
                                                    f"WHERE codigo_ativo IN ({l}) AND data_referencia >= '{INICIO}' "
                                                    "AND data_referencia < DATEADD(day, 1, CONVERT(date, GETDATE())) AND TRY_CONVERT(float, duration) > 0"),
                              [('codigo_ativo AS codigo_IAM_ativo, data_referencia AS [date], TRY_CONVERT(float, duration) AS duration_du', None)]),
    }
    r2 = onda({k: (lambda s=s, k=k: cache.estatico(k, s[0], s[1], s[2], rodar)) for k, s in estaticos.items()})
    cache.salvar()
    if isinstance(r2['cadastro'], Exception):
        raise r2['cadastro']
    cad, q = r2['cadastro']
    cad = cad[_dt(cad['date_change']) < pd.Timestamp(fim_excl)].reset_index(drop=True) if len(cad) else cad
    dados['cadastro'] = guardar('cadastro', cad, q)
    tab = {}
    for k, aviso in (('cadastro_ce', 'TAXAS | CADASTRO_ATIVOS_CE indisponivel (%s): taxa de emissao so do cadastro longo / boletas IPO'),
                     ('dados_ativos', 'TAXAS | VIEW_FUNDOS_DADOS_ATIVOS indisponivel (%s): sem o fallback de spread para posicoes zeradas'),
                     ('ratings_altitude', 'ATRIBUTOS | ratings_altitude indisponivel: %s'), ('duration_altitude', 'ATRIBUTOS | duration_altitude indisponivel: %s')):
        if isinstance(r2[k], Exception):
            LOG.warning(aviso, _msg(r2[k], 160))
        elif k in ('cadastro_ce', 'dados_ativos'):
            tab[k] = _norm_cols(r2[k][0]) if len(r2[k][0]) else r2[k][0]
        else:
            dados[k] = guardar(k, *r2[k])
    taxas = montar_taxas(ids_tx, tab.get('cadastro_ce', pd.DataFrame()), dados['cadastro'], tab.get('dados_ativos', pd.DataFrame()), fim_excl)
    (snapshot / 'taxas.sql').write_text('-- montada em pandas a partir de CADASTRO_ATIVOS_CE, FUNDOS_CADASTRO_ATIVOS e VIEW_FUNDOS_DADOS_ATIVOS (ver montar_taxas)', encoding='utf-8')
    _csv_gz(taxas, snapshot / 'taxas.csv.gz')
    dados['taxas'] = _norm_cols(taxas)
    LOG.info('TAXAS | %s ativos consultados (de %s no total), %s com taxa de emissao no cadastro', len(ids_tx), len(ids), int(taxas['taxa_emissao'].notna().sum()))
    for r in cache.resumo:
        LOG.info('CACHE | %-12s %6s linhas = %s do cache + %s do SQL | %s | %.1fs', r['nome'], r['linhas'], r['cache'], r['sql'], r['info'], r['seg'])
    return dados


# ======================================================================================
# 5. PREPARO DOS DADOS
# ======================================================================================
def preparar(dados: dict) -> dict:
    """Tipos, datas e identificadores normalizados. Nao altera os valores de origem."""
    D: dict = {}
    num = lambda s: pd.to_numeric(s, errors='coerce')                                       # noqa: E731
    for chave in ('vcra_fim', 'vcra_pm'):
        v = _norm_cols(dados[chave])
        v = v.assign(DT=_dt(v['DT']).dt.normalize(), VL=num(v['VL']), MTTP_CD=num(v['MTTP_CD']), DS=v['DS'].fillna('').astype(str))
        v['tk'] = [ticker_do_vcra(d) or 'NULL' for d in v['DS']]
        v = v[v['DT'].notna() & v['VL'].notna() & v['MTTP_CD'].notna()].reset_index(drop=True)
        v['MTTP_CD'] = v['MTTP_CD'].astype(int)
        D[chave] = v
    o = _norm_cols(dados['ops'])
    o['date_liquidacao'] = _dt(o['date_liquidacao']).dt.normalize()
    if 'ativo' in o.columns:                      # na planilha 'ativo' e o nome do instrumento
        o['ativo_nome'] = o['ativo']
    o = o.assign(ativo=o['codigo_IAM_ativo'].map(_sid), fundo=o['codigo_IAM_fundo'].map(_sid), tipo=o['tipo'].astype(str).str.strip().str.upper(),
                 exec_financeiro=num(o['exec_financeiro']), exec_taxa=num(o['exec_taxa']), primario=o['primario'].astype(str).str.strip().str.upper())
    D['ops'] = o[o['date_liquidacao'].notna() & o['ativo'].notna()].reset_index(drop=True)
    for chave in ('pos_fim', 'pos_pm'):
        p = _norm_cols(dados[chave])
        p = p.assign(date=_dt(p['date']).dt.normalize(), nav=num(p['total_nav_moeda_fundo']), ativo=p['codigo_IAM_ativo'].map(_sid),
                     origem=p['codigo_IAM_fundo_origem'].map(_sid), fundo=p['codigo_IAM_fundo'].map(_sid), tipo=p['tipo'].where(p['tipo'].notna(), None),
                     **{c: num(p[c]) for c in ('spread_cdi', 'spread_ipca') if c in p.columns})
        D[chave] = p
    ix = _norm_cols(dados['indices'])
    ix = ix.assign(date=_dt(ix['date']).dt.normalize(), preco_limpo=num(ix['preco_limpo']), pnl_perc=num(ix['pnl_perc']))
    D['indices'] = ix[ix['date'].notna()].reset_index(drop=True)
    for k in ('taxas', 'cadastro'):
        D[k] = _norm_cols(dados[k]) if len(dados.get(k, [])) else pd.DataFrame()
    for k in ('ratings_altitude', 'duration_altitude'):
        D[k] = dados.get(k, pd.DataFrame())
    return D


def data_base(D: dict, ate: date | None) -> pd.Timestamp:
    """R2: ultima data com posicao valida (tipo preenchido), limitada por --ate."""
    p = D['pos_fim']
    datas = p.loc[p['tipo'].notna() & p['nav'].notna(), 'date']
    if ate is not None:
        datas = datas[datas <= pd.Timestamp(ate)]
    if datas.empty:
        raise ValueError('Nenhuma posicao valida ate a data pedida')
    return datas.max()


def share_pm(D: dict, base: pd.Timestamp) -> float:
    """Participacao do FIM no FIDC Altitude PM (R6): posicao explodida do PM no FIM / PL do FIDC."""
    pf, pp = D['pos_fim'], D['pos_pm']
    num = pf.loc[(pf['date'] == base) & (pf['origem'] == FUNDO_PM), 'nav'].sum()
    den = pp.loc[pp['date'] == base, 'nav'].sum()
    return float(num / den) if den else 0.0


# ======================================================================================
# 6. ATRIBUTOS DOS ATIVOS (grupo, emissor, indexador, retorno alvo, taxa de emissao)
# ======================================================================================
def normalizar_taxa(n):
    """Taxa de emissao em PONTOS PERCENTUAIS -> decimal. Fora da faixa plausivel devolve (None, motivo); 0 = nao preenchido."""
    if n is None or n == 0:
        return None, None
    t = n / 100.0
    if not (TAXA_PLAUSIVEL[0] < t <= TAXA_PLAUSIVEL[1]):
        return None, f'taxa_emissao {brl(n)}% implausivel (aceita: {TAXA_PLAUSIVEL[0] * 100:.0f}% a {TAXA_PLAUSIVEL[1] * 100:.0f}%)'
    return t, None


def carregar_atributos_xlsx(caminho: Path) -> dict[str, dict[str, str]]:
    """xlsx curado com ticker, grupo economico e emissor: cabecalho procurado nas 10 primeiras linhas de cada aba."""
    out: dict[str, dict[str, str]] = {}
    try:
        xl = pd.ExcelFile(caminho)
    except Exception as e:                                   # noqa: BLE001
        LOG.warning('ATRIBUTOS | nao consegui abrir %s: %s', caminho, e)
        return out
    for aba in xl.sheet_names:
        raw = xl.parse(aba, header=None, dtype=object)
        for h in range(min(10, len(raw))):
            cols = [str(c).strip().lower() if pd.notna(c) else '' for c in raw.iloc[h]]
            achar = lambda *ps: next((k for p in ps for k, c in enumerate(cols) if p in c), None)   # noqa: E731
            kt, kg, ke = achar('ticker', 'codigo_iam', 'codigo iam', 'ativo'), achar('grupo'), achar('emissor', 'issuer')
            if kt is None or (kg is None and ke is None):
                continue
            for r in raw.iloc[h + 1:].itertuples(index=False):
                t = _sid(r[kt])
                if t:
                    d = out.setdefault(t, {})
                    for campo, k in (('grupo', kg), ('emissor', ke)):
                        if k is not None and _sid(r[k]):
                            d[campo] = _sid(r[k])
            break
    LOG.info('ATRIBUTOS | %s tickers lidos de %s', len(out), caminho.name)
    return out


CAMPOS_CADASTRO = {'issuer': ('emissor', 2), 'grupo_economico': ('grupo', 3), 'grupo_economico_ce': ('grupo', 4),
                   'grupo_economico_iam': ('grupo', 5), 'security_name': ('nome', 2), 'ativo': ('nome', 3), 'indexador': ('indexador', 4)}


def montar_atributos(D: dict, extra: dict | None = None) -> pd.DataFrame:
    """Uma linha por ID. Cada atributo escolhe a fonte de menor prioridade numerica (empate: primeira ocorrencia):
    manual(-1) > arquivo curado / ALVO_MANUAL(0) > cadastro e posicao explodida(1) > boleta e fallbacks(2+)."""
    cand: dict[str, dict] = {}
    seq = itertools.count()

    def put(i, campo, valor, prio):
        if i is None or valor is None or (isinstance(valor, float) and np.isnan(valor)) or valor == '':
            return
        c = cand.setdefault(i, {})
        if campo not in c or prio < c[campo][0]:                 # (prio, ordem) unico: o primeiro de menor prio vence
            c[campo] = (prio, next(seq), valor)

    def put_sp(i, tipo, pp, prio, fonte):                        # spread em pontos percentuais; zero = nao preenchido
        if i is not None and pp is not None and np.isfinite(pp) and pp != 0:
            put(i, 'sp_' + tipo, (pp / 100.0, fonte), prio)

    pf = D['pos_fim']
    for col, tipo in (('spread_cdi', 'cdi'), ('spread_ipca', 'ipca')):
        if col in pf.columns:
            s = pf[pf[col].notna() & pf[col].ne(0) & pf['ativo'].notna()].sort_values('date')
            for a, v in s.drop_duplicates('ativo', keep='last')[['ativo', col]].itertuples(index=False):
                put_sp(a, tipo, float(v), 1, f'{col} da posição explodida (VW_FUNDOS_POSICAO_EXPLODIDA_DOWN)')
    if 'indexador' in pf.columns:
        s = pf[pf['indexador'].notna() & pf['ativo'].notna()].sort_values('date')
        for a, v in s.drop_duplicates('ativo', keep='last')[['ativo', 'indexador']].itertuples(index=False):
            put(a, 'indexador', _ix(v), 3)
            put(a, 'ix_pos', _ix(v), 1)
    # cada (campo, prio) vem de uma so fonte: basta percorrer coluna a coluna, na ordem das linhas
    o, t = D['ops'], D['taxas']
    for col, campo, prio, f in (('grupo_economico', 'grupo', 1, _sid), ('grupo_economico_iam', 'grupo', 2, _sid), ('issuer', 'emissor', 1, _sid),
                                ('ativo_nome', 'nome', 1, _sid), ('indexador', 'indexador', 2, _ix)):
        for i, v in zip(o['ativo'], o[col]) if col in o.columns else ():
            put(i, campo, f(v), prio)
    ids_t = [_sid(i) for i in t['codigo_IAM_ativo']] if len(t) else []
    for col, campo, prio, f in (('taxa_emissao', 'taxa_emissao', 1, _num_texto), ('indexador', 'indexador', 1, _ix)):
        for i, v in zip(ids_t, t[col]) if col in t.columns else ():
            put(i, campo, f(v), prio)
    for col, tipo in (('spread_dados', 'cdi'), ('spread_dados_ipca', 'ipca')):
        for i, v in zip(ids_t, t[col]) if col in t.columns else ():
            put_sp(i, tipo, _num_texto(v), 2, f'spread_{tipo} de VIEW_FUNDOS_DADOS_ATIVOS')
    for i, v in zip(ids_t, t['retorno_alvo']) if 'retorno_alvo' in t.columns else ():
        if ra := _num_texto(v):                          # aba 'taxas' da planilha: 7.700.000 (÷1e8) ou 7,7 (÷100)
            put(i, 'alvo_legado', (ra / 1e8 if ra > 1e4 else ra / 100.0, 'aba taxas da planilha'), 3)
    c = D['cadastro']
    if len(c):
        c = c.assign(date_change=_dt(c['date_change'])).sort_values('date_change')
        c['v'] = [(nt if (nt := _num_texto(n)) is not None else _sid(s)) for n, s in zip(c['valor_num'], c['valor_str'])]
        for i, campo, v in c.dropna(subset=['v']).drop_duplicates(['codigo_IAM_ativo', 'campo'], keep='last')[['codigo_IAM_ativo', 'campo', 'v']].itertuples(index=False):
            if str(campo) in CAMPOS_CADASTRO:
                dest, prio = CAMPOS_CADASTRO[str(campo)]
                put(_sid(i), dest, _ix(v) if dest == 'indexador' else _sid(v), prio)
    for i in set(cand) | set(pf['ativo'].dropna()) | set(D['pos_pm']['ativo'].dropna()):
        for padrao, v in ALVO_MANUAL.items():
            if _casa(padrao, i):
                val, ixm = (v[0], _indexador(v[1])) if isinstance(v, (tuple, list)) else (v, 'CDI+')
                put(i, 'alvo_manual', (val / 100.0, ixm), 0)
                break
    for fonte, prio in ((extra or {}, 0), (ATRIBUTOS_MANUAIS, -1)):
        for i, d in fonte.items():
            for campo, v in d.items():
                put(i, campo, v, prio)
    linhas = {i: {campo: v[2] for campo, v in d.items()} for i, d in cand.items()}
    for d in linhas.values():
        ix = d.get('indexador')
        tipo, rot = ('ipca', 'IPCA+') if ix == 'IPCA+' else ('cdi', 'CDI+')       # PRE/%CDI/sem indexador: referencia em CDI
        sp, man, leg = d.get('sp_' + tipo), d.get('alvo_manual'), d.get('alvo_legado')
        if sp:
            d['carrego'], d['fonte_carrego'], d['carrego_ix'] = sp[0], sp[1], rot
        if man:
            d['retorno_alvo'], d['indexador_alvo'], d['fonte_retorno_alvo'] = man[0], man[1], f'manual (ALVO_MANUAL, {man[1]})'
        elif sp:
            d['retorno_alvo'], d['indexador_alvo'], d['fonte_retorno_alvo'] = sp[0], rot, sp[1]
        elif leg:
            d['retorno_alvo'], d['indexador_alvo'], d['fonte_retorno_alvo'] = leg[0], ix, leg[1]
        d['sem_spread_ipca'] = bool(ix == 'IPCA+' and not d.get('sp_ipca') and d.get('sp_cdi'))   # IPCA+ nunca usa spread_cdi
        d['alvo_manual_ix'] = man[1] if man else None
        for k in ('sp_cdi', 'sp_ipca', 'alvo_manual', 'alvo_legado'):
            d.pop(k, None)
    df = pd.DataFrame.from_dict(linhas, orient='index')
    for col in ('grupo', 'emissor', 'nome', 'indexador', 'retorno_alvo', 'fonte_retorno_alvo', 'indexador_alvo', 'carrego',
                'fonte_carrego', 'carrego_ix', 'taxa_emissao', 'ix_pos', 'sem_spread_ipca', 'alvo_manual_ix'):
        if col not in df:
            df[col] = None
    # grupos com a mesma grafia (ignorando maiusculas e pontuacao) viram um so, com a forma mais frequente
    chave = lambda g: re.sub(r'[^a-z0-9]', '', g.casefold())                               # noqa: E731
    cont: dict[str, Counter] = {}
    for g in df['grupo']:
        if isinstance(g, str):
            cont.setdefault(chave(g), Counter())[g] += 1
    forma = {k: max(v.items(), key=lambda kv: kv[1])[0] for k, v in cont.items()}
    df['grupo'] = [forma[chave(g)] if isinstance(g, str) else g for g in df['grupo']]
    return df


def taxa_e_alvo(row, ipo) -> tuple:
    """(retorno_alvo, taxa_emissao, avisos, fonte_emissao); retorno_alvo: float | 'verificar' | None. ipo = boletas IPO do ativo."""
    avisos, alvo, taxa, fonte = [], None, None, ''
    if row is not None and pd.notna(row.get('retorno_alvo')):
        p = float(row['retorno_alvo'])
        alvo = 'verificar' if p > 0.5 else p
        if alvo == 'verificar':
            avisos.append(f'retorno_alvo {brl(p * 100)}% fora da faixa (verificar na base)')
    if row is not None and pd.notna(row.get('taxa_emissao')):
        taxa, motivo = normalizar_taxa(float(row['taxa_emissao']))
        if motivo:
            avisos.append(motivo)
        else:
            fonte = 'cadastro (CADASTRO_ATIVOS_CE / FUNDOS_CADASTRO_ATIVOS)'
    if taxa is None and ipo is not None:
        w = ipo['exec_financeiro'].sum()
        if w > 0:
            taxa, fonte = float((ipo['exec_taxa'] * ipo['exec_financeiro']).sum() / w / 100.0), 'boleta IPO (média ponderada de exec_taxa)'
    return alvo, taxa, avisos, fonte


# ======================================================================================
# 7. LIVRO DE FLUXOS (FIM + FIDC Altitude PM)
# ======================================================================================
LV_COLS = ['data', 'fundo', 'fonte', 'ticker_vcra', 'mttp', 'descricao', 'valor', 'categoria', 'id', 'coluna', 'inferido']
COLUNA_CAT = {'IOF': 'IOF / custos', 'Resgates / vendas': 'Vendas', 'Amortizações': 'Amortização', 'Rendimentos': 'Juros recebidos'}


def categoria(mttp: int, fidc: bool) -> str:
    return REGRAS_MTTP.get(mttp) or (REGRAS_MTTP_FIDC.get(mttp) if fidc else None) or 'NÃO CLASSIFICADO'


class Resolvedor:
    """R4: ticker do vcra -> ID da linha. Tabela 5B primeiro; depois regras automaticas, sempre auditadas."""

    def __init__(self, ids_conhecidos: set[str]):
        self.ids = {i: i for i in ids_conhecidos if i}
        self.ids_up = {i.upper(): i for i in self.ids}
        self.mapa = {k.upper(): v for k, v in MAPA_TICKER.items()}
        self.auditoria: dict[str, tuple[str, str]] = {}

    def __call__(self, tk: str, mttp: int | None = None) -> str:
        t = str(tk).strip()
        for chave in ((f'{t}|{mttp}' if mttp is not None else None), t):
            if chave and chave.upper() in self.mapa:
                return self.mapa[chave.upper()]
        if 'TESOURO' in t.upper():
            return self._auto(t, 'TPF', 'ticker contém TESOURO')
        if t.upper() in self.ids_up:
            return self._auto(t, self.ids_up[t.upper()], 'ticker = ID conhecido')
        if re.fullmatch(r'\d{4,}', t):
            c = [i for i in self.ids if i.endswith(t)]
            if len(c) == 1:
                return self._auto(t, c[0], 'sufixo numérico único')
        return 'NÃO MAPEADO'

    def _auto(self, tk, i, motivo):
        self.auditoria[tk] = (i, motivo)
        return i


def detectar_quebras_caixa(D: dict, base: pd.Timestamp, inferidos: bool) -> tuple[pd.DataFrame, list[dict]]:
    """R9. Quebra = saldo de abertura do dia - saldo de fechamento do dia anterior (vcra do FIM)."""
    v = D['vcra_fim']
    v = v[v['DT'] <= base]
    sda = v[v['DS'] == 'Saldo Dia Anterior'].groupby('DT')['VL'].sum()
    st = v[v['DS'] == 'Saldo em Tesouraria'].groupby('DT')['VL'].sum()
    datas = sorted(set(sda.index) & set(st.index))
    pf = D['pos_fim']
    pf = pf[(pf['origem'] == FUNDO) & (pf['date'] <= base)]
    nav = {i: pf[pf['ativo'] == i].groupby('date')['nav'].sum() for i in CAIXA_IDS if i not in ('TPF', 'caixa_eur')}
    ajustes, alertas = [], []
    for p, d in zip(datas, datas[1:]):
        quebra = float(sda[d] - st[p])
        if abs(quebra) < LIMITE_QUEBRA_CAIXA:
            continue
        melhor = None
        for i, s in nav.items():
            if p in s.index and d in s.index:
                delta = float(s[p] - s[d])               # queda = resgate (caixa entra)
                if quebra > 0 and delta > 0 and abs(delta - quebra) <= TOL_AJUSTE_INFERIDO * abs(quebra):
                    cand = (abs(delta - quebra), i, 122, 'Resgate', delta)
                elif quebra < 0 and delta < 0 and abs(-delta - abs(quebra)) <= TOL_AJUSTE_INFERIDO * abs(quebra):
                    cand = (abs(-delta - abs(quebra)), i, 121, 'Aplicação', delta)
                else:
                    continue
                if melhor is None or cand[0] < melhor[0]:
                    melhor = cand
        if melhor and inferidos:
            _, i, mttp, tipo, delta = melhor
            ajustes.append({'DT': d, 'VL': quebra, 'MTTP_CD': mttp, 'tk': i, 'DS': (
                f'{tipo} de {i} sem lançamento no vcra (inferido: abertura {brl(sda[d])} − fechamento anterior {brl(st[p])}); '
                f'posição do fundo variou {brl(delta)})'), 'inferido': True})
            alertas.append(_al('aviso', f'Ajuste INFERIDO em {d:%d/%m/%Y} (R9)',
                            f'{tipo} de {i} de R$ {brl(quebra)}: o vcra não traz o lançamento; a variação da posição do fundo '
                                     f'(R$ {brl(abs(delta))}) é compatível com a hipótese, mas não comprova o fluxo. Desligue com --sem-inferidos.', [i]))
        else:
            alertas.append(_al('erro' if not inferidos else 'aviso', f'Quebra de caixa não explicada em {d:%d/%m/%Y}',
                            f'Saldo de abertura − fechamento anterior = R$ {brl(quebra)}'
                                     + (' (nenhum fundo de caixa confirma; fica na diferença de caixa da ponte).' if inferidos else
                                        ' (ajuste inferido desligado; fica na diferença de caixa da ponte).'), [ID_CAIXA_BRL]))
    return pd.DataFrame(ajustes), alertas


def livro_fim(D: dict, base: pd.Timestamp, res: Resolvedor, ajustes: pd.DataFrame) -> pd.DataFrame:
    v = D['vcra_fim']
    v = v[(v['MTTP_CD'] != 251) & (v['DT'] <= base)].assign(inferido=False)
    if len(ajustes):
        v = pd.concat([v, ajustes[['DT', 'VL', 'MTTP_CD', 'tk', 'DS', 'inferido']]], ignore_index=True)
    ops = D['ops']
    ipo = ops[(ops['fundo'] == FUNDO) & (ops['primario'] == 'IPO')]
    chaves_ipo = set(zip(ipo['ativo'], ipo['date_liquidacao']))
    linhas = []
    for dt, vl, m, tk, ds, inf in zip(v['DT'], v['VL'], v['MTTP_CD'], v['tk'], v['DS'], v['inferido']):
        m = int(m)
        cat = categoria(m, fidc=False)
        i = 'FUNDO' if cat in CATEGORIAS_FUNDO else res(tk, m)
        if i == 'FUNDO':
            col = 'Fundo: ' + cat
        elif i in CAIXA_IDS:
            col = 'Caixa FIM'
        elif i == FUNDO_PM:
            col = 'Interno FIM↔FIDC'
        elif cat == 'Aplicações / compras':
            col = 'Aporte primário' if (m == 121 or (i, dt) in chaves_ipo or i in PRIMARIO_MANUAL) else 'Compra secundário'
        else:
            col = COLUNA_CAT.get(cat, 'NÃO CLASSIFICADO')
        linhas.append((dt, 'FIM', 'ajuste' if inf else 'vcra', tk, m, ds, float(vl), cat, i, col, bool(inf)))
    return pd.DataFrame(linhas, columns=LV_COLS)


def casar_lotes(v: pd.DataFrame, pmo: pd.DataFrame, deb_tk: set, tol: float = 1.0):
    """Liga cada lote de compra de debenture do vcra do FIDC (MTTP 81, um por 'Op:') a boleta de compra do FIDC.
    Passo 1: lote == boleta (mesma data de liquidacao, |dif| <= tol). Passo 2: boleta = soma de 2 a 5 lotes do mesmo dia.
    Devolve (ativo_do_lote {ck: ativo}, lotes_da_boleta {indice da boleta: [ck]}, tk_do_lote {ck: ticker do vcra}, lotes_livres)."""
    lotes: dict[str, tuple] = {}
    for m, ck, tk, d, vl in zip(v['MTTP_CD'], v['ck'], v['tk'], v['DT'], v['VL']):
        if m == 81 and tk in deb_tk and ck not in lotes:
            lotes[ck] = (d, -float(vl), tk)
    c = pmo[pmo['tipo'] == 'C']
    boletas = list(zip(c.index, c['date_liquidacao'], c['exec_financeiro'].astype(float), c['ativo']))
    livres, ativo_lote, lotes_bol = dict(lotes), {}, {}
    for bi, bd, bv, ba in boletas:                                            # passo 1: 1 lote = 1 boleta
        melhor = None
        for ck, (d, val, _) in livres.items():
            if d == bd and abs(val - bv) <= tol and (melhor is None or abs(val - bv) < melhor[0]):
                melhor = (abs(val - bv), ck)
        if melhor:
            ativo_lote[melhor[1]], lotes_bol[bi] = ba, [melhor[1]]
            livres.pop(melhor[1])
    for bi, bd, bv, ba in boletas:                                            # passo 2: boleta = soma de lotes
        if bi in lotes_bol:
            continue
        cands = [(ck, info[1]) for ck, info in livres.items() if info[0] == bd][:12]
        achou = next((cb for n in range(2, 6) for cb in itertools.combinations(cands, n) if abs(sum(x[1] for x in cb) - bv) <= tol * n), None)
        if achou:
            for ck, _ in achou:
                ativo_lote[ck] = ba
                livres.pop(ck)
            lotes_bol[bi] = [ck for ck, _ in achou]
    return ativo_lote, lotes_bol, {ck: info[2] for ck, info in lotes.items()}, livres


def livro_pm(D: dict, base: pd.Timestamp, share: float) -> tuple[pd.DataFrame, list[dict]]:
    """FIDC Altitude PM: vcra do FIDC e boletas, ambos x participacao. (R7)"""
    v = D['vcra_pm']
    v = v[(v['MTTP_CD'] != 251) & (v['DT'] <= base)].reset_index(drop=True)
    ops = D['ops']
    pmo = ops[(ops['fundo'] == FUNDO_PM) & (ops['date_liquidacao'] <= base) & ops['tipo'].isin(['C', 'V'])].reset_index(drop=True)
    deb_tk = {t for t, m in zip(v['tk'], v['MTTP_CD']) if m == 81 and 'TESOURO' not in t.upper()}   # debentures do FIDC
    v = v.assign(cat=[categoria(int(m), fidc=True) for m in v['MTTP_CD']], pvl=v['VL'] * share, op=[op_do_vcra(d) for d in v['DS']])
    v['ck'] = v['tk'] + '|' + v['op']
    ativo_lote, lotes_bol, tk_lote, _ = casar_lotes(v, pmo, deb_tk)
    fixo = {'Despesas': 'Despesas FIDC', 'IOF': 'IOF FIDC', 'Ajuste de saldo': 'Ajuste FIDC'}
    linhas = []
    for dt, tk, m, ds, pvl, cat, ck in zip(v['DT'], v['tk'], v['MTTP_CD'], v['DS'], v['pvl'], v['cat'], v['ck']):
        deb = tk in deb_tk
        if 'TESOURO' in tk.upper():
            i, col = 'CAIXA_FIDC', 'Caixa FIDC'
        elif cat == 'Cotistas':
            i, col = FUNDO_PM, 'Interno FIM↔FIDC'
        elif deb and cat in ('Rendimentos', 'Amortizações'):
            i, col = ativo_lote.get(ck, 'NÃO MAPEADO'), ('Juros recebidos' if cat == 'Rendimentos' else 'Amortização')
        elif deb and cat in ('Aplicações / compras', 'Resgates / vendas', 'Termo (neutro)'):
            i, col = 'FIDC', 'Coberto pelas boletas'     # B4: o fluxo do ativo vem da boleta; com id = ticker contaria 2x se ticker = codigo IAM
        else:
            i, col = 'FIDC', fixo.get(cat, 'NÃO CLASSIFICADO')
        linhas.append((dt, 'FIDC PM', 'vcra altitude pm', tk, int(m), ds, float(pvl), cat, i, col, False))
    lv = pd.DataFrame(linhas, columns=LV_COLS)
    # boletas do FIDC (data de liquidacao); o rotulo "ticker vcra" vem do primeiro lote casado
    rotulos = {bi: tk_lote[cks[0]] for bi, cks in lotes_bol.items()}
    rot_ativo = {pmo.at[bi, 'ativo']: rt for bi, rt in rotulos.items()}
    tl = []
    for bi, dl, tipo, prim, a, fin in zip(pmo.index, pmo['date_liquidacao'], pmo['tipo'], pmo['primario'], pmo['ativo'], pmo['exec_financeiro']):
        c = tipo == 'C'
        col = ('Aporte primário' if prim == 'IPO' or a in PRIMARIO_MANUAL else 'Compra secundário') if c else 'Vendas'
        tl.append((dl, 'FIDC PM', 'trades', rotulos.get(bi) or rot_ativo.get(a, '—'), None, f"Boleta {'compra' if c else 'venda'} {a}",
                   (-1.0 if c else 1.0) * float(fin) * share, 'Aplicações / compras' if c else 'Resgates / vendas', a, col, False))
    sem = lv[lv['id'] == 'NÃO MAPEADO']
    alertas = [_al('erro', 'Cupons/amortizações do FIDC sem ativo',
                f'{len(sem)} lançamento(s) do vcra do FIDC ({", ".join(sorted({f"{t}" for t in sem["ticker_vcra"]}))}) não casaram com nenhuma boleta de compra '
                         f'(nem por valor do lote nem pela soma de lotes do mesmo dia).')] if len(sem) else []
    return pd.concat([lv, pd.DataFrame(tl, columns=LV_COLS)], ignore_index=True), alertas


def montar_livro(D: dict, base: pd.Timestamp, share: float, inferidos: bool):
    ids = set(D['pos_fim']['ativo'].dropna()) | set(D['pos_pm']['ativo'].dropna()) | set(D['ops']['ativo'].dropna()) | set(CAIXA_IDS) | {FUNDO_PM, ID_CAIXA_BRL}
    res = Resolvedor(ids)
    ajustes, alertas = detectar_quebras_caixa(D, base, inferidos)
    fim = livro_fim(D, base, res, ajustes)
    pm, al2 = livro_pm(D, base, share)
    lv = pd.concat([fim, pm], ignore_index=True)
    lv = lv[~lv['id'].astype(str).isin(ATIVOS_EXCLUIR) & ~lv['ticker_vcra'].astype(str).isin(TICKERS_EXCLUIR)]
    lv = lv.sort_values('data', kind='stable').reset_index(drop=True)
    nc = lv[(lv['coluna'] == 'NÃO CLASSIFICADO') | (lv['id'] == 'NÃO MAPEADO') | (lv['categoria'] == 'NÃO CLASSIFICADO')]
    if len(nc):
        alertas.append(_al('erro', 'Lançamentos sem classificação ou sem ativo (R3/R4)',
                        f'{len(nc)} lançamento(s): ' + '; '.join(sorted({f"{t}|{m}" for t, m in zip(nc['ticker_vcra'], nc['mttp'])})[:12])))
    for tk, (i, motivo) in sorted(res.auditoria.items()):
        if motivo.startswith('sufixo'):
            alertas.append(_al('aviso', f'Ticker "{tk}" → {i} por sufixo numérico',
                            'Regra automática menos robusta; inclua o par na tabela S8 (MAPA_TICKER) para fixar.', [i]))
    return lv, alertas + al2, res, len(nc)


# ======================================================================================
# 8. MATEMATICA FINANCEIRA: XIRR, CDI (PME), IPCA, curva
# ======================================================================================
_XS_TIR = np.linspace(-25.0, 12.0, 2961)           # grade de ln(1+r): de -100% a +16 milhoes de %
_GRADE = [None, None]                               # ultima matriz exp(-x t) (as 3 TIRs de uma linha usam os mesmos prazos)


def xirr(valores, anos, guess: float = 0.1):
    """XIRR: raiz r de sum(F_i * (1+r)^(-t_i)) = 0, t_i = anos entre o fluxo i e o mais antigo. Procura todas as raizes numa
    grade em ln(1+r) (uma multiplicacao de matriz), refina por bisecao e devolve a mais proxima do chute: (taxa | None, n_raizes)."""
    v, a = np.asarray(valores, dtype=float), np.asarray(anos, dtype=float)
    m = np.abs(v) > 1e-9
    v, a = v[m], a[m]
    if len(v) < 2 or not (np.any(v < 0) and np.any(v > 0)):
        return None, 0
    t = a.max() - a
    if not t.any():                                                 # todos os fluxos na mesma data: sem prazo, sem TIR
        return None, 0
    xs, chave = _XS_TIR, t.tobytes()
    if _GRADE[0] != chave:
        _GRADE[:] = [chave, np.exp(-np.outer(xs, t))]
    fs = _GRADE[1] @ v
    sg = np.sign(fs)
    raizes = list(xs[sg == 0.0])
    k = np.nonzero(sg[:-1] * sg[1:] < 0)[0]
    if len(k):
        lo, hi, flo = xs[k].copy(), xs[k + 1].copy(), fs[k].copy()
        for _ in range(60):                                         # intervalo 0,0125 / 2^60: abaixo do epsilon da maquina
            mid = 0.5 * (lo + hi)
            fm = np.exp(-np.outer(mid, t)) @ v
            esq = flo * fm <= 0
            hi, lo, flo = np.where(esq, mid, hi), np.where(esq, lo, mid), np.where(esq, flo, fm)
        raizes += list(0.5 * (lo + hi))
    if not raizes:
        return None, 0
    g = np.log1p(guess)
    return float(np.expm1(min(raizes, key=lambda r: abs(r - g)))), len(raizes)


def _illinois(f, a: float, b: float, fa: float, fb: float) -> float:
    """Raiz de f em [a, b] (f(a) e f(b) de sinais opostos) por falsa posicao com a correcao de Illinois, ate a precisao da maquina."""
    lado, c = 0, 0.5 * (a + b)
    for _ in range(300):
        c = (a * fb - b * fa) / (fb - fa)
        if not a < c < b:
            c = 0.5 * (a + b)
        fc = f(c)
        if fc * fb > 0:
            b, fb = c, fc
            fa, lado = (fa * 0.5, -1) if lado == -1 else (fa, -1)
        elif fc * fa > 0:
            a, fa = c, fc
            fb, lado = (fb * 0.5, 1) if lado == 1 else (fb, 1)
        else:
            break
        if b - a <= 2e-16 * max(1.0, abs(c)):
            break
    return c


def xirr_por_data(valores, anos, guess: float = 0.1, grade=None):
    """Mesmo resultado do xirr() (mesmas raizes e contagem, ate ~1e-15), mais rapido, para a Carteira das outras datas (seletor):
    soma os fluxos da mesma data; se a serie em ordem de data troca de sinal uma vez so (regra de Descartes: no maximo uma raiz),
    acha essa raiz direto no intervalo da grade de xirr(); senao procura as trocas de sinal na mesma grade de xirr() (com
    grade = (U, G), G = exp(x * U) calculada uma vez para todos os prazos: o sinal de sum v exp(-x t) e o de sum v exp(x u)) e
    refina cada uma. O refino e por falsa posicao (Illinois) no lugar da bisecao. Devolve a raiz mais proxima do chute."""
    if len(anos) <= 24:                                                          # poucos fluxos: Python puro (sem overhead do numpy)
        acc: dict = {}
        for a_, v_ in zip(np.asarray(anos, dtype=float).tolist(), np.asarray(valores, dtype=float).tolist()):
            acc[a_] = acc.get(a_, 0.0) + v_
        par = sorted((a_, v_) for a_, v_ in acc.items() if abs(v_) > 1e-9)
        u, v = np.array([p_[0] for p_ in par]), np.array([p_[1] for p_ in par])
    else:
        u, inv = np.unique(np.asarray(anos, dtype=float), return_inverse=True)
        v = np.bincount(inv, weights=np.asarray(valores, dtype=float), minlength=len(u))
        m = np.abs(v) > 1e-9
        v, u = v[m], u[m]
    if len(v) < 2 or not (np.any(v < 0) and np.any(v > 0)):
        return None, 0
    t = u[-1] - u
    if not t.any():
        return None, 0
    if len(v) <= 24:
        tl, vl, ex = t.tolist(), v.tolist(), math.exp
        f = lambda x: sum(vv * ex(-x * tt) for vv, tt in zip(vl, tl))           # noqa: E731
    else:
        f = lambda x: float(np.exp(-x * t) @ v)                                    # noqa: E731
    xs = _XS_TIR
    if np.count_nonzero(np.diff(np.sign(v))) == 1:
        a, b = float(xs[0]), float(xs[-1])
        fa, fb = f(a), f(b)
        if fa * fb < 0:
            return float(np.expm1(_illinois(f, a, b, fa, fb))), 1
        if fa * fb > 0:
            return None, 0
    j = np.searchsorted(grade[0], u) if grade is not None else None
    if j is None or j[-1] >= len(grade[0]) or not np.array_equal(grade[0][j], u):
        return xirr(v, u, guess)
    vg = np.zeros(len(grade[0]))
    vg[j] = v
    sg = np.sign(grade[1] @ vg)
    raizes = list(xs[sg == 0.0])
    for k in np.nonzero(sg[:-1] * sg[1:] < 0)[0].tolist():
        a, b = float(xs[k]), float(xs[k + 1])
        raizes.append(_illinois(f, a, b, f(a), f(b)))
    if not raizes:
        return None, 0
    g = np.log1p(guess)
    return float(np.expm1(min(raizes, key=lambda r: abs(r - g)))), len(raizes)


class CDI:
    """Fator CDI acumulado entre uma data x (inclusive) e a data base (exclusive) - R13."""

    def __init__(self, ix: pd.DataFrame, base: pd.Timestamp):
        c = ix[(ix['codigo_IAM_indice'] == 'CDI') & ix['pnl_perc'].notna()].sort_values('date')
        c = c[c['date'] < base]
        self.dt = c['date'].to_numpy()
        self.cum0 = np.concatenate([[1.0], np.cumprod(1.0 + c['pnl_perc'].to_numpy(dtype=float))])
        self.n = len(self.dt)

    def du(self, datas) -> np.ndarray:
        return self.n - np.searchsorted(self.dt, pd.DatetimeIndex(datas).values, side='left')

    def fator(self, datas) -> np.ndarray:
        return self.cum0[self.n] / self.cum0[self.n - self.du(datas)] if self.n else np.ones(len(datas))


class IPCA:
    """Nivel do IPCA = ultimo valor publicado ate a data (match aproximado da planilha, XLOOKUP -1)."""

    def __init__(self, ix: pd.DataFrame):
        c = ix[(ix['codigo_IAM_indice'] == 'IPCA') & ix['preco_limpo'].notna()].sort_values('date')
        self.dt, self.lv = c['date'].to_numpy(), c['preco_limpo'].to_numpy(dtype=float)

    def nivel(self, x) -> float:
        k = int(np.searchsorted(self.dt, np.datetime64(pd.Timestamp(x)), side='right')) - 1
        return float(self.lv[k]) if k >= 0 else float('nan')


class Tempo:
    """Convencao de tempo da TIR (BASE_TIR). 252: dias uteis (calendario do CDI) ate a data base / 252; 365: dias corridos / 365."""

    def __init__(self, cdi: CDI, base: pd.Timestamp, base_tir: int):
        if int(base_tir) not in (252, 365):
            raise ValueError('BASE_TIR deve ser 252 ou 365')
        self.cdi, self.base, self.b = cdi, base, int(base_tir)
        self.rotulo = 'base 252 d.u.' if self.b == 252 else 'base 365 d.c.'

    def anos(self, datas) -> np.ndarray:
        if self.b == 252:
            return self.cdi.du(datas) / 252.0
        return np.asarray((self.base - pd.DatetimeIndex(datas)).days / 365.0, dtype=float)


def curva_debenture(valores, datas, du, f_cdi, taxa, indexador, base, ipca: IPCA):
    """R16: fluxos capitalizados pelo indexador + taxa de emissao. Retorna (saldo na curva, detalhe por fluxo)."""
    rt, pb = float(taxa), ipca.nivel(base)
    det, saldo = [], 0.0
    for x, vl, d, fc in zip(datas, valores, du, f_cdi):
        sp = (1.0 + rt) ** (int(d) / 252.0)
        f_ix = float(fc) if indexador == 'CDI+' else pb / ipca.nivel(x) if indexador == 'IPCA+' else 1.0
        fator = f_ix * sp
        saldo += -vl * fator
        det.append({'data': x.strftime('%Y-%m-%d'), 'valor': float(vl), 'du': int(d), 'fator_indice': f_ix,
                    'fator_spread': sp, 'fator': fator, 'contribuicao': float(-vl * fator)})
    return float(saldo), det


# ======================================================================================
# 9. LINHAS DA CARTEIRA
# ======================================================================================
CURVA_IGUAL_MTM = ('Cota do administrador', 'Posição zerada')   # linhas em que saldo na curva = MTM por definicao (R16)
FLUXO_COLS = ['Aporte primário', 'Compra secundário', 'IOF / custos', 'Vendas', 'Amortização', 'Juros recebidos']
NAO_ATIVO = {'FUNDO', FUNDO_PM, 'FIDC', 'CAIXA_FIDC', 'NÃO MAPEADO', ID_CAIXA_BRL}
SOMA_K = ['aporte_primario', 'compra_secundario', 'desembolso', 'iof', 'vendas', 'amortizacao', 'juros', 'retornado',
          'fluxo_liquido', 'mtm', 'curva', 'efeito_mtm', 'resultado']


def _e_caixa_posicao(i: str) -> bool:
    return i in CAIXA_IDS or i == ID_CAIXA_BRL or i == FUNDO_PM or str(i).startswith(('OVERPRE', 'BRSTN'))


def classificar_linha(i: str, veiculo: str, tipo_pos: str | None, atr: pd.DataFrame) -> str:
    if i in CLASSE_OVERRIDE:
        return CLASSE_OVERRIDE[i]
    if veiculo == ROTULO_PM:
        return 'Crédito – Debênture/NC'
    if str(tipo_pos) == 'Fund':
        return 'Fundos investidos'
    nome = ' '.join(str(atr.at[i, c]) for c in ('emissor', 'nome') if i in atr.index and pd.notna(atr.at[i, c])).upper()
    if 'FIAGRO' in nome:
        return 'Crédito – FIDC/Fiagro'
    if 'FIDC' in nome or 'DIREITOS CRED' in nome or i[:1].isdigit():
        return 'Crédito – FIDC'
    return 'Crédito – Debênture'


def risco_ativo(D, base) -> tuple[dict, dict]:
    """Ultimo rating, historico de ratings [[data, rating]] e ultima duration (ANBIMA, du/252) ate a data base, por ativo."""
    ratings, durations, hist, lim = {}, {}, {}, base + pd.Timedelta(days=1)
    rr = D.get('ratings_altitude', pd.DataFrame())
    if {'codigo_IAM_ativo', 'date_change', 'valor_str'} <= set(rr):
        rr = rr.assign(dt=_dt(rr['date_change']), rating=rr['valor_str'].map(_sid))
        rr = rr[rr.dt.notna() & (rr.dt < lim)].sort_values('dt', kind='stable')
        for i, r, d in zip(rr['codigo_IAM_ativo'], rr['rating'], rr['dt']):
            ratings[i] = (r if r and r.upper() not in ('NR', '0', 'N/A', '-') else None, d)
            hist.setdefault(i, []).append([d, ratings[i][0]])
    dd = D.get('duration_altitude', pd.DataFrame())
    if {'codigo_IAM_ativo', 'date', 'duration_du'} <= set(dd):
        dd = dd.assign(dt=_dt(dd['date']), du=pd.to_numeric(dd['duration_du'], errors='coerce'))
        dd = dd[(dd.dt < lim) & np.isfinite(dd.du) & (dd.du > 0)].sort_values('dt', kind='stable')
        for i, u, d in zip(dd['codigo_IAM_ativo'], dd['du'], dd['dt']):
            durations[i] = (float(u) / 252, d)
    return ratings, durations, hist


PRINCIPAL_COLS = ('Vendas', 'Amortização', 'Aporte primário', 'Compra secundário')   # movimentos que impedem reviver um MTM zerado


def zeros_mtm(D: dict, lv: pd.DataFrame, ate: pd.Timestamp) -> dict:
    """R6, regra do zero: em cada data de posicao da fonte (FIM direto e FIDC Altitude PM), ativo com total_nav_moeda_fundo 0
    (ou ausente, se ZERO_INCLUI_AUSENTE) usa o valor da data de posicao anterior da mesma fonte; se o anterior tambem for 0 /
    ausente, fica 0 (um passo so, sem encadear). Nao revive se houver venda / resgate / amortizacao / compra do ativo entre as
    duas datas (livro, ou VIEW_FUNDOS_OPERACOES pela data de operacao ou de liquidacao). Vetorizado: todas as datas de uma vez.
    Devolve {'fim': df, 'pm': df, 'bloq': df}: df = ativo, date, nav (valor revivido), data_ant; bloq = ativo, date, data_ant, fonte."""
    o = D['ops']
    eventos = [lv.loc[lv['coluna'].isin(PRINCIPAL_COLS), ['id', 'data']].set_axis(['ativo', 't'], axis=1)]
    for c in ('date_liquidacao', 'date_operacao'):
        if c in o.columns:
            eventos.append(pd.DataFrame({'ativo': o['ativo'], 't': _dt(o[c]).dt.normalize()}))
    ev = pd.concat(eventos, ignore_index=True).dropna()
    saida = {}
    for chave, df in (('fim', D['pos_fim']), ('pm', D['pos_pm'])):
        p = df[df['tipo'].notna() & (df['date'] <= ate)]
        datas = np.array(sorted(p['date'].unique()), dtype='datetime64[ns]')
        a = p[p['tipo'].isin(['Fixed Income', 'Fund']) & ((p['origem'] == FUNDO) if chave == 'fim' else True)]
        a = a[[not _e_caixa_posicao(i) and i not in ATIVOS_EXCLUIR for i in a['ativo']]]
        vazio = pd.DataFrame(columns=['ativo', 'date', 'nav', 'data_ant'])
        if len(datas) < 2 or a.empty:
            saida[chave], saida['bloq_' + chave] = vazio, vazio
            continue
        piv = a.groupby(['ativo', 'date'])['nav'].sum().unstack().reindex(columns=pd.DatetimeIndex(datas))
        x = piv.to_numpy(dtype=float)
        if ZERO_INCLUI_AUSENTE:
            x = np.where(np.isnan(x), 0.0, x)
        ant, cur = x[:, :-1], x[:, 1:]
        cand = (cur == 0) & np.isfinite(ant) & (ant != 0)
        bloq = np.zeros_like(cand)
        e = ev[ev['ativo'].isin(piv.index)]
        j = np.searchsorted(datas, e['t'].to_numpy(dtype='datetime64[ns]'), side='left')   # 1a data de posicao >= evento
        ok = (j >= 1) & (j < len(datas))
        bloq[piv.index.get_indexer(e['ativo'].to_numpy()[ok]), j[ok] - 1] = True          # evento em (data anterior, data]
        r, c = np.nonzero(cand & ~bloq)
        saida[chave] = pd.DataFrame({'ativo': piv.index[r], 'date': datas[c + 1], 'nav': ant[r, c], 'data_ant': datas[c]})
        r, c = np.nonzero(cand & bloq)
        saida['bloq_' + chave] = pd.DataFrame({'ativo': piv.index[r], 'date': datas[c + 1], 'nav': ant[r, c], 'data_ant': datas[c]})
    return saida


def nav_corrigido(nav: pd.Series, z: pd.DataFrame, d: pd.Timestamp) -> tuple[pd.Series, dict]:
    """nav por ativo na data d (fonte) + valores revividos pela regra do zero nessa data. Devolve (nav, {ativo: data_ant})."""
    zd = z[z['date'] == d]
    if zd.empty:
        return nav, {}
    return nav.add(pd.Series(zd['nav'].to_numpy(), index=zd['ativo'].to_numpy()), fill_value=0.0), dict(zip(zd['ativo'], zd['data_ant']))


def historico_mtm(D: dict, base: pd.Timestamp, ids, zero: dict | None = None) -> dict:
    """{id: [[data, mtm], ...]} no ultimo dia de cada mes com posicao (e na data base): FIM direto + FIDC x participacao do dia,
    com a regra do zero (R6) aplicada em cada data."""
    pf, pp = D['pos_fim'], D['pos_pm']
    den = pp.groupby('date')['nav'].sum()                                   # participacao do dia: mesma regra do share_pm (R6)
    sh = (pf[pf['origem'] == FUNDO_PM].groupby('date')['nav'].sum() / den[den != 0]).dropna()
    pf, pp = pf[pf['tipo'].notna() & (pf['date'] <= base)], pp[pp['tipo'].notna() & (pp['date'] <= base)]
    if pf.empty:
        return {}
    datas = set(pf.groupby(pf['date'].dt.to_period('M'))['date'].max())
    d = pf[(pf['origem'] == FUNDO) & pf['date'].isin(datas)].groupby(['ativo', 'date'])['nav'].sum()
    p = pp[pp['date'].isin(datas)].groupby(['ativo', 'date'])['nav'].sum()
    for chave in ('fim', 'pm') if zero else ():
        z = zero[chave][zero[chave]['date'].isin(datas)]
        if len(z):
            s_z = pd.Series(z['nav'].to_numpy(), index=pd.MultiIndex.from_arrays([z['ativo'].to_numpy(), pd.DatetimeIndex(z['date'])], names=['ativo', 'date']))
            if chave == 'fim':
                d = d.add(s_z, fill_value=0.0)
            else:
                p = p.add(s_z, fill_value=0.0)
    p = (p * sh.reindex(p.index.get_level_values('date')).to_numpy()).dropna()
    s = d.add(p, fill_value=0.0)
    s = s[s.index.get_level_values('ativo').isin(list(ids))]
    out: dict = {}
    for (i, dt_), v in s.items():
        out.setdefault(i, []).append([dt_, float(v)])
    return out


def montar_carteira(D: dict, lv: pd.DataFrame, base: pd.Timestamp, share: float, atr: pd.DataFrame, base_tir: int = 252, zero: dict | None = None):
    """Todas as linhas e totais. Devolve um dicionario autocontido para HTML/CSV. zero = zeros_mtm() (regra do zero, R6)."""
    cdi, ipca = CDI(D['indices'], base), IPCA(D['indices'])
    tempo = Tempo(cdi, base, base_tir)
    pf, pp = D['pos_fim'], D['pos_pm']
    pf_b, pp_b = pf[(pf['date'] == base) & pf['tipo'].notna()], pp[(pp['date'] == base) & pp['tipo'].notna()]
    pf_dir = pf_b[pf_b['origem'] == FUNDO]
    nav_fim_src, nav_pm_src = pf_dir.groupby('ativo')['nav'].sum(), pp_b.groupby('ativo')['nav'].sum()
    zero = zero or zeros_mtm(D, lv, base)
    nav_fim, est_fim = nav_corrigido(nav_fim_src, zero['fim'], base)          # R6: 0 / ausente -> posicao da data anterior
    nav_pm, est_pm = nav_corrigido(nav_pm_src, zero['pm'], base)
    pl = float(pf_b['nav'].sum())
    pct = lambda x: x / pl if pl else None                                                     # noqa: E731
    alertas: list[dict] = []
    # prazos, fator CDI e du de cada lancamento do livro (uma vez; as TIRs so recortam)
    L_val, L_dt = lv['valor'].to_numpy(dtype=float), list(lv['data'])
    L_anos, L_fcdi, L_du = tempo.anos(L_dt), cdi.fator(L_dt), cdi.du(L_dt)
    a_base = tempo.anos([base])

    def tirs(sel, finais, chutes=None):
        """TIR c/ cada valor final (None = nao calcula) + TIR do CDI (PME) e spreads sobre ela. sel = mascara/indices do livro."""
        vals, an = L_val[sel], np.concatenate([L_anos[sel], a_base])
        tc = -float(np.sum(vals * L_fcdi[sel])) if len(vals) else 0.0
        out = [xirr(np.append(vals, f), an, *(c,) if c is not None else ()) if f is not None else (None, 0)
               for f, c in zip(finais, chutes or [None] * len(finais))]
        c_, _ = xirr(np.append(vals, tc), an)
        sp = [(1 + t) / (1 + c_) - 1 if t is not None and c_ is not None else None for t, _ in out]
        return out, c_, sp

    ids_fluxo = set(lv.loc[lv['coluna'].isin(FLUXO_COLS) & ~lv['id'].isin(NAO_ATIVO), 'id']) - ATIVOS_EXCLUIR
    ids_fim = {a for a, t in zip(pf_dir['ativo'], pf_dir['tipo']) if t in ('Fixed Income', 'Fund') and not _e_caixa_posicao(a) and a not in ATIVOS_EXCLUIR} | set(est_fim)
    ids_pm = {a for a, t in zip(pp_b['ativo'], pp_b['tipo']) if t == 'Fixed Income' and not _e_caixa_posicao(a) and a not in ATIVOS_EXCLUIR} | set(est_pm)
    ids = sorted(ids_fluxo | ids_fim | ids_pm)
    tipo_pos = pf[pf['tipo'].notna()].drop_duplicates('ativo').set_index('ativo')['tipo']      # 1o tipo visto de cada ativo
    por_id = {i: g for i, g in lv.groupby('id')}
    o = D['ops']
    ipo = {i: g for i, g in o[(o['primario'] == 'IPO') & (o['exec_taxa'] > 0)].groupby('ativo', sort=False)}
    ratings, durations, rhist = risco_ativo(D, base)
    bol = o[(o['tipo'] == 'C') & (o['date_liquidacao'] <= base) & o['fundo'].isin([FUNDO, FUNDO_PM])]   # boletas de compra (informativas)
    bol_id = {i: g for i, g in bol.groupby('ativo', sort=False)}
    vazio = lv.iloc[0:0]
    txt = lambda a, k: a.get(k) if isinstance(a.get(k), str) else None                         # noqa: E731

    linhas = []
    for i in ids:
        g = por_id.get(i, vazio)
        sel = g.index.to_numpy()
        fontes = set(g['fundo'])
        veic = ROTULO_PM if i in ids_pm or fontes == {'FIDC PM'} else ROTULO_DIRETO if i in ids_fim or 'FIM' in fontes else ROTULO_PM
        if {'FIM', 'FIDC PM'} <= fontes:
            veic = ROTULO_DIRETO + ' + ' + ROTULO_PM
        classe = classificar_linha(i, veic, tipo_pos.get(i), atr)
        a = atr.loc[i] if i in atr.index else pd.Series(dtype=object)
        alvo, taxa, avisos, fonte_emissao = taxa_e_alvo(a if i in atr.index else None, ipo.get(i))
        carrego = a.get('carrego')
        carrego = float(carrego) if carrego is not None and pd.notna(carrego) else None
        if carrego is not None and carrego > 0.5:
            carrego = 'verificar'                                           # mesma regra do retorno alvo (R15)
        ix_ = txt(a, 'indexador') or '—'
        soma = lambda col: float(g.loc[g['coluna'] == col, 'valor'].sum())                     # noqa: E731
        k, l, n = -soma('Aporte primário'), -soma('Compra secundário'), -soma('IOF / custos')
        o_, p, q = soma('Vendas'), soma('Amortização'), soma('Juros recebidos')
        m_, r_ = k + l, o_ + p + q
        s_ = r_ - m_ - n
        mtm_fonte = float(nav_fim_src.get(i, 0.0) + nav_pm_src.get(i, 0.0) * share)
        mtm = float(nav_fim.get(i, 0.0) + nav_pm.get(i, 0.0) * share)
        mtm_data = est_fim.get(i, est_pm.get(i))
        if mtm_data is not None:
            onde = ' e '.join(n for n, e in (('FIM direto', est_fim), ('FIDC PM', est_pm)) if i in e)
            alertas.append(_al('aviso', f'{i}: MTM estimado pela última posição',
                                f'R$ {brl(mtm)}: posição {onde} de {pd.Timestamp(mtm_data):%d/%m/%Y}, porque o total_nav_moeda_fundo veio 0 / ausente na data base '
                                      '(regra do zero, R6). Sem venda, resgate, amortização ou compra entre as duas datas. Entra na TIR indicativa; '
                                      'a contrapartida na ponte preserva o PL da fonte.', [i]))
        partes = [n for n, tem in (('FIM direto', i in nav_fim.index), ('FIDC PM × participação', i in nav_pm.index)) if tem]
        fonte_mtm = (f'estimado: posição de {pd.Timestamp(mtm_data):%d/%m/%Y} (0 / ausente na data base, R6)' if mtm_data is not None
                     else ' + '.join(partes) or 'sem posição na data base')
        compras, taxa_compra = [], None
        if (b := bol_id.get(i)) is not None:
            fin = b['exec_financeiro'].to_numpy(dtype=float) * np.where(b['fundo'] == FUNDO_PM, share, 1.0)
            tb = b['exec_taxa'].to_numpy(dtype=float) / 100.0
            compras = [[d, float(v), float(t) if t > 0 else None, 'IPO' if pr == 'IPO' else 'Secundário', 'FIDC PM' if fu == FUNDO_PM else 'FIM']
                       for d, v, t, pr, fu in zip(b['date_liquidacao'], fin, tb, b['primario'], b['fundo'])]
            com = tb > 0
            if fin[com].sum() > 0:
                taxa_compra = float((fin[com] * tb[com]).sum() / fin[com].sum())
        rating, rating_data = ratings.get(i, (None, None))
        duration_anos, duration_data = durations.get(i, (None, None))
        x_ = s_ + mtm
        vals, dts = L_val[sel], [L_dt[j] for j in sel]
        detalhe, saldo, base_curva, taxa_curva = [], mtm, 'Cota do administrador', None
        if 'Debênture' in classe:
            if mtm == 0:
                saldo, base_curva = 0.0, 'Posição zerada'
            elif taxa is None:
                base_curva = 'Sem taxa de emissão'                     # curva = MTM (R16)
            elif ix_ not in ('CDI+', 'PRE', 'IPCA+'):
                base_curva = 'Sem indexador'
                alertas.append(_al('aviso', f'{i}: indexador "{ix_}" sem curva',
                                'A curva só existe para CDI+, PRE e IPCA+; saldo na curva = MTM.', [i]))
            else:
                saldo, detalhe = curva_debenture(vals, dts, L_du[sel], L_fcdi[sel], taxa, ix_, base, ipca)
                base_curva, taxa_curva = 'Taxa de emissão', float(taxa)
                if not np.isfinite(saldo):
                    alertas.append(_al('erro', f'Curva sem índice: {i}',
                                    'IPCA ausente para a data de algum fluxo; saldo na curva não calculado.', [i]))
                    saldo, base_curva, detalhe = mtm, 'Índice ausente', []
        for aviso in avisos:
            alertas.append(_al('aviso', f'{i}: {aviso}',
                            ('Exibido como "verificar"; não entra em nenhum cálculo. Conferir a base.' if aviso.startswith('retorno_alvo') else
                                      'Taxa não usada: a curva fica igual ao MTM e não há TIR s/ MTM. Conferir o cadastro.'), [i]))
        primeiro = min(dts) if dts else None
        dias = (base - primeiro).days if primeiro is not None else None
        compras_dt = g.loc[g['coluna'].isin(['Aporte primário', 'Compra secundário']), 'data']
        entrada = compras_dt.min() if len(compras_dt) else primeiro          # R20: sem compra no livro, vale o 1o fluxo
        tir = tir_cdi = spread = tir_curva = spread_curva = None
        n_raizes = 0
        if m_ + n > 0:
            curva_ok = base_curva == 'Taxa de emissão'
            ((tir, n_raizes), (tir_curva, _)), tir_cdi, (spread, spread_curva) = tirs(
                sel, [mtm, saldo if curva_ok else None], [-0.5 if x_ < 0 else 0.1, -0.5 if saldo + s_ < 0 else 0.1])
            if base_curva in CURVA_IGUAL_MTM:               # cota do administrador / posicao zerada: curva = MTM
                tir_curva, spread_curva = tir, spread
        pb_ipca = float(ipca.nivel(base))
        fluxos_curva = []
        for x, vl, d, fc, t in zip(dts, vals, L_du[sel], L_fcdi[sel], L_anos[sel]):
            nv = float(ipca.nivel(x))
            fluxos_curva.append([x.strftime('%Y-%m-%d'), float(vl), int(d), float(fc),
                                 pb_ipca / nv if np.isfinite(pb_ipca) and np.isfinite(nv) and nv != 0 else None, float(t)])
        linhas.append(dict(
            id=i, classe=classe, veiculo=veic, rating=rating, rating_data=rating_data,
            duration_anos=duration_anos, duration_data=duration_data, mtm_fonte=mtm_fonte, mtm_data=mtm_data, grupo=txt(a, 'grupo') or '—',
            emissor=txt(a, 'emissor') or txt(a, 'nome') or '—', indexador=ix_, indexador_alvo=txt(a, 'indexador_alvo') or ix_,
            indexador_carrego=txt(a, 'carrego_ix'), retorno_alvo=alvo, taxa_emissao=taxa, fonte_retorno_alvo=txt(a, 'fonte_retorno_alvo'),
            fonte_emissao=fonte_emissao, primeiro_fluxo=primeiro, entrada=entrada,
            dias_posicao=(base - entrada).days if entrada is not None and pd.notna(entrada) else None,
            carrego=carrego, fonte_carrego=txt(a, 'fonte_carrego'), fluxos_curva=fluxos_curva,
            aporte_primario=k, compra_secundario=l, desembolso=m_, iof=n, vendas=o_, amortizacao=p, juros=q, retornado=r_,
            fluxo_liquido=s_, mtm=mtm, curva=saldo, base_curva=base_curva, efeito_mtm=mtm - saldo, resultado=x_,
            tir=tir, tir_cdi=tir_cdi, spread=spread, tir_curva=tir_curva, spread_curva=spread_curva,
            curva_valida=(base_curva == 'Taxa de emissão' or base_curva in CURVA_IGUAL_MTM), dpi=(r_ / (m_ + n) if m_ + n > 0 else None),
            tvpi=((r_ + mtm) / (m_ + n) if m_ + n > 0 else None), pct_pl=pct(mtm),
            dias=dias, curto=bool(dias is not None and dias < DIAS_CURTOS and tir is not None), n_raizes=n_raizes,
            taxa_curva=taxa_curva, curva_detalhe=detalhe, avisos=avisos, tem_posicao=bool(mtm != 0),
            fonte_mtm=fonte_mtm, taxa_compra=taxa_compra, compras=compras, rating_hist=rhist.get(i, [])))
    ordem = {c: k for k, c in enumerate(ORDEM_CLASSES)}
    linhas.sort(key=lambda r: (ordem.get(r['classe'], 99), -r['mtm'], r['id']))

    # --- caixa
    caixa = []
    for i, nome in CAIXA_IDS.items():
        g = por_id.get(i, vazio)
        mtm = float(sum(pf_dir.loc[[_casa(p, a) for a in pf_dir['ativo']], 'nav'].sum() for p in MTM_CAIXA.get(i, [i])))
        res_ = float(g['valor'].sum()) + mtm
        tir = None
        if -float(g.loc[g['categoria'].isin(['Aplicações / compras', 'IOF']), 'valor'].sum()) > 0:
            tir, _ = xirr(np.append(g['valor'].to_numpy(dtype=float), mtm), np.concatenate([L_anos[g.index.to_numpy()], a_base]), -0.5 if res_ < 0 else 0.1)
        caixa.append(dict(id=i, nome=nome, veiculo='FIM', mtm=mtm, resultado=res_, tir=tir, pct_pl=pct(mtm)))
    mtm_brl = float(nav_fim.get(ID_CAIXA_BRL, 0.0))
    caixa.append(dict(id=ID_CAIXA_BRL, nome='Tesouraria (caixa BRL)', veiculo='FIM', mtm=mtm_brl, resultado=0.0, tir=None, pct_pl=pct(mtm_brl)))
    cpr = float(pp_b.loc[pp_b['tipo'] == 'CaixaCPR', 'nav'].sum())           # CaixaCPROutros fica fora do Caixa (R10)
    over = float(pp_b.loc[[str(a).startswith('OVERPRE') for a in pp_b['ativo']], 'nav'].sum())
    mtm_fidc = (cpr + over) * share
    cpr_outros = dict(fim=float(pf_dir.loc[pf_dir['tipo'] == 'CaixaCPROutros', 'nav'].sum()),
                      fidc=float(pp_b.loc[pp_b['tipo'] == 'CaixaCPROutros', 'nav'].sum()) * share)
    res_fidc = float(lv.loc[lv['coluna'] == 'Caixa FIDC', 'valor'].sum()) + over * share
    caixa.append(dict(id='CAIXA_FIDC', nome='Compromissadas e tesouraria do FIDC Altitude PM', veiculo=ROTULO_PM, mtm=mtm_fidc,
                      resultado=res_fidc, tir=None, pct_pl=pct(mtm_fidc)))

    # --- totais e subtotais (com TIR/PME agregadas)
    def agregado(sel_ids, mtm_total, curva_total=None):
        sel = lv['id'].isin(sel_ids).to_numpy()
        if not sel.any():
            return None, None, None, None, None
        ((t_, _), (tcv, _)), c_, (sp_, spcv) = tirs(sel, [mtm_total, curva_total])
        return t_, c_, sp_, tcv, spcv

    def subtotal(sel):
        s = {k: float(sum((r[k] or 0.0) for r in sel)) for k in SOMA_K}
        t_, c_, sp_, tcv, spcv = agregado([r['id'] for r in sel], s['mtm'], s['curva'] if all(r['curva_valida'] for r in sel) else None)
        inv = s['desembolso'] + s['iof']
        s.update(tir=t_, tir_cdi=c_, spread=sp_, tir_curva=tcv, spread_curva=spcv, n=len(sel), pct_pl=pct(s['mtm']),
                 dpi=(s['retornado'] / inv if inv > 0 else None), tvpi=((s['retornado'] + s['mtm']) / inv if inv > 0 else None))
        return s

    subtotais = {}
    for chave, sel in [('ativos', linhas)] + [(c, [r for r in linhas if r['classe'] == c]) for c in ORDEM_CLASSES] \
            + [(v, [r for r in linhas if r['veiculo'] == v]) for v in (ROTULO_DIRETO, ROTULO_PM)]:
        if sel or chave == 'ativos':                    # 'ativos' sempre existe (data base sem ativos: tudo zero, TIR vazia)
            subtotais[chave] = subtotal(sel)
    grupos: dict[str, list] = {}
    for r in linhas:
        grupos.setdefault(r['grupo'] if r['grupo'] not in (None, '', '—') else 'Sem grupo', []).append(r)
    for gname, sel in grupos.items():
        subtotais['g:' + gname] = subtotal(sel)

    mtm_caixa, res_caixa = float(sum(c['mtm'] for c in caixa)), float(sum(c['resultado'] for c in caixa))
    # B5: tesouraria do FIM e CPR do FIDC nao tem fluxo no livro (vem de cotistas / integralizacao, excluidos), por isso o resultado
    # deles e 0; o valor final da TIR do Caixa e do TOTAL tambem os exclui, para TIR e resultado fecharem juntos (vai no payload: o JS
    # que recalcula a TIR s/ MTM do TOTAL apos uma edicao precisa descontar o mesmo valor)
    sem_fluxo = mtm_brl + cpr * share
    t_cx, c_cx, sp_cx, _, _ = agregado([c['id'] for c in caixa], mtm_caixa - sem_fluxo)
    caixa_ativo = dict(id='CAIXA', nome='Caixa (FIM + FIDC Altitude PM + Dolomitas)', mtm=mtm_caixa, resultado=res_caixa,
                       tir=t_cx, tir_cdi=c_cx, spread=sp_cx, pct_pl=pct(mtm_caixa), sem_fluxo=sem_fluxo, componentes=caixa)
    at = subtotais['ativos']
    total = dict(efeito_mtm=at['efeito_mtm'], mtm=at['mtm'] + mtm_caixa, resultado=at['resultado'] + res_caixa,
                 mtm_caixa=mtm_caixa, resultado_caixa=res_caixa, curva=at['curva'] + mtm_caixa, pct_pl=pct(at['mtm'] + mtm_caixa),
                 **{k: at[k] for k in ('desembolso', 'iof', 'fluxo_liquido', 'retornado', 'vendas', 'amortizacao', 'juros', 'aporte_primario', 'compra_secundario')})
    t, tc, sp, tcv, spcv = agregado([r['id'] for r in linhas] + [c['id'] for c in caixa], total['mtm'] - sem_fluxo,
                                    total['curva'] - sem_fluxo if all(r['curva_valida'] for r in linhas) else None)
    total.update(tir=t, tir_cdi=tc, spread=sp, tir_curva=tcv, spread_curva=spcv, fluxo_liquido=total['resultado'] - total['mtm'])
    sem_taxa = [r['id'] for r in linhas if r['base_curva'] == 'Sem taxa de emissão']
    if sem_taxa:
        alertas.append(_al('info', f'Debêntures sem taxa de emissão (curva = MTM, sem TIR s/ MTM): {len(sem_taxa)}',
                        ', '.join(sem_taxa) + '. Sem taxa de emissão a curva não é calculada (R16).', sem_taxa))
    na = [i for i in ids if i in atr.index]
    sem_ipca = [i for i in na if bool(atr.at[i, 'sem_spread_ipca'])]
    if sem_ipca:
        alertas.append(_al('aviso', f'IPCA+ sem spread_ipca: {len(sem_ipca)} ativo(s) sem carrego',
                        ', '.join(sem_ipca) + '. A fonte só traz spread_cdi para eles; ele não é usado no lugar do spread_ipca '
                                 '(indexadores diferentes). O retorno alvo desses ativos só existe se vier do ALVO_MANUAL (use (valor, "IPCA+")), '
                                 'da aba taxas da planilha ou da edição no HTML.', sem_ipca))
    difere = lambda i, c: isinstance(atr.at[i, c], str) and isinstance(atr.at[i, 'indexador'], str) and atr.at[i, c] != atr.at[i, 'indexador']   # noqa: E731
    manual_dif = [f'{i} (manual {atr.at[i, "alvo_manual_ix"]}, ativo {atr.at[i, "indexador"]})' for i in na if difere(i, 'alvo_manual_ix')]
    if manual_dif:
        alertas.append(_al('info', f'Retorno alvo manual em indexador diferente do ativo: {len(manual_dif)}',
                        '; '.join(manual_dif) + '. Confira o ALVO_MANUAL: a curva editável usa o indexador do alvo.',
                        [i for i in na if difere(i, 'alvo_manual_ix')]))
    ix_div = [f'{i} (cadastro {atr.at[i, "indexador"]}, posição {atr.at[i, "ix_pos"]})' for i in na if difere(i, 'ix_pos')]
    if ix_div:
        alertas.append(_al('aviso', f'Indexador do cadastro diferente da posição explodida: {len(ix_div)}',
                        '; '.join(ix_div) + '. O spread usado segue o indexador do cadastro.', [i for i in na if difere(i, 'ix_pos')]))
    for chave, rot in (('bloq_fim', 'FIM direto'), ('bloq_pm', 'FIDC PM')):
        for i, dant in zero[chave].loc[zero[chave]['date'] == base, ['ativo', 'data_ant']].itertuples(index=False):
            alertas.append(_al('aviso', f'{i}: MTM 0 na data base mantido ({rot})',
                            f'A posição de {pd.Timestamp(dant):%d/%m/%Y} não é usada (regra do zero, R6): houve venda, resgate, amortização ou compra '
                                     'do ativo entre as duas datas. Confira a posição.', [i]))
    return dict(linhas=linhas, caixa=caixa, caixa_ativo=caixa_ativo, tempo=tempo, hist_mtm=historico_mtm(D, base, ids, zero), zero=zero, base_tir=int(base_tir), subtotais=subtotais, total=total, pl=pl,
                alertas=alertas, cdi=cdi, ipca=ipca, pf_b=pf_b, pp_b=pp_b, cpr_outros=cpr_outros, L_anos=L_anos, L_fcdi=L_fcdi, a_base=a_base)


# ======================================================================================
# 10. PONTE, CHECAGENS E VISAO DO COTISTA
# ======================================================================================
def kpis_cotista(lv: pd.DataFrame, pl: float, car: dict) -> dict:
    sel = ((lv['fundo'] == 'FIM') & (lv['categoria'] == 'Cotistas')).to_numpy()
    cot = lv[sel]
    cf = -cot['valor'].to_numpy(dtype=float)
    tir = tir_cdi = None
    if len(cf):
        an = np.concatenate([car['L_anos'][sel], car['a_base']])
        tir, _ = xirr(np.append(cf, pl), an)
        tir_cdi, _ = xirr(np.append(cf, -float(np.sum(cf * car['L_fcdi'][sel]))), an)
    liquido = float(cot['valor'].sum())
    return dict(aportes=float(cot.loc[cot['mttp'].isin(MTTP_APORTE), 'valor'].sum()), distribuicoes=-float(cot.loc[cot['mttp'].isin(MTTP_DISTRIB), 'valor'].sum()),
                fluxo_liquido_cotistas=liquido, resultado_fundo=pl - liquido, tir=tir, tir_cdi=tir_cdi,
                spread=(1 + tir) / (1 + tir_cdi) - 1 if tir is not None and tir_cdi is not None else None)


def ponte(D: dict, lv: pd.DataFrame, car: dict, base: pd.Timestamp, share: float, n_nc: int, k: dict) -> tuple[list[dict], list[dict], dict]:
    """R17. Devolve (linhas da ponte, checagens, saldos do fundo). k = kpis do cotista."""
    pl, pf_b, pp_b = car['pl'], car['pf_b'], car['pp_b']
    s_lv = lambda mask: float(lv.loc[mask, 'valor'].sum())                                     # noqa: E731
    s_nav = lambda df, mask: float(df.loc[mask, 'nav'].sum())                                   # noqa: E731
    fim = lv[lv['fundo'] == 'FIM']
    despesas_pagas = float(fim.loc[fim['categoria'] == 'Despesas', 'valor'].sum())
    ajustes_saldo = float(fim.loc[fim['categoria'] == 'Ajuste de saldo', 'valor'].sum())
    pf_dir = pf_b[pf_b['origem'] == FUNDO]
    desp_prov_fim = s_nav(pf_dir, pf_dir['tipo'] == 'Despesa')
    dif_caixa_fim = s_nav(pf_dir, pf_dir['ativo'] == ID_CAIXA_BRL) - float(fim['valor'].sum())
    interno = s_lv(lv['coluna'] == 'Interno FIM↔FIDC')
    iof_fidc = s_lv(lv['coluna'] == 'IOF FIDC')
    desp_fidc = s_lv(lv['coluna'].isin(['Despesas FIDC', 'Ajuste FIDC']))
    desp_prov_fidc = s_nav(pp_b, pp_b['tipo'] == 'Despesa') * share
    dif_caixa_fidc = s_nav(pp_b, pp_b['tipo'].isin(['CaixaCPR', 'CaixaCPROutros'])) * share - s_lv(lv['fonte'] == 'vcra altitude pm')
    dif_boletas = s_lv(lv['coluna'] == 'Coberto pelas boletas') - s_lv(lv['fonte'] == 'trades')
    res_carteira = car['total']['resultado']
    cpr_out_fim, cpr_out_fidc = car['cpr_outros']['fim'], car['cpr_outros']['fidc']
    itens = [
        ('Resultado líquido da carteira (ativos + caixa)', res_carteira, 'Σ coluna Resultado líquido', 'total'),
        ('FIM – despesas pagas', despesas_pagas, 'vcra FIM, categoria Despesas', 'item'),
        ('FIM – ajustes de saldo', ajustes_saldo, 'vcra FIM, MTTP 881', 'item'),
        ('FIM – despesas provisionadas', desp_prov_fim, 'posição FIM, tipo Despesa', 'item'),
        ('FIM – diferença de caixa (caixa BRL – Σ fluxos)', dif_caixa_fim, 'deve ser pequeno', 'dif'),
        ('FIDC – IOF retido na integralização (aplicado pelo FIM – cotas integralizadas)', interno, 'livro, coluna Interno FIM↔FIDC', 'item'),
        ('FIDC – IOF pago pelo FIDC', iof_fidc, 'vcra FIDC, MTTP 1/2', 'item'),
        ('FIDC – despesas pagas (adm., custódia, CETIP, SELIC, ANBIMA, honorários, consultoria)', desp_fidc, 'vcra FIDC', 'item'),
        ('FIDC – despesas provisionadas', desp_prov_fidc, 'posição FIDC, tipo Despesa – participação', 'item'),
        ('FIDC – diferença de caixa (caixa BRL + CPR − Σ fluxos do vcra FIDC)', dif_caixa_fidc, 'deve ser pequeno', 'dif'),
        ('FIDC – diferença vcra − boletas (compras/vendas de debêntures)', dif_boletas, 'deve ser ~0', 'dif'),
        ('FIM – CPR outros (a receber / em trânsito; fora do Caixa)', cpr_out_fim, 'posição FIM, tipo CaixaCPROutros', 'item'),
    ]
    mtm_estimado = sum(r['mtm'] - r['mtm_fonte'] for r in car['linhas'])
    if mtm_estimado:
        itens.append(('Contrapartida do MTM estimado (não é fluxo nem CPR identificado)', -mtm_estimado,
                      'Última posição válida; não altera o PL da fonte', 'item'))
    calculado = float(sum(v for _, v, _, _ in itens))
    prov_total = desp_prov_fim + desp_prov_fidc + cpr_out_fim + cpr_out_fidc - mtm_estimado
    res_saldos = calculado - res_carteira                    # todos os itens menos o resultado da carteira
    saldos = dict(fluxo_liquido=res_saldos - prov_total, mtm=prov_total, resultado=res_saldos, pct_pl=prov_total / pl if pl else None,
                  cpr_outros=cpr_out_fim + cpr_out_fidc)
    linhas = [dict(rotulo=r, valor=v, fonte=f, tipo=t) for r, v, f, t in itens] + [
        dict(rotulo='Resultado calculado', valor=calculado, fonte='soma das linhas acima', tipo='subtotal'),
        dict(rotulo='Resultado do cotista (PL − fluxo líquido de cotistas)', valor=k['resultado_fundo'],
             fonte='vcra FIM, categoria Cotistas; PL = Σ posição', tipo='total')]
    # --- checagens
    ativos_fidc = sum(r['resultado'] for r in car['linhas'] if r['veiculo'] == ROTULO_PM)
    est_fidc = sum(r['mtm'] - r['mtm_fonte'] for r in car['linhas'] if r['veiculo'] == ROTULO_PM)   # MTM estimado (R6) nao esta no FIM
    caixa_fidc = next(c['resultado'] for c in car['caixa'] if c['id'] == 'CAIXA_FIDC')
    pf = D['pos_fim']
    res_pm_cotista = float(pf.loc[(pf['date'] == base) & (pf['origem'] == FUNDO_PM), 'nav'].sum()) + float(fim.loc[fim['id'] == FUNDO_PM, 'valor'].sum())
    dup = pf.duplicated(['date', 'ativo', 'origem', 'tipo'], keep=False) & (pf['date'] == base)
    cotas = fim[(fim['mttp'] == 121) & ~fim['id'].isin(set(CAIXA_IDS) | {FUNDO_PM, 'FUNDO'})]
    n_fora = int((cotas['coluna'] != 'Aporte primário').sum())
    chk = lambda nome, valor, tol, nota, un='R$': dict(nome=nome, valor=float(valor), tolerancia=tol, ok=bool(abs(valor) <= tol), nota=nota, unidade=un)   # noqa: E731
    checagens = [
        chk('Ponte: resultado calculado − resultado do cotista', calculado - k['resultado_fundo'], TOL_CHECAGEM, 'deve ser 0'),
        chk('PL − Σ MTM da carteira − despesas provisionadas − CPR outros', pl - car['total']['mtm'] - prov_total, TOL_CHECAGEM,
            'ativos + caixa + provisões + CPR outros, líquidos da contrapartida do MTM estimado, devem fechar com o PL'),
        chk('Explosão do FIDC: ativos via FIDC + caixa FIDC + itens do FIDC − resultado do FIDC no FIM',
            ativos_fidc - est_fidc + caixa_fidc + interno + iof_fidc + desp_fidc + desp_prov_fidc + dif_caixa_fidc + dif_boletas - res_pm_cotista, TOL_CHECAGEM,
            'deve ser 0 (sem o MTM estimado do FIDC, R6, que não está na posição do FIM)'),
        chk('Lançamentos sem classificação / sem ativo', n_nc, 0, 'deve ser 0', 'n'),
        chk('Aplicações em cotas (MTTP 121) fora de Aporte primário', n_fora, 0,
            f'deve ser 0: cotas emitidas = aporte primário, com ou sem IPO (R5); {len(cotas)} aplicações verificadas', 'n'),
        chk('Posições duplicadas na data base (FIM)', int(dup.sum()), 0, 'deve ser 0', 'n'),
        chk('Diferença de caixa do FIM', dif_caixa_fim, 5_000, 'deve ser pequeno (R$)'),
        chk('Diferença de caixa do FIDC', dif_caixa_fidc, 5_000, 'deve ser pequeno (R$)'),
        chk('Diferença vcra − boletas', dif_boletas, TOL_CHECAGEM, 'deve ser ~0'),
        dict(nome='Participação do FIM no FIDC Altitude PM', valor=share, tolerancia=None, ok=bool(0.0 < share <= 1.001),
             nota='fração do FIDC que o FIM detém (deve estar em (0; 1,001])', unidade='fração'),
    ]
    return linhas, checagens, saldos


# ======================================================================================
# 11. EXECUCAO
# ======================================================================================
def fechar_total(car: dict, saldos: dict) -> None:
    """Caixa como ativo unico, saldos do fundo e TOTAL das posicoes (= PL; resultado = resultado do cotista)."""
    cx, at, pl = car['caixa_ativo'], car['subtotais']['ativos'], car['pl']
    for c in [cx] + cx['componentes']:
        c['fluxo_liquido'] = c['resultado'] - c['mtm']
    saldos['fluxo_liquido'] = saldos['resultado'] - saldos['mtm']
    mtm = at['mtm'] + cx['mtm'] + saldos['mtm']
    res = at['resultado'] + cx['resultado'] + saldos['resultado']
    car['saldos'] = saldos
    car['total_pl'] = dict(**{k: at[k] for k in ('desembolso', 'aporte_primario', 'compra_secundario', 'iof', 'vendas', 'amortizacao', 'juros', 'retornado')},
                           fluxo_liquido=res - mtm, mtm=mtm, curva=at['curva'] + cx['mtm'] + saldos['mtm'], efeito_mtm=at['efeito_mtm'],
                           resultado=res, pct_pl=mtm / pl if pl else None)


# ======================================================================================
# 10b. CARTEIRA EM OUTRAS DATAS (seletor de data da aba Carteira)
# ======================================================================================


def datas_snapshot(D: dict, base: pd.Timestamp) -> list:
    """Datas da Carteira historica (sem a data base, que e a pagina normal): dias com posicao valida (R2) nos ultimos SNAP_MESES
    meses antes da base e o ultimo dia com posicao de cada mes desde o inicio do fundo."""
    p = D['pos_fim']
    datas = pd.DatetimeIndex(sorted(p.loc[p['tipo'].notna() & p['nav'].notna() & (p['date'] < base), 'date'].unique()))
    if datas.empty:
        return []
    fim_mes = set(pd.Series(datas).groupby(datas.to_period('M')).max())
    corte = base - pd.DateOffset(months=SNAP_MESES)
    return [d for d in datas if d > corte or d in fim_mes]


def carteiras_historicas(D: dict, m: dict, datas: list, zero: dict) -> dict:
    """A Carteira (linhas, subtotais, caixa, saldos, totais e KPIs) em cada data d de `datas`, com as mesmas regras de montar_carteira
    + ponte, como se o script rodasse com --data d: fluxos do livro com data <= d (FIDC x participacao de d), MTM da posicao de d
    (com a regra do zero, R6), curva e TIRs ate d. Reaproveita o livro e os quadros ja carregados (nenhuma consulta nova) e
    calcula tudo com numpy por prefixo do livro (o livro esta em ordem de data). Atributos (grupo, emissor, taxas, alvo) sao os da
    data base. Devolve {data: dict(linhas, caixa, caixa_ativo, subtotais, total, saldos, total_pl, kpis, pl, share, ta, taa, fc)}."""
    car, lv, base, share_b = m['carteira'], m['livro'], m['base'], m['share']
    cdi, ipca, tempo, atr = car['cdi'], car['ipca'], car['tempo'], m['atributos']
    alt = Tempo(cdi, base, 365 if tempo.b == 252 else 252)
    n_lv = len(lv)
    L_dt = lv['data'].to_numpy(dtype='datetime64[ns]')
    L_val0, L_anos, L_fcdi = lv['valor'].to_numpy(dtype=float), car['L_anos'], car['L_fcdi']
    L_du = cdi.du(lv['data']) if n_lv else np.zeros(0, dtype=int)
    L_pm = (lv['fundo'] == 'FIDC PM').to_numpy()
    L_id = lv['id'].astype(str).to_numpy()
    L_col, L_cat, L_fonte, L_fundo = (lv[c].astype(str).to_numpy() for c in ('coluna', 'categoria', 'fonte', 'fundo'))
    L_nv = np.array([float(ipca.nivel(x)) for x in lv['data']]) if n_lv else np.zeros(0)
    idx_id = {i: g.index.to_numpy() for i, g in lv.groupby('id', sort=False)}
    fluxo_ativo = np.isin(L_col, FLUXO_COLS) & ~np.isin(L_id, list(NAO_ATIVO))
    pf, pp = D['pos_fim'], D['pos_pm']
    pf, pp = pf[pf['tipo'].notna()], pp[pp['tipo'].notna()]
    pdir = pf[pf['origem'] == FUNDO]
    g_pl = pf.groupby('date')['nav'].sum()
    g_dir = {d: s.droplevel(0) for d, s in pdir.groupby(['date', 'ativo'])['nav'].sum().groupby(level=0)}
    g_pm = {d: s.droplevel(0) for d, s in pp.groupby(['date', 'ativo'])['nav'].sum().groupby(level=0)}
    g_dir_t = pdir.groupby(['date', 'tipo'])['nav'].sum()
    g_pm_t = pp.groupby(['date', 'tipo'])['nav'].sum()
    ok_t = lambda t, i: t in ('Fixed Income', 'Fund') and not _e_caixa_posicao(i) and i not in ATIVOS_EXCLUIR   # noqa: E731
    ids_fim_d = {d: set(x['ativo'][[ok_t(t, i) for t, i in zip(x['tipo'], x['ativo'])]]) for d, x in pdir.groupby('date')}
    ids_pm_d = {d: set(x['ativo'][[ok_t(t, i) and t == 'Fixed Income' for t, i in zip(x['tipo'], x['ativo'])]]) for d, x in pp.groupby('date')}
    over_d = {d: float(s[[str(a).startswith('OVERPRE') for a in s.index]].sum()) for d, s in g_pm.items()}
    num = pf[pf['origem'] == FUNDO_PM].groupby('date')['nav'].sum()
    den = pp.groupby('date')['nav'].sum()
    tipo_pos = pf.drop_duplicates('ativo').set_index('ativo')['tipo']
    o = D['ops']
    ipo = {i: g for i, g in o[(o['primario'] == 'IPO') & (o['exec_taxa'] > 0)].groupby('ativo', sort=False)}
    base_rows = {r['id']: r for r in car['linhas']}
    est_cache, classe_cache = {}, {}
    dd = D.get('duration_altitude', pd.DataFrame())
    if {'codigo_IAM_ativo', 'date', 'duration_du'} <= set(dd):
        dd = dd.assign(dt=_dt(dd['date']), du=pd.to_numeric(dd['duration_du'], errors='coerce'))
        dd = dd[np.isfinite(dd.du) & (dd.du > 0) & dd.dt.notna()].sort_values('dt', kind='stable')
        dur_id = {i: (g['dt'].to_numpy(dtype='datetime64[ns]'), g['du'].to_numpy(dtype=float)) for i, g in dd.groupby('codigo_IAM_ativo', sort=False)}
    else:
        dur_id = {}
    txt = lambda a, k: a.get(k) if isinstance(a.get(k), str) else None                         # noqa: E731

    def estatico(i):
        """Campos que nao dependem da data (os da linha da data base; para ativo fora da base, a mesma conta de montar_carteira)."""
        if i in est_cache:
            return est_cache[i]
        if i in base_rows:
            r = base_rows[i]
            e = {k: r[k] for k in ('grupo', 'emissor', 'indexador', 'indexador_alvo', 'indexador_carrego', 'retorno_alvo', 'taxa_emissao',
                                    'fonte_retorno_alvo', 'fonte_emissao', 'carrego', 'fonte_carrego', 'avisos')}
        else:
            a = atr.loc[i] if i in atr.index else pd.Series(dtype=object)
            alvo, taxa, avisos, fonte_emissao = taxa_e_alvo(a if i in atr.index else None, ipo.get(i))
            carrego = a.get('carrego')
            carrego = float(carrego) if carrego is not None and pd.notna(carrego) else None
            ix_ = txt(a, 'indexador') or '—'
            e = dict(grupo=txt(a, 'grupo') or '—', emissor=txt(a, 'emissor') or txt(a, 'nome') or '—', indexador=ix_,
                     indexador_alvo=txt(a, 'indexador_alvo') or ix_, indexador_carrego=txt(a, 'carrego_ix'), retorno_alvo=alvo, taxa_emissao=taxa,
                     fonte_retorno_alvo=txt(a, 'fonte_retorno_alvo'), fonte_emissao=fonte_emissao,
                     carrego='verificar' if carrego is not None and carrego > 0.5 else carrego, fonte_carrego=txt(a, 'fonte_carrego'), avisos=avisos)
        est_cache[i] = e
        return e

    def classe_de(i, veic):
        if (i, veic) not in classe_cache:
            classe_cache[(i, veic)] = classificar_linha(i, veic, tipo_pos.get(i), atr)
        return classe_cache[(i, veic)]

    U = np.unique(np.concatenate([np.asarray(L_anos, dtype=float), tempo.anos(sorted(datas)) if len(datas) else []]))
    grade = (U, np.exp(np.outer(_XS_TIR, U)))                                  # xirr_por_data: grade de todas as TIRs das datas
    out = {}
    for d in sorted(datas):
        d = pd.Timestamp(d)
        k = int(np.searchsorted(L_dt, np.datetime64(d), side='right'))          # livro ate d (prefixo: livro em ordem de data)
        sh = float(num.get(d, 0.0) / den[d]) if den.get(d, 0) else 0.0          # share_pm(D, d)
        val = L_val0[:k] * np.where(L_pm[:k], sh / share_b if share_b else 1.0, 1.0)
        a_d = float(tempo.anos([d])[0])
        fc_d = float(cdi.fator([d])[0])
        du_d = int(cdi.du([d])[0])
        nv_d = float(ipca.nivel(d))
        anos, fcdi = L_anos[:k], L_fcdi[:k] / fc_d
        nav_fim_src = g_dir.get(d, pd.Series(dtype=float))
        nav_pm_src = g_pm.get(d, pd.Series(dtype=float))
        nav_fim, est_fim = nav_corrigido(nav_fim_src, zero['fim'], d)
        nav_pm, est_pm = nav_corrigido(nav_pm_src, zero['pm'], d)
        pl = float(g_pl.get(d, 0.0))
        pct = lambda x: x / pl if pl else None                                                 # noqa: E731
        dt_t = lambda g, t: float(g.get((d, t), 0.0))                                           # noqa: E731

        def tirs(sel, finais, chutes=None):
            vals, an = val[sel], np.append(anos[sel], a_d)
            tc = -float(np.sum(vals * fcdi[sel])) if len(vals) else 0.0
            res = [xirr_por_data(np.append(vals, f), an, *(c,) if c is not None else (), grade=grade) if f is not None else (None, 0)
                   for f, c in zip(finais, chutes or [None] * len(finais))]
            c_, _ = xirr_por_data(np.append(vals, tc), an, grade=grade)
            sp = [(1 + t) / (1 + c_) - 1 if t is not None and c_ is not None else None for t, _ in res]
            return res, c_, sp

        ids_f = set(L_id[:k][fluxo_ativo[:k]]) - ATIVOS_EXCLUIR
        i_fim, i_pm = ids_fim_d.get(d, set()) | set(est_fim), ids_pm_d.get(d, set()) | set(est_pm)
        linhas = []
        for i in sorted(ids_f | i_fim | i_pm):
            sel = idx_id.get(i, np.zeros(0, dtype=int))
            sel = sel[:int(np.searchsorted(sel, k))]
            fontes = set(L_fundo[sel])
            veic = ROTULO_PM if i in i_pm or fontes == {'FIDC PM'} else ROTULO_DIRETO if i in i_fim or 'FIM' in fontes else ROTULO_PM
            if {'FIM', 'FIDC PM'} <= fontes:
                veic = ROTULO_DIRETO + ' + ' + ROTULO_PM
            classe, e = classe_de(i, veic), estatico(i)
            cols, v = L_col[sel], val[sel]
            soma = lambda c: float(v[cols == c].sum())                                          # noqa: E731
            k_, l_, n_ = -soma('Aporte primário'), -soma('Compra secundário'), -soma('IOF / custos')
            o_, p_, q_ = soma('Vendas'), soma('Amortização'), soma('Juros recebidos')
            m_, r_ = k_ + l_, o_ + p_ + q_
            s_ = r_ - m_ - n_
            mtm_fonte = float(nav_fim_src.get(i, 0.0) + nav_pm_src.get(i, 0.0) * sh)
            mtm = float(nav_fim.get(i, 0.0) + nav_pm.get(i, 0.0) * sh)
            mtm_data = est_fim.get(i, est_pm.get(i))
            x_ = s_ + mtm
            taxa, ix_ = e['taxa_emissao'], e['indexador']
            saldo, base_curva, taxa_curva = mtm, 'Cota do administrador', None
            if 'Debênture' in classe:
                if mtm == 0:
                    saldo, base_curva = 0.0, 'Posição zerada'
                elif taxa is None:
                    base_curva = 'Sem taxa de emissão'
                elif ix_ not in ('CDI+', 'PRE', 'IPCA+'):
                    base_curva = 'Sem indexador'
                else:
                    f_ix = fcdi[sel] if ix_ == 'CDI+' else nv_d / L_nv[sel] if ix_ == 'IPCA+' else np.ones(len(sel))
                    saldo = float(np.sum(-v * f_ix * (1.0 + float(taxa)) ** ((L_du[sel] - du_d) / 252.0)))
                    base_curva, taxa_curva = 'Taxa de emissão', float(taxa)
                    if not np.isfinite(saldo):
                        saldo, base_curva = mtm, 'Índice ausente'
            dts = L_dt[sel]
            primeiro = pd.Timestamp(dts.min()) if len(dts) else None
            compra = dts[np.isin(cols, ['Aporte primário', 'Compra secundário'])]
            entrada = pd.Timestamp(compra.min()) if len(compra) else primeiro
            dias = (d - primeiro).days if primeiro is not None else None
            tir = tir_cdi = spread = tir_curva = spread_curva = None
            n_raizes = 0
            if m_ + n_ > 0:
                curva_ok = base_curva == 'Taxa de emissão'
                ((tir, n_raizes), (tir_curva, _)), tir_cdi, (spread, spread_curva) = tirs(
                    sel, [mtm, saldo if curva_ok else None], [-0.5 if x_ < 0 else 0.1, -0.5 if saldo + s_ < 0 else 0.1])
                if base_curva in CURVA_IGUAL_MTM:
                    tir_curva, spread_curva = tir, spread
            dur = dur_id.get(i)
            j = int(np.searchsorted(dur[0], np.datetime64(d + pd.Timedelta(days=1)), side='left')) - 1 if dur else -1
            linhas.append(dict(
                id=i, classe=classe, veiculo=veic, **e, duration_anos=float(dur[1][j]) / 252 if j >= 0 else None,
                duration_data=pd.Timestamp(dur[0][j]) if j >= 0 else None, mtm_fonte=mtm_fonte, mtm_data=mtm_data,
                primeiro_fluxo=primeiro, entrada=entrada, dias_posicao=(d - entrada).days if entrada is not None else None,
                aporte_primario=k_, compra_secundario=l_, desembolso=m_, iof=n_, vendas=o_, amortizacao=p_, juros=q_, retornado=r_,
                fluxo_liquido=s_, mtm=mtm, curva=saldo, base_curva=base_curva, efeito_mtm=mtm - saldo, resultado=x_,
                tir=tir, tir_cdi=tir_cdi, spread=spread, tir_curva=tir_curva, spread_curva=spread_curva,
                curva_valida=(base_curva == 'Taxa de emissão' or base_curva in CURVA_IGUAL_MTM), dpi=(r_ / (m_ + n_) if m_ + n_ > 0 else None),
                tvpi=((r_ + mtm) / (m_ + n_) if m_ + n_ > 0 else None), pct_pl=pct(mtm), dias=dias,
                curto=bool(dias is not None and dias < DIAS_CURTOS and tir is not None), n_raizes=n_raizes, taxa_curva=taxa_curva,
                tem_posicao=bool(mtm != 0)))
        ordem = {c: j for j, c in enumerate(ORDEM_CLASSES)}
        linhas.sort(key=lambda r: (ordem.get(r['classe'], 99), -r['mtm'], r['id']))
        L_id_k = L_id[:k]

        def agregado(sel_ids, mtm_total, curva_total=None):
            sel = np.isin(L_id_k, list(sel_ids))
            if not sel.any():
                return None, None, None, None, None
            ((t_, _), (tcv, _)), c_, (sp_, spcv) = tirs(sel, [mtm_total, curva_total])
            return t_, c_, sp_, tcv, spcv

        def subtotal(sel):
            s = {kk: float(sum((r[kk] or 0.0) for r in sel)) for kk in SOMA_K}
            t_, c_, sp_, tcv, spcv = agregado([r['id'] for r in sel], s['mtm'], s['curva'] if all(r['curva_valida'] for r in sel) else None)
            inv = s['desembolso'] + s['iof']
            s.update(tir=t_, tir_cdi=c_, spread=sp_, tir_curva=tcv, spread_curva=spcv, n=len(sel), pct_pl=pct(s['mtm']),
                     dpi=(s['retornado'] / inv if inv > 0 else None), tvpi=((s['retornado'] + s['mtm']) / inv if inv > 0 else None))
            return s

        subtotais = {}
        for chave, sel in [('ativos', linhas)] + [(c, [r for r in linhas if r['classe'] == c]) for c in ORDEM_CLASSES] \
                + [(vv, [r for r in linhas if r['veiculo'] == vv]) for vv in (ROTULO_DIRETO, ROTULO_PM)]:
            if sel or chave == 'ativos':
                subtotais[chave] = subtotal(sel)
        grupos: dict = {}
        for r in linhas:
            grupos.setdefault(r['grupo'] if r['grupo'] not in (None, '', '—') else 'Sem grupo', []).append(r)
        for gname, sel in grupos.items():
            subtotais['g:' + gname] = subtotal(sel)
        # caixa (mesma conta de montar_carteira)
        caixa = []
        for i, nome in CAIXA_IDS.items():
            sel = np.nonzero(L_id_k == i)[0]
            mtm = float(sum(nav_fim_src[[_casa(p, a) for a in nav_fim_src.index]].sum() for p in MTM_CAIXA.get(i, [i])))
            res_ = float(val[sel].sum()) + mtm
            tir = None
            if -float(val[sel][np.isin(L_cat[sel], ['Aplicações / compras', 'IOF'])].sum()) > 0:
                tir, _ = xirr_por_data(np.append(val[sel], mtm), np.append(anos[sel], a_d), -0.5 if res_ < 0 else 0.1, grade)
            caixa.append(dict(id=i, nome=nome, veiculo='FIM', mtm=mtm, resultado=res_, tir=tir, pct_pl=pct(mtm)))
        mtm_brl = float(nav_fim_src.get(ID_CAIXA_BRL, 0.0))
        caixa.append(dict(id=ID_CAIXA_BRL, nome='Tesouraria (caixa BRL)', veiculo='FIM', mtm=mtm_brl, resultado=0.0, tir=None, pct_pl=pct(mtm_brl)))
        cpr, over = dt_t(g_pm_t, 'CaixaCPR'), over_d.get(d, 0.0)
        mtm_fidc = (cpr + over) * sh
        cpr_outros = dict(fim=dt_t(g_dir_t, 'CaixaCPROutros'), fidc=dt_t(g_pm_t, 'CaixaCPROutros') * sh)
        res_fidc = float(val[L_col[:k] == 'Caixa FIDC'].sum()) + over * sh
        caixa.append(dict(id='CAIXA_FIDC', nome='Compromissadas e tesouraria do FIDC Altitude PM', veiculo=ROTULO_PM, mtm=mtm_fidc,
                          resultado=res_fidc, tir=None, pct_pl=pct(mtm_fidc)))
        mtm_caixa, res_caixa = float(sum(c['mtm'] for c in caixa)), float(sum(c['resultado'] for c in caixa))
        sem_fluxo = mtm_brl + cpr * sh
        t_cx, c_cx, sp_cx, _, _ = agregado([c['id'] for c in caixa], mtm_caixa - sem_fluxo)
        caixa_ativo = dict(id='CAIXA', nome='Caixa (FIM + FIDC Altitude PM + Dolomitas)', mtm=mtm_caixa, resultado=res_caixa,
                           tir=t_cx, tir_cdi=c_cx, spread=sp_cx, pct_pl=pct(mtm_caixa), sem_fluxo=sem_fluxo, componentes=caixa)
        at = subtotais['ativos']
        total = dict(efeito_mtm=at['efeito_mtm'], mtm=at['mtm'] + mtm_caixa, resultado=at['resultado'] + res_caixa,
                     mtm_caixa=mtm_caixa, resultado_caixa=res_caixa, curva=at['curva'] + mtm_caixa, pct_pl=pct(at['mtm'] + mtm_caixa),
                     **{kk: at[kk] for kk in ('desembolso', 'iof', 'fluxo_liquido', 'retornado', 'vendas', 'amortizacao', 'juros', 'aporte_primario', 'compra_secundario')})
        t, tc, sp, tcv, spcv = agregado([r['id'] for r in linhas] + [c['id'] for c in caixa], total['mtm'] - sem_fluxo,
                                        total['curva'] - sem_fluxo if all(r['curva_valida'] for r in linhas) else None)
        total.update(tir=t, tir_cdi=tc, spread=sp, tir_curva=tcv, spread_curva=spcv, fluxo_liquido=total['resultado'] - total['mtm'])
        # saldos do fundo (mesmos itens da ponte, R17)
        col_k, cat_k, fonte_k, fim_k = L_col[:k], L_cat[:k], L_fonte[:k], L_fundo[:k] == 'FIM'
        s_v = lambda mask: float(val[mask].sum())                                               # noqa: E731
        itens = [total['resultado'], s_v(fim_k & (cat_k == 'Despesas')), s_v(fim_k & (cat_k == 'Ajuste de saldo')), dt_t(g_dir_t, 'Despesa'),
                 float(nav_fim_src.get(ID_CAIXA_BRL, 0.0)) - s_v(fim_k), s_v(col_k == 'Interno FIM↔FIDC'), s_v(col_k == 'IOF FIDC'),
                 s_v(np.isin(col_k, ['Despesas FIDC', 'Ajuste FIDC'])), dt_t(g_pm_t, 'Despesa') * sh,
                 (dt_t(g_pm_t, 'CaixaCPR') + dt_t(g_pm_t, 'CaixaCPROutros')) * sh - s_v(fonte_k == 'vcra altitude pm'),
                 s_v(col_k == 'Coberto pelas boletas') - s_v(fonte_k == 'trades'), cpr_outros['fim']]
        mtm_est = sum(r['mtm'] - r['mtm_fonte'] for r in linhas)
        if mtm_est:
            itens.append(-mtm_est)
        calculado = float(sum(itens))
        prov_total = itens[3] + itens[8] + cpr_outros['fim'] + cpr_outros['fidc'] - mtm_est
        res_saldos = calculado - total['resultado']
        saldos = dict(fluxo_liquido=res_saldos - prov_total, mtm=prov_total, resultado=res_saldos, pct_pl=prov_total / pl if pl else None,
                      cpr_outros=cpr_outros['fim'] + cpr_outros['fidc'])
        c_ = dict(caixa_ativo=caixa_ativo, subtotais=subtotais, pl=pl, cpr_outros=cpr_outros)
        fechar_total(c_, saldos)
        out[d] = dict(linhas=linhas, subtotais=subtotais, caixa_ativo=caixa_ativo, total=total, saldos=saldos, total_pl=c_['total_pl'],
                      kpis=dict(pl=pl, ativos_mtm=at['mtm'], caixa_mtm=mtm_caixa, resultado=total['resultado'], tir=total['tir'], spread=total['spread']),
                      pl=pl, share=sh, ta=a_d, taa=float(alt.anos([d])[0]), fc=fc_d)
    return out


LIN_NUM = ('aporte_primario', 'compra_secundario', 'iof', 'vendas', 'amortizacao', 'juros', 'mtm', 'curva',
           'tir', 'tir_cdi', 'spread', 'tir_curva', 'spread_curva', 'duration_anos')        # colunas numericas da linha no historico
TIR_K = ('tir', 'tir_cdi', 'spread', 'tir_curva', 'spread_curva')
ESTATICOS = ('grupo', 'emissor', 'indexador', 'indexador_alvo', 'indexador_carrego', 'retorno_alvo', 'taxa_emissao', 'fonte_retorno_alvo',
             'fonte_emissao', 'carrego', 'fonte_carrego', 'avisos')


def historico_payload(H: dict, car: dict) -> dict:
    """Carteira das outras datas em forma compacta (a pagina refaz somas, DPI, TVPI e % PL com as mesmas contas do Python):
    por data, as linhas [id, classe, veiculo, base_curva, mtm_data, entrada, primeiro_fluxo, duration_data, n_raizes, *LIN_NUM],
    as TIRs dos subtotais, caixa, total e saldos. R$ em centavos e taxas com 10 casas (so exibicao; a data base nao passa por aqui)."""
    if not H:
        return {}
    cl, vc, bc = [], [], []
    ix = lambda lst, x: lst.index(x) if x in lst else (lst.append(x) or len(lst) - 1)          # noqa: E731
    rd = lambda x, n: None if x is None or not np.isfinite(x) else round(float(x), n)          # noqa: E731
    dd = lambda x: pd.Timestamp(x).strftime('%Y-%m-%d') if x is not None and pd.notna(x) else 0  # noqa: E731
    base_ids = {r['id'] for r in car['linhas']}
    extra, por_data = {}, {}
    for d, h in sorted(H.items()):
        L = []
        for r in h['linhas']:
            if r['id'] not in base_ids and r['id'] not in extra:
                extra[r['id']] = {k: r[k] for k in ESTATICOS}
            L.append([r['id'], ix(cl, r['classe']), ix(vc, r['veiculo']), ix(bc, r['base_curva']), dd(r['mtm_data']), dd(r['entrada']),
                      dd(r['primeiro_fluxo']), dd(r['duration_data']), int(r['n_raizes'])]
                     + [rd(r[k], 2 if k in ('aporte_primario', 'compra_secundario', 'iof', 'vendas', 'amortizacao', 'juros', 'mtm', 'curva')
                           else 8 if k == 'duration_anos' else 10) for k in LIN_NUM])
        cx = h['caixa_ativo']
        por_data[d.strftime('%Y-%m-%d')] = dict(
            L=L, S={k: [rd(v[t], 10) for t in TIR_K] for k, v in h['subtotais'].items()},
            C=[[rd(c['mtm'], 2), rd(c['resultado'], 2), rd(c['tir'], 10)] for c in cx['componentes']],
            CA=[rd(cx['tir'], 10), rd(cx['tir_cdi'], 10), rd(cx['spread'], 10), rd(cx['sem_fluxo'], 2)],
            T=[rd(h['total'][t], 10) for t in TIR_K], SD=[rd(h['saldos']['mtm'], 2), rd(h['saldos']['resultado'], 2), rd(h['saldos']['cpr_outros'], 2)],
            K=[rd(h['pl'], 2), rd(h['share'], 12), h['ta'], h['taa'], h['fc']])
    return dict(datas=sorted(por_data), classes=cl, veiculos=vc, bases_curva=bc, extra=extra, dias_curtos=DIAS_CURTOS,
                regra=f'todo dia com posição nos últimos {SNAP_MESES} meses antes da data base + o último dia com posição de cada mês',
                componentes=[[c['id'], c['nome'], c['veiculo']] for c in car['caixa_ativo']['componentes']], por_data=por_data)


def construir(dados: dict, ate: date | None, inferidos: bool = True, ate_explicito: bool = False,
              atributos_extra: dict | None = None, base_tir: int = 252, historico: bool = True) -> dict:
    D = preparar(dados)
    base = data_base(D, ate)
    share = share_pm(D, base)
    atr = montar_atributos(D, atributos_extra)
    lv, alertas, res, n_nc = montar_livro(D, base, share, inferidos)
    car = montar_carteira(D, lv, base, share, atr, base_tir, zeros_mtm(D, lv, base))
    cot = kpis_cotista(lv, car['pl'], car)
    linhas_ponte, checagens, saldos = ponte(D, lv, car, base, share, n_nc, cot)
    fechar_total(car, saldos)
    cot['cota_fechada'] = {}
    alertas = alertas + car['alertas']
    d1 = date.today() - timedelta(days=1)
    while d1.weekday() >= 5:
        d1 -= timedelta(days=1)
    if base.date() < d1:
        alertas.append(_al('info' if ate_explicito else 'aviso', 'Data base anterior ao último dia útil',
                        f'Última posição válida: {base:%d/%m/%Y}. D-1 esperado: {d1:%d/%m/%Y}. A fonte pode estar incompleta.'))
    linhas = car['linhas']
    curtos = [f'{r["id"]} ({r["dias"]}d)' for r in linhas if r['curto']]
    if curtos:
        alertas.append(_al('info', f'TIR de prazo curto (< {DIAS_CURTOS} dias): {len(curtos)} ativo(s)',
                        ', '.join(curtos) + '. A anualização amplifica o resultado; compare por Resultado, DPI e TVPI.',
                        [r['id'] for r in linhas if r['curto']]))
    alertas += [_al('aviso', f'{r["id"]}: XIRR com {r["n_raizes"]} raizes',
                 'Fluxos com várias trocas de sinal; exibida a raiz mais próxima do chute.', [r['id']]) for r in linhas if r['n_raizes'] > 1]
    cpr = car['cpr_outros']
    z = car['zero']
    bloq = set(z['bloq_fim'].loc[z['bloq_fim']['date'] == base, 'ativo']) | set(z['bloq_pm'].loc[z['bloq_pm']['date'] == base, 'ativo'])   # ja tem alerta R6
    if abs(cpr['fim']) + abs(cpr['fidc']) >= LIMITE_QUEBRA_CAIXA:
        alertas.append(_al('aviso', f'CaixaCPROutros relevante na data base: R$ {brl(cpr["fim"])} (FIM) e R$ {brl(cpr["fidc"])} (FIDC × participação)',
                        'Fica fora do Caixa, em "Saldos do fundo" (CPR outros); o PL continua fechando. Costuma ser resgate/aplicação em trânsito '
                                 'ou posição que sumiu da fonte (veja o alerta de posição ausente).'))
    alertas += [_al('aviso', f'{r["id"]}: posição ausente na data base, sem venda/resgate no livro',
                 f'Desembolso R$ {brl(r["desembolso"])}, retornado R$ {brl(r["retornado"])}, MTM 0 → resultado R$ {brl(r["resultado"])}. '
                          f'Provável falha da fonte (CaixaCPROutros do FIM: R$ {brl(cpr["fim"])}); confira a posição antes de usar o resultado.', [r['id']])
                for r in linhas if not r['tem_posicao'] and r['desembolso'] > 0 and r['retornado'] < 0.5 * r['desembolso'] and r['id'] not in bloq]
    if not any(isinstance(r['retorno_alvo'], (int, float)) for r in linhas):
        alertas.append(_al('aviso', 'Retorno alvo indisponivel',
                        'Nem a posição explodida nem VIEW_FUNDOS_DADOS_ATIVOS trouxeram spread (spread_cdi / spread_ipca); a coluna fica vazia.'))
    vu = lambda c, x: '—' if x is None else f'R$ {brl(x)}' if c['unidade'] == 'R$' else f'{x:g}'  # noqa: E731
    alertas += [_al('erro', f'Checagem falhou: {c["nome"]}', f'valor {vu(c, c["valor"])} (tolerância {vu(c, c["tolerancia"])})')
                for c in checagens if not c['ok']]
    alertas.sort(key=lambda a: {'erro': 0, 'aviso': 1, 'info': 2}[a['nivel']])
    m = dict(D=D, base=base, share=share, base_tir=int(base_tir), tempo_rotulo=car['tempo'].rotulo, atributos=atr, livro=lv, carteira=car,
             ponte=linhas_ponte, checagens=checagens, cotista=cot, alertas=alertas, resolvedor=res)
    t0 = time.perf_counter()
    m['historico'] = carteiras_historicas(D, m, datas_snapshot(D, base), car['zero']) if historico else {}
    LOG.info('OK | carteira em %s outras datas (seletor) em %.1fs', len(m['historico']), time.perf_counter() - t0)
    return m


def tir_cota_fechada(base: pd.Timestamp) -> dict:
    """TIR da cota do FIM (VIEW_FUNDOS_COTAS_PL) com o _solve_irr do ScriptsV2: nominal e sobre o benchmark. {} se nao houver dados."""
    pasta = str(Path.home() / 'Banco Itaú SA' / 'Asset_Credito_Estruturado - Documentos' / 'Gestão' / 'ScriptsV2')
    if pasta not in sys.path:
        sys.path.insert(0, pasta)
    from Funcoes.ce_utils.performance import _solve_irr
    from Funcoes.ce_utils import date as ce_date
    try_retry = _try_retry()
    c = try_retry(f"""SELECT [date], codigo_IAM_fundo, patrimonio, qt_cotas, cota, cota_benchmark, dividendo FROM dbo.VIEW_FUNDOS_COTAS_PL
                      WHERE codigo_IAM_fundo = '{FUNDO}' AND [date] < '{(base + pd.Timedelta(days=1)):%Y-%m-%d}' ORDER BY [date]""", BANCO)
    c = c.assign(date=pd.to_datetime(c['date']).dt.normalize()).sort_values('date')
    if len(c) < 2:
        return {}
    if c['date'].isna().any() or c['date'].duplicated().any():
        raise ValueError('Datas da cota nulas ou duplicadas.')
    cols = ['patrimonio', 'qt_cotas', 'cota', 'cota_benchmark', 'dividendo']
    c[cols] = c[cols].apply(pd.to_numeric)
    c['dividendo'] = c['dividendo'].fillna(0)
    if not np.isfinite(c[cols].to_numpy(dtype=float)).all():
        raise ValueError('Dados de cota com valores não finitos.')
    if (c[['cota', 'cota_benchmark']] <= 0).any().any():
        raise ValueError('Cota e cota benchmark devem ser positivas.')
    original = ce_date.try_retry
    try:
        ce_date.try_retry = lambda consulta: try_retry(consulta, BANCO)
        feriados = np.asarray(ce_date.get_holiday_list(), dtype='datetime64[D]')
    finally:
        ce_date.try_retry = original
    datas = c['date'].to_numpy(dtype='datetime64[D]')
    anos = np.busday_count(datas[0], datas, busdaycal=np.busdaycalendar(holidays=feriados)) / 252
    pl = c['patrimonio'].to_numpy(dtype=float)
    entradas = (c['qt_cotas'].diff().fillna(0) * c['cota']).to_numpy(dtype=float, copy=True)
    entradas[0] = pl[0]
    fluxos = (c['dividendo'] * c['qt_cotas']).to_numpy(dtype=float) - entradas
    fluxos[-1] += pl[-1]
    return dict(spread=float(_solve_irr(fluxos / c['cota_benchmark'].to_numpy(dtype=float), anos)), nominal_aa=float(_solve_irr(fluxos, anos)),
                data=c['date'].iloc[-1])


# ======================================================================================
# 12. PAGINA (constante HTML + __DADOS__)
# ======================================================================================
def _limpa(o):
    """Converte numpy/pandas em tipos JSON; NaN/inf viram null."""
    if isinstance(o, dict):
        return {str(k): _limpa(v) for k, v in o.items()}
    if isinstance(o, (list, tuple, set)):
        return [_limpa(v) for v in o]
    if isinstance(o, (pd.Timestamp, datetime, date)):
        return pd.Timestamp(o).strftime('%Y-%m-%d')
    if isinstance(o, np.integer):
        return int(o)
    if isinstance(o, (float, np.floating)):
        return None if (np.isnan(o) or np.isinf(o)) else float(o)
    if isinstance(o, np.bool_):
        return bool(o)
    return None if o is pd.NaT else o


def montar_payload(m: dict, meta: dict) -> dict:
    car, lv, ref = m['carteira'], m['livro'], m['resolvedor']
    livro = [list(r) for r in zip(lv['data'].dt.strftime('%Y-%m-%d'), *(lv[c] for c in LV_COLS[1:]))]
    tickers = []
    pares = lv[lv['id'] != 'FUNDO'].drop_duplicates(['fonte', 'ticker_vcra', 'id'])
    for fonte, tk, mttp, i in zip(pares['fonte'], pares['ticker_vcra'], pares['mttp'], pares['id']):
        tk = str(tk)
        if fonte == 'trades':
            continue
        origem = ('regra do FIDC (R7)' if fonte == 'vcra altitude pm' else 'tabela S8' if tk.upper() in ref.mapa or f'{tk}|{mttp}'.upper() in ref.mapa
                  else 'automático: ' + ref.auditoria[tk][1] if tk in ref.auditoria else 'sem mapa')
        tickers.append([fonte, tk, i, origem])
    st = car['subtotais']
    datas = sorted(set(lv['data']))
    chaves = [d.strftime('%Y-%m-%d') for d in datas]
    tau = dict(zip(chaves, car['tempo'].anos(datas).tolist()))
    alt = Tempo(car['cdi'], m['base'], 365 if m['base_tir'] == 252 else 252)          # a outra convencao, para a pagina comparar
    return _limpa(dict(
        meta=meta, tau=tau,
        kpis=dict(pl=car['pl'], ativos_mtm=st['ativos']['mtm'], caixa_mtm=car['total']['mtm_caixa'],
                  resultado=car['total']['resultado'], tir=car['total']['tir'], spread=car['total']['spread'], cotista=m['cotista']),
        linhas=[dict(r) for r in car['linhas']], caixa_ativo=car['caixa_ativo'], saldos=car['saldos'], total_pl=car['total_pl'],
        total_com_caixa=car['total'], subtotais=st, ponte=m['ponte'], checagens=m['checagens'], alertas=m['alertas'], livro=livro, ordem_classes=ORDEM_CLASSES,
        regras=dict(texto=REGRAS_TEXTO, mttp=[[k, v] for k, v in sorted({**REGRAS_MTTP_FIDC, **REGRAS_MTTP}.items())],
                    mttp_fidc=sorted(REGRAS_MTTP_FIDC), mapa=[[k, v] for k, v in MAPA_TICKER.items()],
                    caixa=[[k, v, MTM_CAIXA.get(k, [k])] for k, v in CAIXA_IDS.items()], tickers=tickers,
                    parametros=[['Data base (R2)', meta['base']], ['Participação do FIM no FIDC Altitude PM', m['share']],
                                ['Capital comprometido (R$)', meta.get('capital')],
                                ['Convenção de tempo da TIR (BASE_TIR)', meta['tir_rotulo']],
                                ['Limite de quebra de caixa para ajuste inferido (R9)', LIMITE_QUEBRA_CAIXA],
                                ['Tolerância do ajuste inferido', TOL_AJUSTE_INFERIDO],
                                ['Faixa de taxa de emissão aceita (decimal)', list(TAXA_PLAUSIVEL)],
                                ['Dias mínimos para TIR anualizada sem aviso', DIAS_CURTOS],
                                ['Retorno alvo manual (pontos %, CDI+)', ALVO_MANUAL],
                                ['Ajustes inferidos', 'ligados' if meta['inferidos'] else 'desligados']]),
        # chaves novas (a pagina funciona sem elas)
        tau_alt=dict(zip(chaves, alt.anos(datas).tolist())), tau_alt_rotulo=alt.rotulo, cdi_fator=dict(zip(chaves, car['cdi'].fator(datas).tolist())),
        hist_mtm=car['hist_mtm'], limites=LIMITES, historico=historico_payload(m.get('historico'), car),
    ))


# Pagina: HTML + CSS + JS, sem rede; __DADOS__ recebe o JSON do payload.
# Pagina: HTML + CSS + JS, sem rede; __DADOS__ recebe o JSON do payload.
HTML = r'''<!doctype html>
<html lang="pt-BR"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Altitude FIM | Carteira</title>
<style>
:root{--navy:#1F2A4D;--navyl:#1F2A4D;--lar:#EC7000;--lars:#FDF0E3;--bg:#F6F7FA;--card:#FFFFFF;--line:#E3E6EE;--tx:#16191F;--mu:#5F6779;--pos:#1F7A4D;--neg:#B42318;--warn:#A86400;--cdi:#8A93A6;--bar:#1F2A4D;--hov:#F1F3F8;--grid:#EEF0F5;--sub:#EEF2F9;--tot:#E1E8F5}
[data-theme=dark]{--navy:#C9D3EE;--navyl:#8FA3D9;--lar:#FF8A1F;--lars:#3A2612;--bg:#0E1424;--card:#161E33;--line:#26304A;--tx:#E7EBF3;--mu:#98A2B8;--pos:#4CCB8F;--neg:#F0807C;--warn:#E0A94A;--cdi:#7F89A0;--bar:#0B1020;--hov:#1C2640;--grid:#202A44;--sub:#1B2440;--tot:#25315A}
*{box-sizing:border-box}
body{margin:0;font:12.5px/1.45 "Segoe UI",system-ui,-apple-system,Roboto,Arial,sans-serif;color:var(--tx);background:var(--bg);font-variant-numeric:tabular-nums}
button,input,select{font:inherit;color:inherit}
header{position:sticky;top:0;z-index:30;background:var(--bar);color:#fff;border-bottom:3px solid var(--lar)}
.hin{max-width:1440px;margin:0 auto;padding:10px 20px 0}
.top{display:flex;flex-wrap:wrap;gap:8px 16px;align-items:center}
h1{font-size:18px;font-weight:600;margin:0;white-space:nowrap}
.hsub{font-size:11.5px;color:#c8cde0}.hsub b{color:#fff;font-weight:600}.hsub .am{color:#FFD08A}
.hctl{margin-left:auto;display:flex;flex-wrap:wrap;gap:8px;align-items:center}
.hb,#q{background:rgba(255,255,255,.08);border:1px solid rgba(255,255,255,.22);color:#fff;border-radius:6px;padding:4px 10px;cursor:pointer}
.hb.pri{background:var(--lar);border-color:var(--lar);font-weight:600}
#q{width:210px;cursor:text}#q::placeholder{color:#c8cde0}
.seg{display:inline-flex;border:1px solid rgba(255,255,255,.22);border-radius:6px;overflow:hidden}
.seg span{padding:4px 9px;cursor:pointer;font-size:11.5px;color:#dfe3ee;user-select:none}
.seg span.on{background:var(--lar);color:#fff;font-weight:600}.seg span+span{border-left:1px solid rgba(255,255,255,.12)}
.srch{position:relative}
#qres{position:absolute;right:0;top:calc(100% + 6px);width:400px;background:var(--card);color:var(--tx);border:1px solid var(--line);border-radius:10px;box-shadow:0 12px 30px rgba(0,0,0,.25);display:none;z-index:50;max-height:420px;overflow:auto}
#qres.on{display:block}#qres div{padding:7px 12px;cursor:pointer;display:flex;justify-content:space-between;gap:10px}
#qres div.sel,#qres div:hover{background:var(--hov)}#qres small{color:var(--mu)}
#nav{display:flex;gap:2px;margin-top:8px;flex-wrap:wrap}
#nav a{padding:7px 13px 6px;color:#c8cde0;cursor:pointer;font-weight:600;border-bottom:3px solid transparent;margin-bottom:-3px;user-select:none}
#nav a.on{color:#fff;border-color:var(--lar)}
#nav .cnt{background:var(--neg);color:#fff;border-radius:9px;padding:0 6px;font-size:10.5px;margin-left:6px}#nav .cnt.ok{background:var(--pos)}
main{max-width:1440px;margin:0 auto;padding:16px 20px 60px}
.tab{display:none}.tab.on{display:block}
.sl{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:16px 20px;margin-bottom:18px}
.sl>h2{font-size:11px;letter-spacing:.08em;text-transform:uppercase;color:var(--lar);font-weight:600;margin:0 0 6px;display:flex;align-items:center;gap:8px;min-height:22px}
.sl>h2 .tools{margin-left:auto;display:flex;gap:6px;align-items:center;text-transform:none;letter-spacing:0;font-weight:400;color:var(--mu)}
.take{font-size:14.5px;margin:0 0 14px;max-width:140ch}.take b{color:var(--navy)}
.info{color:var(--mu);cursor:help;font-weight:400}
.kpis{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:12px}
.kpis.k4{grid-template-columns:repeat(4,minmax(0,1fr))}
@media(max-width:1200px){.kpis{grid-template-columns:repeat(3,minmax(0,1fr))}}
@media(max-width:700px){.kpis,.kpis.k4{grid-template-columns:repeat(2,minmax(0,1fr))}}
.kpi{border:1px solid var(--line);border-left:3px solid var(--line);border-radius:10px;padding:9px 12px;min-width:0}
.kpi.p{border-left-color:var(--lar)}.kpi.n{border-left-color:var(--navyl)}
.kpi .l{font-size:10.5px;text-transform:uppercase;letter-spacing:.04em;color:var(--mu);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.kpi .v{font-size:21px;font-weight:600;line-height:1.3;white-space:nowrap}
.kpis.k4 .kpi .v{font-size:17px}
.kpis.k4 .kpi .s{white-space:normal}
.kpi .s{font-size:11px;color:var(--mu);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.kpi[data-tip]{cursor:help}
.cbar{height:4px;border-radius:2px;background:var(--line);margin:5px 0 2px;overflow:hidden}.cbar i{display:block;height:100%;background:var(--navyl)}
.bar{display:flex;flex-wrap:wrap;gap:6px 8px;align-items:center;margin:0 0 10px;color:var(--mu);font-size:11.5px}
.sg{display:inline-flex;border:1px solid var(--line);border-radius:6px;overflow:hidden;background:var(--card)}
.sg span{padding:3px 9px;cursor:pointer;font-size:11.5px;color:var(--mu);user-select:none}
.sg span.on{background:var(--navyl);color:var(--card);font-weight:600}.sg span+span{border-left:1px solid var(--line)}
.chip{display:inline-flex;align-items:center;gap:5px;border:1px solid var(--line);border-radius:12px;padding:2px 9px;font-size:11.5px;color:var(--mu);white-space:nowrap;background:var(--card)}
.chip.on{border-color:var(--navyl);color:var(--navy);font-weight:600}.chip.cl{cursor:pointer;user-select:none}
.chip i.gd{display:inline-block;width:8px;height:8px;border-radius:2px;background:var(--g)}.chip:not(.on) i.gd{opacity:.3}
.btn{border:1px solid var(--line);background:var(--card);border-radius:6px;padding:3px 9px;cursor:pointer;color:var(--mu);font-weight:600;font-size:11.5px;user-select:none;white-space:nowrap}
.btn:hover{border-color:var(--navyl);color:var(--navy)}.btn.alt{border-color:var(--lar);color:var(--lar)}
input.sel,select.sel{border:1px solid var(--line);background:var(--card);border-radius:6px;padding:3px 7px;font-size:11.5px}
.tw{overflow:auto;max-height:72vh;border:1px solid var(--line);border-radius:8px}
table.t{width:100%;border-collapse:separate;border-spacing:0}
table.t th{background:var(--bg);color:var(--mu);font-size:11px;font-weight:600;text-transform:uppercase;letter-spacing:.04em;text-align:right;padding:6px 8px;border-bottom:2px solid var(--navyl);position:sticky;top:0;z-index:2;cursor:pointer;user-select:none;vertical-align:bottom}
table.t th .un{text-transform:none;letter-spacing:0;font-weight:400;white-space:nowrap}
table.t.ns th{cursor:default;position:static}
table.t td{padding:0 8px;height:29px;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap;background:var(--card)}
table.t .l{text-align:left}
table.t td.l{max-width:300px;overflow:hidden;text-overflow:ellipsis}
table.t td.wrap{white-space:normal;max-width:none;overflow-wrap:anywhere;height:auto;padding-top:4px;padding-bottom:4px}
table.t tbody tr:hover td{background:var(--hov)}
table.t tr.tot td{font-weight:600;background:var(--sub)}
table.t tr.tot2 td{font-weight:700;background:var(--tot);color:var(--navy);border-top:2px solid var(--navyl);border-bottom:2px solid var(--navyl)}
table.t tr.tot2 td .mu{color:var(--mu)}table.t tr.tot2 td.neg{color:var(--neg)}
table.t td.agm{color:var(--mu)}table.t tr.tot2 td.agm{color:var(--navy)}table.t td.agm sup{font-size:9px;margin-left:1px}
table.t tr.grp td{font-weight:600;color:var(--navy);background:var(--bg);cursor:pointer}
table.t tr.cx td{font-weight:600;cursor:pointer;background:var(--bg)}
table.t tr.mut td,table.t tr.mut a.lk{color:var(--mu)}
table.t tr.sd td{color:var(--mu);background:var(--bg)}
table.t tr.cxc td:first-child{padding-left:24px}
#ctab table.t{font-size:calc(12.5px * var(--tz,1));width:max-content;min-width:100%}
#ctab table.t th{font-size:calc(10.5px * var(--tz,1));border-bottom:3px solid var(--g,var(--navyl));padding:calc(6px * var(--tz,1)) calc(8px * var(--tz,1))}
#ctab table.t td{height:calc(30px * var(--tz,1));padding:0 calc(8px * var(--tz,1))}
#ctab .tw{max-height:none}
#ctab .s0,#ctab .s1,#ctab .s2{position:sticky;z-index:1}#ctab th.s0,#ctab th.s1,#ctab th.s2{z-index:3}#ctab .s0{left:0}#ctab .s1{left:var(--l1,0)}#ctab .s2{left:var(--l2,0)}#ctab .s2,#ctab td[colspan]{box-shadow:1px 0 0 var(--line)}
#cwrap{max-height:max(380px,calc(100vh - 130px))}
#ctab tr[data-ra]{cursor:pointer}
#ctab table.h-tax .gtax,#ctab table.h-fl .gfl,#ctab table.h-pos .gpos,#ctab table.h-ret .gret,#ctab table.h-peso .gpeso{display:none}
.gid{--g:#5B7BB5}.gtax{--g:#537A93}.gfl{--g:#EC7000}.gpos{--g:#3FA37F}.gret{--g:#C98A1A}.gpeso{--g:#8E6BB0}
.pbar{background-image:linear-gradient(90deg,color-mix(in srgb,var(--navyl) 16%,transparent) var(--p),transparent var(--p))!important}
.pos{color:var(--pos)}.neg{color:var(--neg)}.mu{color:var(--mu)}.warn{color:var(--warn)}
.ok{color:var(--pos);font-weight:700}.err{color:var(--neg);font-weight:700}
a.lk{color:var(--navy);text-decoration:none;border-bottom:1px dotted var(--mu);cursor:pointer;font-weight:600}
a.lk:hover{color:var(--lar);border-color:var(--lar)}
.vh{font-size:10px;border-radius:4px;padding:0 5px;margin-left:5px;font-weight:600;background:var(--bg);color:var(--mu)}
.vh.dir{background:#EAF4EE;color:#25704A}.vh.pm{background:#E8EEFB;color:#36559A}
[data-theme=dark] .vh.dir,[data-theme=dark] .vh.pm{background:var(--sub);color:var(--navy)}
.vh.inf{background:var(--lars);color:var(--warn)}
.dot{display:inline-block;width:7px;height:7px;border-radius:50%;margin-right:4px;vertical-align:1px}
.d-taxa{background:var(--pos)}.d-sem{border:1.5px solid var(--warn)}.d-ed{background:var(--lar)}
.flag{display:inline-block;margin-left:5px;cursor:help;font-size:10.5px}.fe{color:var(--neg)}.fa{color:var(--warn)}
input.ed{width:calc(62px * var(--tz,1));text-align:right;padding:1px 5px;border:1px solid var(--line);border-radius:4px;background:var(--card)}
input.ed:focus{outline:2px solid var(--lar);border-color:var(--lar)}
input.ed.on{background:var(--lars);border-color:var(--lar);font-weight:700}
input.ed.inv{border-color:var(--neg)}
.ix{color:var(--mu);font-size:11px}
.dsel{display:inline-flex;gap:6px;align-items:center;font-size:12px;font-weight:400;text-transform:none;letter-spacing:0;color:var(--tx)}
.banner{border:1px solid var(--lar);background:var(--lars);border-radius:8px;padding:6px 12px;margin:0 0 10px}
.empty{color:var(--mu);padding:16px 0;text-align:center}
.foot{color:var(--mu);font-size:11px;margin:8px 0 0}
.g2{display:grid;grid-template-columns:minmax(0,3fr) minmax(0,2fr);gap:16px}
@media(max-width:1100px){.g2{grid-template-columns:1fr}}
.ch{width:100%;height:auto;display:block}.ch text{font-size:10.5px;fill:var(--mu)}
.leg{display:flex;flex-wrap:wrap;gap:4px 14px;color:var(--mu);font-size:11px;margin-top:4px}
.leg i{display:inline-block;width:10px;height:10px;margin-right:4px;vertical-align:-1px;border-radius:2px}
.hit{cursor:pointer}.hit:hover{opacity:.8}
.al{border:1px solid var(--line);border-left:3px solid var(--mu);border-radius:6px;padding:6px 10px;margin-bottom:6px}
.al.erro{border-left-color:var(--neg)}.al.aviso{border-left-color:var(--warn)}.al.info{border-left-color:var(--navyl)}
.al b{display:block;font-weight:600}.al span{color:var(--mu)}.al .ids{display:block;margin-top:2px;font-size:11.5px}
.tg{font-size:10px;border-radius:4px;padding:0 5px;margin-left:6px;background:var(--lars);color:var(--warn);font-weight:600}
.rg p{margin:0 0 8px;max-width:150ch;line-height:1.5}
.form{font-family:Consolas,"Cascadia Mono",monospace;font-size:12px;background:var(--bg);border-radius:6px;padding:1px 6px}
.met{margin:0;padding:0;list-style:none}.met li{padding:7px 0;border-bottom:1px solid var(--line)}.met li:last-child{border:0}.met li b{color:var(--navy)}
details.more{margin:6px 0}details.more>summary{cursor:pointer;color:var(--navy);font-weight:600;padding:4px 0}
.cb{position:relative;display:inline-block;width:min(560px,100%)}
#cb{width:100%;border:1px solid var(--line);border-radius:6px;padding:5px 9px;background:var(--card)}
#cb:focus{outline:2px solid var(--lar);border-color:var(--lar)}
#cbl{display:none;position:absolute;left:0;right:0;top:calc(100% + 3px);z-index:20;background:var(--card);border:1px solid var(--line);border-radius:8px;box-shadow:0 10px 24px rgba(0,0,0,.18);max-height:360px;overflow:auto}
#cbl.on{display:block}#cbl div{padding:5px 10px;cursor:pointer;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}#cbl div.sel,#cbl div:hover{background:var(--hov)}
.dh{display:flex;gap:12px;align-items:flex-start}
.dh h2{margin:0;font-size:20px;font-weight:600;color:var(--navy)}
.dh .nav{margin-left:auto;display:flex;gap:6px;flex-shrink:0}
.chips{margin:8px 0 4px;display:flex;flex-wrap:wrap;gap:4px}
.ds{margin-top:20px}.ds h4{font-size:11px;letter-spacing:.08em;text-transform:uppercase;color:var(--lar);margin:0 0 8px;font-weight:600}
#dim{position:fixed;inset:0;background:rgba(10,15,30,.35);z-index:39;display:none}#dim.on{display:block}
#drw{position:fixed;top:0;right:0;height:100vh;width:min(820px,100%);background:var(--card);box-shadow:-10px 0 30px rgba(0,0,0,.28);transform:translateX(105%);transition:transform .16s ease-out;z-index:40;overflow-y:auto;overflow-x:hidden;padding:18px 24px 40px}
#drw.on{transform:none}#drw .g2{grid-template-columns:1fr}#drw table.t td.l{max-width:180px}
#tip{position:fixed;display:none;z-index:99;pointer-events:none;background:#16191Fee;color:#fff;border-radius:6px;padding:6px 9px;font-size:12px;line-height:1.45;max-width:380px;box-shadow:0 4px 14px #0004}
#tip b{color:#FFD9B0}
@media print{header,#drw,#dim,.bar,.tools,.btn{display:none!important}body{background:#fff}.sl{break-inside:avoid;border:0}.tw{max-height:none!important;overflow:visible}}
</style></head><body>
<header><div class="hin"><div class="top">
<div><h1>Altitude FIM | Carteira</h1><div class="hsub" id="sub"></div></div>
<div class="hctl"><span class="hsub">Unidade</span><div class="seg" id="unidade" title="Unidade dos valores em reais"></div>
<div class="srch"><input id="q" placeholder="Buscar ativo ou grupo  ( / )" title="Busca por ativo, emissor, grupo ou caixa (atalho: /)" autocomplete="off" spellcheck="false"><div id="qres"></div></div>
<button class="hb pri" id="btnxl" title="Baixa um .xlsx com Carteira, Caixa, Livro, Ponte, Checagens, Alertas e Parâmetros (valores em R$)">Exportar Excel</button>
<button class="hb" id="tema" title="Tema claro / escuro">◐</button></div></div>
<nav id="nav"></nav></div></header>
<main id="main"></main>
<div id="dim"></div><aside id="drw" aria-label="Ficha"></aside><div id="tip"></div>
<script type="application/json" id="dados">__DADOS__</script>
<script>
"use strict";
const D=JSON.parse(document.getElementById('dados').textContent);
const UI=!(typeof window!=='undefined'&&window.__SEM_UI);
const $=id=>document.getElementById(id);
/* ---------------- formatos pt-BR ---------------- */
const UN={rs:{f:1,d:0,l:'R$'},mil:{f:1e3,d:0,l:'R$ mil'},mi:{f:1e6,d:2,l:'R$ milhões'}};
let un='mi';
const ok=x=>typeof x==='number'&&isFinite(x);
const NFC=[],NF=d=>NFC[d]||(NFC[d]=new Intl.NumberFormat('pt-BR',{minimumFractionDigits:d,maximumFractionDigits:d}));   /* formatador em cache: toLocaleString recria um por chamada */
const fmt=(x,d=2)=>{if(!ok(x))return '—';if(Number(x.toFixed(d))===0)x=0;return NF(d).format(x).replace('-','−');};
const money=x=>ok(x)?fmt(x/UN[un].f,UN[un].d):'—';
const pc=(x,d=2)=>ok(x)?fmt(x*100,d)+'%':'—';
const pc1=x=>pc(x,(D.meta.dec||{}).pct??1);   /* DEC_PCT_HTML */
const bp=x=>ok(x)?(Math.round(x*1e4)>0?'+':'')+fmt(x*1e4,0):'—';
const mult=x=>ok(x)?fmt(x,2)+'x':'—';
const dual=v=>money(v)+' '+UN[un].l+(un!=='rs'&&ok(v)?' <span style="opacity:.75">(R$ '+fmt(v,2)+')</span>':'');   /* tooltip: unidade + R$ cheio */
const pv=v=>Array.isArray(v)?v.map(pv).join(' – '):v==null?'—':typeof v==='number'?v.toLocaleString('pt-BR',{maximumFractionDigits:4}):typeof v==='object'?Object.entries(v).map(([k,x])=>k+' '+pv(x)).join(' · '):/^\d{4}-\d\d-\d\d$/.test(v)?dt(v):String(v);
const dt=s=>s?String(s).slice(0,10).split('-').reverse().map((p,i)=>i===2?p.slice(2):p).join('/'):'—';
const tx=(ix,v)=>{if(v==='verificar')return 'verificar';if(!ok(v))return '—';return ((ix&&ix!=='–'&&ix!=='—')?ix+' ':'')+pc(v);};
const cdi=x=>ok(x)?(x>=0?'CDI+':'CDI−')+fmt(Math.abs(x)*100,2)+'%':'—';
const esc=s=>String(s==null?'':s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const sg=(x,t)=>'<span class="'+(ok(x)&&x<0&&/[1-9]/.test(t)?'neg':'')+'">'+t+'</span>';
const norm=s=>String(s||'').normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
const CAP=D.meta.capital,TIRB=D.meta.tir_rotulo;let TAU=D.tau||{};

/* ---------------- exportacao para Excel (.xlsx gerado no navegador, sem bibliotecas) ---------------- */
const XL={
 esc:s=>String(s).replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F]/g,'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;'),
 col:n=>{let s='';n++;while(n>0){const m=(n-1)%26;s=String.fromCharCode(65+m)+s;n=Math.floor((n-1)/26);}return s;},
 serial:iso=>{const p=String(iso).slice(0,10).split('-').map(Number);return Math.round((Date.UTC(p[0],p[1]-1,p[2])-Date.UTC(1899,11,30))/86400000);}
};
const CRC_T=(()=>{const t=new Uint32Array(256);for(let n=0;n<256;n++){let c=n;for(let k=0;k<8;k++)c=c&1?0xEDB88320^(c>>>1):c>>>1;t[n]=c>>>0;}return t;})();
function crc32(b){let c=0xFFFFFFFF;for(let i=0;i<b.length;i++)c=CRC_T[(c^b[i])&255]^(c>>>8);return (c^0xFFFFFFFF)>>>0;}
function zipStore(files){
 const enc=new TextEncoder(),parts=[],central=[];let off=0;const n=new Date();
 const tm=((n.getHours()<<11)|(n.getMinutes()<<5)|(n.getSeconds()>>1))&0xFFFF,dd=(((n.getFullYear()-1980)<<9)|((n.getMonth()+1)<<5)|n.getDate())&0xFFFF;
 for(const f of files){const nm=enc.encode(f.name),data=enc.encode(f.text),crc=crc32(data);
  const lh=new DataView(new ArrayBuffer(30));lh.setUint32(0,0x04034b50,true);lh.setUint16(4,20,true);lh.setUint16(6,0x0800,true);lh.setUint16(8,0,true);lh.setUint16(10,tm,true);lh.setUint16(12,dd,true);
  lh.setUint32(14,crc,true);lh.setUint32(18,data.length,true);lh.setUint32(22,data.length,true);lh.setUint16(26,nm.length,true);lh.setUint16(28,0,true);
  parts.push(new Uint8Array(lh.buffer),nm,data);
  const ch=new DataView(new ArrayBuffer(46));ch.setUint32(0,0x02014b50,true);ch.setUint16(4,20,true);ch.setUint16(6,20,true);ch.setUint16(8,0x0800,true);ch.setUint16(10,0,true);ch.setUint16(12,tm,true);ch.setUint16(14,dd,true);
  ch.setUint32(16,crc,true);ch.setUint32(20,data.length,true);ch.setUint32(24,data.length,true);ch.setUint16(28,nm.length,true);ch.setUint32(42,off,true);
  central.push(new Uint8Array(ch.buffer),nm);off+=30+nm.length+data.length;}
 const cd=central.reduce((a,b)=>a+b.length,0),end=new DataView(new ArrayBuffer(22));
 end.setUint32(0,0x06054b50,true);end.setUint16(8,files.length,true);end.setUint16(10,files.length,true);end.setUint32(12,cd,true);end.setUint32(16,off,true);
 return new Blob([...parts,...central,new Uint8Array(end.buffer)],{type:'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'});
}
/* estilos (cellXfs): 0 texto · 1 cabecalho · 2 R$ · 3 % · 4 data · 5 multiplo · 6 texto negrito · 7 R$ negrito · 8 texto negrito c/ fundo · 9 % negrito · 10 multiplo negrito · 11 inteiro · 12 inteiro negrito */
const XS={n:2,p:3,x:5,d:4,i:11},XSB={n:7,p:9,x:10,d:4,i:12};
function sheetXml(sh){
 const rows=[];let h='<row r="1" ht="20" customHeight="1">';
 sh.cols.forEach((c,i)=>{h+='<c r="'+XL.col(i)+'1" s="1" t="inlineStr"><is><t xml:space="preserve">'+XL.esc(c.h)+'</t></is></c>';});rows.push(h+'</row>');
 sh.rows.forEach((r,ri)=>{const bold=sh.bold&&sh.bold.has(ri);let x='<row r="'+(ri+2)+'">';
  r.forEach((v,i)=>{if(v==null||v===''||(typeof v==='number'&&!isFinite(v)))return;const ref=XL.col(i)+(ri+2),t=sh.cols[i].t;
   if(typeof v==='number')x+='<c r="'+ref+'" s="'+((bold?XSB:XS)[t]||(bold?7:2))+'"><v>'+v+'</v></c>';
   else x+='<c r="'+ref+'" s="'+(bold?8:0)+'" t="inlineStr"><is><t xml:space="preserve">'+XL.esc(v)+'</t></is></c>';});
  rows.push(x+'</row>');});
 const last=XL.col(sh.cols.length-1)+(sh.rows.length+1);
 const cols=sh.cols.map((c,i)=>'<col min="'+(i+1)+'" max="'+(i+1)+'" width="'+Math.max(c.w||14,Math.ceil(String(c.h).length*1.15)+3)+'" customWidth="1"/>').join('');
 return '<?xml version="1.0" encoding="UTF-8" standalone="yes"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetViews><sheetView workbookViewId="0"><pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/></sheetView></sheetViews><sheetFormatPr defaultRowHeight="15"/><cols>'+cols+'</cols><sheetData>'+rows.join('')+'</sheetData>'+(sh.filter?'<autoFilter ref="A1:'+last+'"/>':'')+'</worksheet>';
}
const STYLES='<?xml version="1.0" encoding="UTF-8" standalone="yes"?><styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><numFmts count="3"><numFmt numFmtId="164" formatCode="#,##0.00;[Red]-#,##0.00"/><numFmt numFmtId="165" formatCode="dd/mm/yyyy"/><numFmt numFmtId="166" formatCode="0.00&quot;x&quot;"/></numFmts><fonts count="3"><font><sz val="11"/><name val="Calibri"/></font><font><b/><sz val="11"/><color rgb="FFFFFFFF"/><name val="Calibri"/></font><font><b/><sz val="11"/><name val="Calibri"/></font></fonts><fills count="4"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill><fill><patternFill patternType="solid"><fgColor rgb="FF1F2A4D"/><bgColor indexed="64"/></patternFill></fill><fill><patternFill patternType="solid"><fgColor rgb="FFDFE7F5"/><bgColor indexed="64"/></patternFill></fill></fills><borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders><cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs><cellXfs count="13"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/><xf numFmtId="0" fontId="1" fillId="2" borderId="0" xfId="0" applyFont="1" applyFill="1" applyAlignment="1"><alignment horizontal="center" vertical="center" wrapText="1"/></xf><xf numFmtId="164" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/><xf numFmtId="10" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/><xf numFmtId="165" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/><xf numFmtId="166" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/><xf numFmtId="0" fontId="2" fillId="0" borderId="0" xfId="0" applyFont="1"/><xf numFmtId="164" fontId="2" fillId="3" borderId="0" xfId="0" applyNumberFormat="1" applyFont="1" applyFill="1"/><xf numFmtId="0" fontId="2" fillId="3" borderId="0" xfId="0" applyFont="1" applyFill="1"/><xf numFmtId="10" fontId="2" fillId="3" borderId="0" xfId="0" applyNumberFormat="1" applyFont="1" applyFill="1"/><xf numFmtId="166" fontId="2" fillId="3" borderId="0" xfId="0" applyNumberFormat="1" applyFont="1" applyFill="1"/><xf numFmtId="1" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/><xf numFmtId="1" fontId="2" fillId="3" borderId="0" xfId="0" applyNumberFormat="1" applyFont="1" applyFill="1"/></cellXfs><cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles></styleSheet>';
function buildXlsx(sheets){
 const ns='xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"';
 const dn=sheets.map((s,i)=>s.filter?'<definedName name="_xlnm._FilterDatabase" localSheetId="'+i+'" hidden="1">&apos;'+XL.esc(s.name)+'&apos;!$A$1:$'+XL.col(s.cols.length-1)+'$'+(s.rows.length+1)+'</definedName>':'').join('');
 const files=[{name:'[Content_Types].xml',text:'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'+sheets.map((s,i)=>'<Override PartName="/xl/worksheets/sheet'+(i+1)+'.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>').join('')+'<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/></Types>'},
 {name:'_rels/.rels',text:'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>'},
 {name:'xl/workbook.xml',text:'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><workbook '+ns+'><sheets>'+sheets.map((s,i)=>'<sheet name="'+XL.esc(s.name)+'" sheetId="'+(i+1)+'" r:id="rId'+(i+1)+'"/>').join('')+'</sheets>'+(dn?'<definedNames>'+dn+'</definedNames>':'')+'</workbook>'},
 {name:'xl/_rels/workbook.xml.rels',text:'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'+sheets.map((s,i)=>'<Relationship Id="rId'+(i+1)+'" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet'+(i+1)+'.xml"/>').join('')+'<Relationship Id="rId'+(sheets.length+1)+'" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/></Relationships>'},
 {name:'xl/styles.xml',text:STYLES}];
 sheets.forEach((s,i)=>files.push({name:'xl/worksheets/sheet'+(i+1)+'.xml',text:sheetXml(s)}));
 return zipStore(files);
}
function baixarBlob(nome,blob){const a=document.createElement('a');a.href=URL.createObjectURL(blob);a.download=nome;document.body.append(a);a.click();setTimeout(()=>{URL.revokeObjectURL(a.href);a.remove();},800);}
function livroOrdenado(rows){return rows.map((x,i)=>[x,i]).sort((a,b)=>(a[0][0]<b[0][0]?1:a[0][0]>b[0][0]?-1:a[1]-b[1])).map(p=>p[0]);}
const LIV_COLS=[{h:'Data',t:'d',w:12},{h:'Fundo',w:10},{h:'Fonte',w:10},{h:'Ticker vcra',w:18},{h:'MTTP',t:'i',w:8},{h:'Descrição',w:70},{h:'Valor (R$)',t:'n',w:18},{h:'Categoria',w:22},{h:'ID ativo',w:18},{h:'Coluna da carteira',w:22},{h:'Inferido',w:10}];
function livroSheet(rows,nome){return {name:nome||'Livro',filter:true,cols:LIV_COLS,rows:livroOrdenado(rows).map(x=>[XL.serial(x[0]),x[1],x[2],x[3]==null?'':String(x[3]),x[4],x[5],x[6],x[7],x[8],x[9],x[10]?'sim':''])};}
const CART_COLS=[{h:'Linha',w:12},{h:'Classe',w:22},{h:'Grupo econômico',w:22},{h:'Emissor',w:34},{h:'Ticker',w:16},{h:'Veículo',w:20},{h:'Indexador',w:10},{h:'Rating',w:10},{h:'Duration (anos)',t:'n',w:15},{h:'Data MTM estimado',w:16},{h:'Retorno alvo',t:'p',w:11},{h:'Carrego (spread)',t:'p',w:14},{h:'Taxa de emissão',t:'p',w:11},{h:'Início da posição',t:'d',w:14},
 {h:'Desembolso total',t:'n',w:16},{h:'Aporte primário',t:'n',w:16},{h:'Compra secundário',t:'n',w:16},{h:'IOF / custos',t:'n',w:14},{h:'Vendas',t:'n',w:16},{h:'Amortização',t:'n',w:16},{h:'Juros recebidos',t:'n',w:16},{h:'Valor retornado',t:'n',w:16},{h:'Fluxo líquido',t:'n',w:17},
 {h:'MTM',t:'n',w:17},{h:'Saldo na curva',t:'n',w:17},{h:'Base da curva',w:20},{h:'Efeito MTM',t:'n',w:15},{h:'Resultado líquido',t:'n',w:17},{h:'TIR c/ MTM',t:'p',w:11},{h:'TIR s/ MTM',t:'p',w:11},{h:'CDI+ c/ MTM',t:'p',w:11},{h:'CDI+ s/ MTM',t:'p',w:11},
 {h:'DPI',t:'x',w:8},{h:'TVPI',t:'x',w:8},{h:'% PL',t:'p',w:9},{h:'Desembolso / compromisso',t:'p',w:13}];
function cartSheet(){
 const rows=[],bold=new Set();const pcapXL=r=>(CAP&&r.desembolso!=null)?r.desembolso/CAP:null;
 const mk=(linha,cl,g,e,tk,vei,ix,alvo,car,emi,r,base,pri)=>[linha,cl,g,e,tk,vei,ix,r.rating,r.duration_anos,r.mtm_data,alvo,car,emi,pri,r.desembolso,r.aporte_primario,r.compra_secundario,r.iof,r.vendas,r.amortizacao,r.juros,r.retornado,r.fluxo_liquido,r.mtm,r.curva,base,r.efeito_mtm,r.resultado,r.tir,r.tir_curva,r.spread,r.spread_curva,r.dpi,r.tvpi,r.pct_pl,pcapXL(r)];
 const T=TOT;rows.push(mk('TOTAL','TOTAL (inclui caixa e saldos do fundo = PL)','','','','','',null,null,null,T,'',null));bold.add(0);
 const C=D.caixa_ativo;
 const sub=(label,A)=>{rows.push(mk('Subtotal',label,'','','','','',mediaTxt(A,'retorno_alvo'),mediaTxt(A,'carrego'),mediaTxt(A,'taxa_emissao'),A,'',null));bold.add(rows.length-1);};
 sub('Subtotal total (ativos + caixa)',comCaixa());sub('Subtotal caixa',{...C,curva:C.mtm});
 for(const c of C.componentes)rows.push(mk('Caixa',c.nome,'','',c.id,c.veiculo,'',null,null,null,{...c,curva:c.mtm},'',null));
 sub('Ativos (ex-caixa)',SUB.ativos);
 for(const r of R)rows.push(mk('Ativo',r.classe,r.grupo,r.emissor,r.id,r.veiculo,r.indexador,typeof r.retorno_alvo==='number'?r.retorno_alvo:(r.retorno_alvo||''),typeof r.carrego==='number'?r.carrego:(r.carrego||''),r.taxa_emissao,r,r.base_curva,r.entrada?XL.serial(r.entrada):null));
 return {name:'Carteira',cols:CART_COLS,rows,bold,filter:false};
}
function planilhas(){
 const S=[cartSheet()];
 const C=D.caixa_ativo;
 S.push({name:'Caixa',cols:[{h:'ID',w:16},{h:'Componente',w:46},{h:'Veículo',w:22},{h:'MTM (R$)',t:'n',w:18},{h:'Fluxo líquido (R$)',t:'n',w:18},{h:'Resultado líquido (R$)',t:'n',w:18},{h:'TIR a.a.',t:'p',w:10},{h:'% PL',t:'p',w:9}],
  rows:[['CAIXA','Caixa total',' ',C.mtm,C.fluxo_liquido,C.resultado,C.tir,C.pct_pl]].concat(C.componentes.map(c=>[c.id,c.nome,c.veiculo,c.mtm,c.fluxo_liquido,c.resultado,c.tir,c.pct_pl])),bold:new Set([0])});
 S.push(livroSheet(D.livro,'Livro de fluxos'));
 S.push({name:'Ponte',cols:[{h:'Item',w:90},{h:'Valor (R$)',t:'n',w:18},{h:'Fonte',w:48},{h:'Tipo',w:10}],rows:D.ponte.map(p=>[p.rotulo,p.valor,p.fonte,p.tipo]),bold:new Set(D.ponte.map((p,i)=>(p.tipo==='total'||p.tipo==='subtotal')?i:-1).filter(i=>i>=0))});
 S.push({name:'Checagens',cols:[{h:'Checagem',w:80},{h:'Valor',t:'n',w:16},{h:'Unidade',w:9},{h:'Tolerância',t:'n',w:14},{h:'OK',w:6},{h:'Regra',w:70}],rows:D.checagens.map(c=>[c.nome,c.valor,uni(c),c.tolerancia,c.ok?'sim':'NÃO',c.nota])});
 S.push({name:'Alertas',cols:[{h:'Nível',w:10},{h:'Título',w:70},{h:'Texto',w:120}],rows:D.alertas.map(a=>[a.nivel,a.titulo,a.texto])});
 const par=[['Fundo',D.meta.fundo],['Data base',D.meta.base],...(VON?[['Carteira exibida em (seletor)',VD]]:[]),['Gerado em',D.meta.gerado],['Fonte dos dados',D.meta.fonte],['Base da TIR',TIRB],['Linhas no livro',D.livro.length]]
  .concat(D.regras.parametros.map(([k,v])=>[k,typeof v==='number'?v:pv(v)]));
 const eds=Object.entries(EDIT).flatMap(([id,e])=>Object.entries(e).map(([k,v])=>['Edição local (não oficial): '+id+' · '+k,v]));
 S.push({name:'Parâmetros',cols:[{h:'Parâmetro',w:60},{h:'Valor',w:50}],rows:par.concat(eds.length?eds:[['Edições locais','nenhuma']])});
 return S;
}
function exportarExcel(){baixarBlob('carteira_altitude_'+(VON?VD:D.meta.base)+'.xlsx',buildXlsx(planilhas()));}

/* ---------------- retorno alvo editavel: estado e recalculo (so no navegador; nao grava nada) ---------------- */
const EDIT0=Object.create(null),EDIT=EDIT0;                                                   /* id -> campos da taxa editados (decimais) */
let FL={};for(const x of D.livro){(FL[x[8]]=FL[x[8]]||[]).push(x);}      /* fluxos do livro por ativo */
const IXOK=['CDI+','IPCA+','PRE'];
function xirrJS(vals,taus,guess){            /* mesma logica do xirr() do Python: tau = anos de cada fluxo ate a data base; grade em ln(1+r), todas as raizes, a mais proxima do chute */
 const v0=[],d0=[];for(let i=0;i<vals.length;i++){if(Math.abs(vals[i])>1e-9){v0.push(vals[i]);d0.push(taus[i]);}}
 if(v0.length<2||!(v0.some(x=>x<0)&&v0.some(x=>x>0)))return null;
 let dm=d0[0];for(const x of d0)if(x>dm)dm=x;
 const ag=new Map();for(let i=0;i<v0.length;i++)ag.set(d0[i],(ag.get(d0[i])||0)+v0[i]);   /* fluxos da mesma data somados: mesma raiz, menos exponenciais */
 const v=[...ag.values()],t=[...ag.keys()].map(x=>dm-x),n=v.length;if(!t.some(x=>x))return null;
 const f=x=>{let s=0;for(let i=0;i<n;i++)s+=v[i]*Math.exp(-x*t[i]);return s;};
 const N=2961,xs=new Float64Array(N),fs=new Float64Array(N);
 for(let k=0;k<N;k++){xs[k]=-25+37*k/(N-1);fs[k]=f(xs[k]);}
 const raizes=[];
 for(let k=0;k<N-1;k++){
  if(fs[k]===0)raizes.push(xs[k]);
  else if(fs[k]*fs[k+1]<0){let lo=xs[k],hi=xs[k+1],flo=fs[k];
   for(let it=0;it<100;it++){const mid=0.5*(lo+hi),fm=f(mid);if(flo*fm<=0)hi=mid;else{lo=mid;flo=fm;}}
   raizes.push(0.5*(lo+hi));}
 }
 if(!raizes.length)return null;
 const g=Math.log1p(guess===undefined?0.1:guess);let best=raizes[0];
 for(const r of raizes)if(Math.abs(r-g)<Math.abs(best-g))best=r;
 return Math.expm1(best);
}
function curvaAlvo(r0,rt,ix=r0.indexador_alvo){                    /* R21: Σ -fluxo × fator do indice × (1+taxa)^(du/252) */
 if(!IXOK.includes(ix)||!r0.fluxos_curva?.length)return null;
 let saldo=0;const det=[];
 for(const f of r0.fluxos_curva){
  const fix=ix==='CDI+'?f[3]:(ix==='IPCA+'?f[4]:1);
  if(fix==null||!isFinite(fix))return null;
  const sp=Math.pow(1+rt,f[2]/252),fa=fix*sp;saldo+=-f[1]*fa;
  det.push({data:f[0],valor:f[1],du:f[2],fator_indice:fix,fator_spread:sp,fator:fa,contribuicao:-f[1]*fa});
 }
 return {saldo,det};
}
let R=D.linhas,SUB=D.subtotais,TOT=D.total_pl,prevAf=new Set(),totalCache=null;
function membros(key,L){
 if(key==='ativos')return L;
 if(key.startsWith('g:')){const g=key.slice(2);return L.filter(r=>grp(r)===g);}
 if(key==='Direto'||key==='via FIDC Altitude PM')return L.filter(r=>r.veiculo===key);
 return L.filter(r=>r.classe===key);
}
const grp=r=>(r.grupo&&r.grupo!=='—'&&r.grupo!=='–')?r.grupo:'Sem grupo';
function recalcular(){
 totalCache=null;
 const EDIT=VON?{}:EDIT0,afet=VON?new Set():new Set([...Object.keys(EDIT),...prevAf]);     /* outra data (seletor): sem edicao de taxa */
 R=D.linhas.map(r0=>{
  if(!(r0.id in EDIT))return r0;
  const ed=EDIT[r0.id],r={...r0,...ed,editado:Object.hasOwn(ed,'retorno_alvo')};
  const ca=r0.tem_posicao&&r.editado?curvaAlvo(r0,ed.retorno_alvo,indexadorTaxa(r0,'indexador_alvo')):null;
  if(!ca)return r;
  r.curva=ca.saldo;r.efeito_mtm=r0.mtm-ca.saldo;r.base_curva='Retorno alvo (editado)';r.indexador_curva=indexadorTaxa(r0,'indexador_alvo');r.taxa_curva=ed.retorno_alvo;r.curva_detalhe=ca.det;r.curva_valida=true;
  if(r0.desembolso+r0.iof>0){
   const vals=r0.fluxos_curva.map(f=>f[1]).concat([ca.saldo]),dias=r0.fluxos_curva.map(f=>f[5]).concat([0]);
   r.tir_curva=xirrJS(vals,dias,(ca.saldo+r0.fluxo_liquido<0)?-0.5:0.1);
   r.spread_curva=(r.tir_curva!=null&&r0.tir_cdi!=null)?(1+r.tir_curva)/(1+r0.tir_cdi)-1:null;
  }else{r.tir_curva=null;r.spread_curva=null;}
  return r;});
 SUB={};
 for(const key of Object.keys(D.subtotais)){
  const mem=membros(key,R),M=medias(mem),s0={...D.subtotais[key],medias:M,duration_anos:M.duration_anos[0]?.[1]??null};
  if(!mem.some(r=>afet.has(r.id))){SUB[key]=s0;continue;}
  const s={...s0};s.curva=mem.reduce((a,r)=>a+r.curva,0);s.efeito_mtm=mem.reduce((a,r)=>a+r.efeito_mtm,0);
  if(mem.every(r=>r.curva_valida)){
   const vals=[],dias=[];for(const r of mem)for(const x of (FL[r.id]||[])){vals.push(x[6]);dias.push(TAU[x[0]]);}
   vals.push(s.curva);dias.push(0);
   s.tir_curva=xirrJS(vals,dias,0.1);
   s.spread_curva=(s.tir_curva!=null&&s0.tir_cdi!=null)?(1+s.tir_curva)/(1+s0.tir_cdi)-1:null;
  }else{s.tir_curva=null;s.spread_curva=null;}
  SUB[key]=s;
 }
 TOT={...D.total_pl};TOT.curva=SUB.ativos.curva+D.caixa_ativo.mtm+D.saldos.mtm;TOT.efeito_mtm=SUB.ativos.efeito_mtm;
 prevAf=new Set(Object.keys(EDIT));
}
function lerNum(s){s=String(s==null?'':s).trim().replace('%','').replace('−','-').replace(/\s/g,'');if(!s)return null;if(s.includes(','))s=s.replace(/\./g,'').replace(',','.');const n=Number(s);return isFinite(n)?n:NaN;}
const TAXAS={retorno_alvo:['indexador_alvo','fonte_retorno_alvo'],carrego:['indexador_carrego','fonte_carrego']};
function confirmarTaxa(id,k,txt){
 const r0=D.linhas.find(x=>x.id===id),n=lerNum(txt);
 if(!r0||(n!==null&&(!Number.isFinite(n)||n< -50||n>100)))return 'invalido';
 const ed=EDIT[id]||{},p=r0[k];
 const v=n===null||(typeof p==='number'&&Math.abs(n/100-p)<1e-9)?undefined:n/100;
 if(ed[k]===v)return false;
 if(v===undefined)delete ed[k];else ed[k]=v;
 if(Object.keys(ed).length)EDIT[id]=ed;else delete EDIT[id];
 recalcular();return true;
}
function indexadorTaxa(r,ik){const ix=String(r[ik]??'').trim();return !ix||ix==='–'||ix==='—'||ix==='-'?'CDI+':ix;}
function medias(mem){
 const M={todos:{}};
 for(const [k,ix] of [['retorno_alvo','indexador_alvo'],['carrego','indexador_carrego'],['taxa_emissao','indexador'],['duration_anos',null]]){
  const a=new Map(),b=new Map();for(const r of mem){const v=r[k],w=r.mtm;if(!(w>0)||!Number.isFinite(v))continue;
   const manual=!VON&&Object.hasOwn(EDIT[r.id]||{},k);
   const i=ix?(manual?indexadorTaxa(r,ix):r[ix]):'';
   const j=!ix?'':k==='taxa_emissao'?String(i??'').trim():indexadorTaxa(r,ix);          /* visual: cada indexador na sua media; taxa de emissao sem indexador fica fora */
   if(!ix||j&&j!=='–'&&j!=='—'&&j!=='-'){const q=b.get(j)||[0,0,0];q[0]+=v*w;q[1]+=w;q[2]++;b.set(j,q);}
   if(i&&i!=='CDI+')continue;
   const q=a.get(i)||[0,0];q[0]+=v*w;q[1]+=w;a.set(i,q);}
  M[k]=[...a].sort(([x],[y])=>x.localeCompare(y)).map(([i,[v,w]])=>[i,v/w]);
  M.todos[k]=[...b].sort(([x,p],[y,q])=>q[1]-p[1]||(x==='CDI+'?-1:y==='CDI+'?1:x.localeCompare(y))).map(([i,[v,w,n]])=>[i,v/w,w,n]);
 }
 return M;
}
const mediaTxt=(r,k)=>(r.medias?.[k]||[]).map(([ix,v])=>tx(ix,v)).join(' / ');
function mediaCel(r,k){                                  /* linha agregada: media ponderada pelo MTM so das linhas com numero, no indexador dominante */
 const L=r.medias?.todos?.[k]||[];if(!L.length)return ['—','Nenhum ativo do bloco com '+(k==='retorno_alvo'?'retorno alvo':k==='carrego'?'carrego':'taxa de emissão')+' numérico.'];
 const W=L.reduce((a,x)=>a+x[2],0),[ix,v,w,n]=L[0];
 const tip='<b>Média ponderada pelo MTM</b> dos '+n+' ativo(s) em '+esc(ix)+' com taxa numérica ('+pc1(w/W)+' do MTM com taxa). Ativos sem número ("—" / verificar) ficam fora; indexadores diferentes não se misturam.'+(L.length>1?'<br>Fora desta média: '+L.slice(1).map(x=>esc(tx(x[0],x[1]))+' ('+x[3]+' ativo(s), '+pc1(x[2]/W)+')').join(' · '):'');
 return [tx(ix,v)+(L.length>1?'<sup class="mu">*</sup>':''),tip];}
function comCaixa(){
 if(totalCache)return totalCache;
 const a=SUB.ativos,t={...D.total_com_caixa,curva:a.curva+D.caixa_ativo.mtm,efeito_mtm:a.efeito_mtm,medias:a.medias,duration_anos:a.duration_anos};
 if(R.some((r,i)=>r.curva!==D.linhas[i].curva||r.curva_valida!==D.linhas[i].curva_valida)){
  const ids=new Set([...R.map(r=>r.id),...D.caixa_ativo.componentes.map(r=>r.id)]);
  const f=D.livro.filter(x=>ids.has(x[8]));
  t.tir_curva=R.every(r=>r.curva_valida)?xirrJS(f.map(x=>x[6]).concat(t.curva-(D.caixa_ativo.sem_fluxo||0)),f.map(x=>TAU[x[0]]).concat(0),0.1):null;
  t.spread_curva=t.tir_curva!=null&&t.tir_cdi!=null?(1+t.tir_curva)/(1+t.tir_cdi)-1:null;
 }
 return totalCache=t;
}
const pcap=r=>(CAP&&r.desembolso!=null)?r.desembolso/CAP:null;

/* ---------------- leituras derivadas e flags ---------------- */
const SEM_CURVA=['Sem taxa de emissão','Sem indexador','Índice ausente'];
const COM_TAXA=['Taxa de emissão','Retorno alvo (editado)'];
const mtmCurva=r=>r.tem_posicao&&COM_TAXA.includes(r.base_curva)&&r.curva>0?r.mtm/r.curva:null;
const dMarc=r=>ok(r.carrego)&&ok(r.taxa_emissao)&&r.indexador_carrego===r.indexador?r.carrego-r.taxa_emissao:null;
const dvc=r=>r.indexador==='CDI+'&&ok(r.spread)&&ok(r.taxa_emissao)?r.spread-r.taxa_emissao:null;
const IDS=[...D.linhas.map(r=>r.id),...D.caixa_ativo.componentes.map(c=>c.id)];
const ALI={};
for(const a of D.alertas){const s=a.titulo+' '+a.texto;
 const ids=Array.isArray(a.ids)?a.ids.filter(id=>IDS.includes(id)):IDS.filter(id=>new RegExp('(^|[^A-Za-z0-9_])'+id.replace(/[.*+?^${}()|[\]\\]/g,'\\$&')+'($|[^A-Za-z0-9_])').test(s));
 a.ids=ids;for(const id of ids)(ALI[id]=ALI[id]||[]).push(a);}
const RK=s=>{const m=/(AAA|AA|A|BBB|BB|B|CCC|CC|C|D)([+-]?)/.exec(String(s||'').toUpperCase().replace(/^BR|\(BRA\)|\.BR/g,''));return m?['AAA','AA','A','BBB','BB','B','CCC','CC','C','D'].indexOf(m[1])*3+{'+':0,'':1,'-':2}[m[2]]:null;};
const B12=(d=>{d.setFullYear(d.getFullYear()-1);return d.toISOString().slice(0,10);})(new Date(D.meta.base+'T00:00:00Z'));
function rebaixa(r){const h=(r.rating_hist||[]).filter(x=>RK(x[1])!=null);   /* ultima piora de nota nos 12 meses ate a base */
 for(let i=h.length-1;i>0;i--)if(h[i][0]>=B12&&RK(h[i][1])>RK(h[i-1][1]))return h[i-1][1]+' → '+h[i][1]+' em '+dt(h[i][0]);return null;}
let FC=D.cdi_fator||null,TA=D.tau_alt||null;const TAR=D.tau_alt_rotulo||'';
function ksPme(fl,fim){if(!FC||!fl.length)return null;let e=0,s=0;for(const x of fl){const f=FC[x[0]];x[6]>0?e+=x[6]*f:s-=x[6]*f;}return s>0?(e+fim)/s:null;}
function tirAlt(fl,fim){if(!TA||!FC||!fl.length)return [null,null];const vs=fl.map(x=>x[6]),ts=fl.map(x=>TA[x[0]]).concat(0);
 const t=xirrJS(vs.concat(fim),ts,vs.reduce((a,b)=>a+b,0)+fim<0?-0.5:0.1),c=xirrJS(vs.concat(-fl.reduce((a,x)=>a+x[6]*FC[x[0]],0)),ts,0.1);
 return [t,ok(t)&&ok(c)?(1+t)/(1+c)-1:null];}
function flags(r){
 const f=[],A=(n,t)=>f.push({n,t});
 for(const a of VON?[]:ALI[r.id]||[])if(a.nivel!=='info')A(a.nivel,a.titulo+' — '+a.texto);   /* alertas do script: da data base */
 for(const a of r.avisos||[])if(!f.some(x=>x.t.includes(a)))A('aviso',a);
 if(r.mtm_data&&!f.some(x=>x.t.includes('MTM estimado')))A('aviso','MTM estimado: total_nav_moeda_fundo 0 / ausente; usada a posição de '+dt(r.mtm_data)+' (R6, TIR indicativa)');
 if(SEM_CURVA.includes(r.base_curva))A('aviso',r.base_curva+': curva = MTM, sem TIR s/ MTM');
 const mc=mtmCurva(r);if(mc!=null&&(mc<.98||mc>1.02))A('aviso','MTM / curva = '+pc1(mc)+' (fora de 98%–102%)');
 const dm=dMarc(r);if(dm!=null&&dm>.01)A('aviso','Carrego (spread) '+bp(dm)+' bps acima da taxa de emissão (sinal de estresse)');
 if(r.curto)A('aviso','Prazo de '+r.dias+' dias: TIR anualizada não comparável; use Resultado, DPI e TVPI');
 if(r.n_raizes>1)A('aviso','XIRR com '+r.n_raizes+' raízes; exibida a mais próxima do chute');
 const rb=rebaixa(r);if(rb)A('aviso','Rating rebaixado nos últimos 12 meses: '+rb);
 if(r.retorno_alvo==='verificar'&&!f.some(x=>x.t.includes('retorno_alvo')))A('aviso','Retorno alvo fora da faixa: "verificar"');
 return f;
}
const flagHtml=f=>!f.length?'':'<span class="flag '+(f.some(x=>x.n==='erro')?'fe':'fa')+'" data-tip="'+esc(f.map(x=>'• '+esc(x.t)).join('<br>'))+'">'+(f.some(x=>x.n==='erro')?'●':'▲')+(f.length>1?f.length:'')+'</span>';
const chk=D.checagens,FALHAS=chk.filter(c=>!c.ok).length,NERR=D.alertas.filter(a=>a.nivel==='erro').length,NAV=D.alertas.filter(a=>a.nivel==='aviso').length;
const SEMCLS=chk.find(c=>/sem classifica/i.test(c.nome)&&!c.ok);
const NEST=D.linhas.filter(r=>r.mtm_data).length,NINF=D.alertas.filter(a=>a.nivel==='info').length;
/* ---------------- componentes de pagina ---------------- */
const LSG=(k,v)=>{try{if(v===undefined)return JSON.parse(localStorage.getItem('alt_'+k));localStorage.setItem('alt_'+k,JSON.stringify(v));}catch(e){return null;}};
const tipA=t=>t?' data-tip="'+esc(t)+'"':'';
const slide=(t,corpo,o={})=>'<section class="sl"'+(o.id?' id="'+o.id+'"':'')+'><h2>'+t+(o.tip?' <span class="info"'+tipA(o.tip)+'>ⓘ</span>':'')+(o.tools?'<span class="tools">'+o.tools+'</span>':'')+'</h2>'+(o.take?'<div class="take">'+o.take+'</div>':'')+corpo+'</section>';
const kpi=(l,v,s,cls,tip)=>'<div class="kpi '+(cls||'')+'"'+tipA(tip)+'><div class="l">'+l+'</div><div class="v">'+v+'</div><div class="s">'+(s||'')+'</div></div>';
const segc=(key,cur,ops)=>'<span class="sg">'+ops.map(([v,l])=>'<span data-set="'+key+':'+v+'" class="'+(String(cur)===String(v)?'on':'')+'">'+l+'</span>').join('')+'</span>';
const ds=(t,h)=>'<div class="ds"><h4>'+t+'</h4>'+h+'</div>';
const tsimples=(head,rows,foot)=>'<div class="tw"><table class="t ns"><thead><tr>'+head.map(([t,l])=>'<th'+(l?' class="l"':'')+'>'+t+'</th>').join('')+'</tr></thead><tbody>'+rows.map(r=>'<tr>'+r.map((c,i)=>'<td'+(head[i][1]?' class="l"':'')+'>'+c+'</td>').join('')+'</tr>').join('')+(foot||'')+'</tbody></table></div>';
/* tabela ordenavel com paginacao (estado por id do container) */
const TS={},RR={};
const nul=a=>a==null||a===''||(typeof a==='number'&&!isFinite(a));
const cmp=(a,b)=>{const na=nul(a),nb=nul(b);if(na&&nb)return 0;if(na)return 1;if(nb)return -1;return typeof a==='number'&&typeof b==='number'?a-b:COLL.compare(String(a),String(b));};
const COLL=new Intl.Collator('pt-BR');
function tabela(id,cols,rows,o={}){
 const st=TS[id]||(TS[id]={k:o.k0??null,d:o.d0||1,p:0,n:o.size||0});
 let rs=rows;if(st.k!=null){const c=cols[st.k];rs=rows.map((r,i)=>[r,i]).sort((a,b)=>{const va=c.v(a[0]),vb=c.v(b[0]),x=cmp(va,vb);return x?(nul(va)||nul(vb)?x:x*st.d):a[1]-b[1];}).map(p=>p[0]);}
 let pg='';if(o.size&&rs.length>50){const np=Math.ceil(rs.length/st.n);st.p=Math.max(0,Math.min(st.p,np-1));
  pg='<div class="bar"><span class="btn" data-pg="-1">◀ Anterior</span><span class="btn" data-pg="1">Próxima ▶</span> '+(st.p*st.n+1)+'–'+Math.min(rs.length,(st.p+1)*st.n)+' de '+rs.length+' <select class="sel" data-pgs="1">'+[50,100,250,500,1e9].map(v=>'<option value="'+v+'"'+(v===st.n?' selected':'')+'>'+(v===1e9?'Todos':v+' por página')+'</option>').join('')+'</select></div>';
  rs=rs.slice(st.p*st.n,(st.p+1)*st.n);}
 return pg+'<div class="tw"><table class="t" data-tab="'+id+'"><thead><tr>'+cols.map((c,i)=>'<th class="'+(c.l?'l':'')+'" data-ti="'+i+'"'+tipA(c.tip)+'>'+c.t+(c.u?' <span class="un">('+c.u+')</span>':'')+(st.k===i?(st.d>0?' ▲':' ▼'):'')+'</th>').join('')+'</tr></thead><tbody>'
  +rs.map(r=>'<tr>'+cols.map(c=>'<td class="'+(c.l?'l':'')+'">'+c.f(r)+'</td>').join('')+'</tr>').join('')+'</tbody></table></div>';
}
function montar(id,fn){RR[id]=fn;const e=$(id);if(e)e.innerHTML=fn();}
const refaz=id=>{const e=$(id);if(e&&RR[id])e.innerHTML=RR[id]();};

/* ---------------- graficos (SVG, cores do tema) ---------------- */
const COR={'Aporte primário':'var(--navyl)','Compra secundário':'#8A93A6','IOF / custos':'#B42318','Vendas':'#1F7A4D','Amortização':'#E0A94A','Juros recebidos':'#5CB88A','Caixa FIM':'#B6BFD0','Caixa FIDC':'#B6BFD0','Interno FIM↔FIDC':'#C9CFDC','Coberto pelas boletas':'#D6DBE6'};
function eixo(lo,hi,n,f){const r=(hi-lo)/f/n,p=10**Math.floor(Math.log10(r||1)),e=r/p,st=(e>5?10:e>2?5:e>1?2:1)*p,d=Math.min(2,Math.max(0,-Math.floor(Math.log10(st)+1e-9)));
 const o=[];for(let v=Math.ceil(lo/f/st)*st;v<=hi/f+1e-9*st;v+=st)o.push([v*f,fmt(Math.abs(v)<st/2?0:v,d)]);return o;}   /* marcas redondas do eixo y */
function grafFluxos(fl,mtm,o={}){
 if(!fl.length)return '<p class="empty">Sem fluxos até a data base.</p>';
 const W=720,H=290,L=58,Rm=44,T=16,B=34,u=UN[un];
 const key=o.mes?(d=>d.slice(0,7)):(d=>d);
 const por={};for(const x of fl){const k=key(x[0]);por[k]=por[k]||{};por[k][x[9]]=(por[k][x[9]]||0)+x[6];}
 const ds=Object.keys(por).sort();let acc=0;const cum=ds.map(k=>acc+=Object.values(por[k]).reduce((a,b)=>a+b,0));const fim=acc+mtm;
 const tops=ds.map(k=>Object.values(por[k]).filter(v=>v>0).reduce((a,b)=>a+b,0)),bots=ds.map(k=>Object.values(por[k]).filter(v=>v<0).reduce((a,b)=>a+b,0));
 const vals=[0,...tops,...bots,...cum,fim];if(o.cap)vals.push(-o.cap);let lo=Math.min(...vals),hi=Math.max(...vals);const pad=(hi-lo)*.08||1;lo-=pad;hi+=pad;
 const N=ds.length+1,y=v=>T+(H-T-B)*(hi-v)/(hi-lo),x=i=>L+(W-L-Rm)*(i+.5)/N,bw=Math.max(5,Math.min(30,(W-L-Rm)/N*.62));
 const lab=k=>o.mes?k.slice(5,7)+'/'+k.slice(2,4):dt(k).slice(0,5);
 let s='<svg class="ch" viewBox="0 0 '+W+' '+H+'">';
 for(const [v,t] of eixo(lo,hi,4,u.f))s+='<line x1="'+L+'" x2="'+(W-Rm)+'" y1="'+y(v)+'" y2="'+y(v)+'" style="stroke:var(--grid)"/><text x="'+(L-6)+'" y="'+(y(v)+3)+'" text-anchor="end">'+t+'</text>';
 s+='<line x1="'+L+'" x2="'+(W-Rm)+'" y1="'+y(0)+'" y2="'+y(0)+'" style="stroke:var(--mu)"/>';
 if(o.cap)s+='<line x1="'+L+'" x2="'+(W-Rm)+'" y1="'+y(-o.cap)+'" y2="'+y(-o.cap)+'" style="stroke:var(--cdi)" stroke-dasharray="5 4"/><text x="'+(L+4)+'" y="'+(y(-o.cap)-4)+'">− capital comprometido ('+money(o.cap)+')</text>';
 const usadas=new Set();
 ds.forEach((k,i)=>{let up=0,dn=0;const tip='<b>'+(o.mes?lab(k):dt(k))+'</b><br>'+Object.keys(por[k]).filter(c=>por[k][c]).map(c=>esc(c)+': '+dual(por[k][c])).join('<br>')+'<br>Fluxo líquido acumulado: '+dual(cum[i]);
  s+='<rect x="'+(x(i)-bw/2-3)+'" y="'+T+'" width="'+(bw+6)+'" height="'+(H-T-B)+'" fill="transparent"'+tipA(tip)+'/>';
  for(const c of Object.keys(por[k])){const v=por[k][c];if(!v)continue;usadas.add(c);
   s+='<rect class="hit" x="'+(x(i)-bw/2)+'" y="'+(v>0?y(up+v):y(dn))+'" width="'+bw+'" height="'+Math.max(1,v>0?y(up)-y(up+v):y(dn+v)-y(dn))+'" style="fill:'+(COR[c]||'#8A93A6')+'"'+tipA('<b>'+esc(c)+'</b> · '+(o.mes?lab(k):dt(k))+'<br>'+dual(v)+'<br><span style="opacity:.75">Fluxo líquido acumulado: '+dual(cum[i])+'</span>')+'/>';
   if(v>0)up+=v;else dn+=v;}});
 s+='<polyline points="'+cum.map((v,i)=>x(i)+','+y(v)).join(' ')+'" fill="none" style="stroke:var(--lar)" stroke-width="2.4" pointer-events="none"/>';
 cum.forEach((v,i)=>{s+='<circle cx="'+x(i)+'" cy="'+y(v)+'" r="3.2" style="fill:var(--lar)"'+tipA('<b>Fluxo líquido acumulado</b><br>'+(o.mes?lab(ds[i]):dt(ds[i]))+': '+dual(v))+'/>';});
 const xf=x(N-1),yl=y(cum[cum.length-1]);
 s+='<rect x="'+(xf-bw/2)+'" y="'+Math.min(yl,y(fim))+'" width="'+bw+'" height="'+Math.max(1,Math.abs(y(fim)-yl))+'" style="fill:var(--lar);stroke:var(--lar)" fill-opacity=".3"'+tipA('<b>MTM na data base</b><br>'+dual(mtm))+'/>';
 s+='<path d="M'+xf+' '+(y(fim)-7)+'L'+(xf+7)+' '+y(fim)+'L'+xf+' '+(y(fim)+7)+'L'+(xf-7)+' '+y(fim)+'Z" style="fill:var(--lar)"'+tipA('<b>Resultado = fluxo acumulado + MTM</b><br>'+dual(fim))+'/>';
 s+='<text x="'+xf+'" y="'+(y(fim)-11)+'" text-anchor="middle" style="fill:var(--lar);font-weight:600">'+money(fim)+'</text>';
 const step=Math.ceil(ds.length/9);ds.forEach((k,i)=>{if(i%step===0)s+='<text x="'+x(i)+'" y="'+(H-12)+'" text-anchor="middle">'+lab(k)+'</text>';});
 s+='<text x="'+xf+'" y="'+(H-12)+'" text-anchor="middle" style="fill:var(--lar);font-weight:600">base</text></svg>';
 return s+'<div class="leg">'+[...usadas].map(c=>'<span><i style="background:'+(COR[c]||'#8A93A6')+'"></i>'+esc(c)+'</span>').join('')+'<span><i style="background:var(--lar);height:3px"></i>Fluxo líquido acumulado</span><span><i style="background:var(--lar);opacity:.35"></i>MTM → ◆ resultado</span><span>eixo: '+u.l+'</span></div>';
}
function grafMtm(h){const W=560,H=150,L=50,Rm=20,T=12,B=26,u=UN[un],vs=h.map(p=>p[1]);
 let lo=Math.min(0,...vs),hi=Math.max(...vs);hi+=(hi-lo)*.08||1;
 const x=i=>L+(W-L-Rm)*i/(h.length-1),y=v=>T+(H-T-B)*(hi-v)/(hi-lo);
 let s='<svg class="ch" style="max-width:'+W+'px" viewBox="0 0 '+W+' '+H+'">';
 for(const [v,t] of eixo(lo,hi,3,u.f))s+='<line x1="'+L+'" x2="'+(W-Rm)+'" y1="'+y(v)+'" y2="'+y(v)+'" style="stroke:var(--grid)"/><text x="'+(L-6)+'" y="'+(y(v)+3)+'" text-anchor="end">'+t+'</text>';
 s+='<polyline points="'+h.map((p,i)=>x(i)+','+y(p[1])).join(' ')+'" fill="none" style="stroke:var(--navyl)" stroke-width="2.2"/>';
 h.forEach((p,i)=>{s+='<circle cx="'+x(i)+'" cy="'+y(p[1])+'" r="3.5" style="fill:var(--navyl)"'+tipA('<b>'+dt(p[0])+'</b><br>MTM: '+dual(p[1]))+'/><text x="'+x(i)+'" y="'+(H-8)+'" text-anchor="middle">'+dt(p[0]).slice(3)+'</text>';});
 return s+'</svg>';}
function grafBarrasH(it,tot){ /* d.neu = barra neutra (cinza) */ /* it: [{n,v,a?,g?}] -> barras horizontais ordenadas, clicaveis */
 if(!it.length)return '<p class="empty">Sem dados.</p>';
 const W=1100,rh=21,L=200,Rm=90,H=it.length*rh+26,u=UN[un];
 const ext=[0,...it.map(d=>d.v)],lo=Math.min(...ext),hi=Math.max(...ext),sx=v=>L+(W-L-Rm)*(v-lo)/((hi-lo)||1);
 let s='<svg class="ch" viewBox="0 0 '+W+' '+H+'"><line x1="'+sx(0)+'" x2="'+sx(0)+'" y1="4" y2="'+(H-20)+'" style="stroke:var(--mu)"/>';
 it.forEach((d,i)=>{const y=6+i*rh,at=d.a?' data-a="'+esc(d.a)+'"':d.g?' data-g="'+esc(d.g)+'"':'',tip=tipA('<b>'+esc(d.n)+'</b><br>'+dual(d.v)+(tot?' · '+pc1(d.v/tot)+' do total':''));
  s+='<text x="'+(L-8)+'" y="'+(y+13)+'" text-anchor="end" class="'+(at?'hit':'')+'"'+at+tip+' style="fill:var(--tx)">'+esc(d.n.length>30?d.n.slice(0,29)+'…':d.n)+'</text>';
  s+='<rect class="'+(at?'hit':'')+'"'+at+tip+' x="'+Math.min(sx(0),sx(d.v))+'" y="'+(y+3)+'" width="'+Math.max(1,Math.abs(sx(d.v)-sx(0)))+'" height="13" rx="2" style="fill:'+(d.neu?'var(--cdi)':d.v>=0?'var(--pos)':'var(--neg)')+'"/>';
  s+='<text x="'+(Math.max(sx(0),sx(d.v))+5)+'" y="'+(y+13)+'">'+money(d.v)+'</text>';});
 return s+'<text x="'+L+'" y="'+(H-4)+'">'+u.l+'</text></svg>';
}

/* ---------------- aba Carteira ---------------- */
const CS={modo:'classe',veic:'',zer:1,q:'',sk:null,sd:1,z:100};
const GR={id:'Identificação',tax:'Taxas',fl:'Fluxos',pos:'Posição',ret:'Retorno',peso:'Peso'};
const GON={tax:1,fl:1,pos:1,ret:1,peso:1};
const fechadas=new Set();let caixaAberto=false,ORD=[];
const FLC=new WeakMap(),FLG=r=>{let f=FLC.get(r);if(!f)FLC.set(r,f=flags(r));return f;};
const COLS=[
 {k:'grupo',t:'Grupo econômico',g:'id',kind:'txt',lead:1,tip:'Boleta/cadastro: grupo_economico (grafias iguais ignorando maiúsculas e pontuação são unificadas, R15).'},
 {k:'emissor',t:'Emissor',g:'id',kind:'txt',lead:1,tip:'Boleta/cadastro: issuer; senão o nome do instrumento.'},
 {k:'id',t:'Ticker',g:'id',kind:'tk',lead:1,tip:'Código IAM. Passe o mouse no ticker para ver o veículo (Direto / via FIDC Altitude PM) e as flags de dado; estão também na ficha (Notas de dados). Clique na linha para a ficha.'},
 {k:'rating',t:'Rating',g:'id',kind:'txt',tip:'Rating Itaú vigente na data base (data no tooltip).'},
 {k:'duration_anos',t:'Duration (anos)',g:'id',kind:'num',tip:'Última duration ANBIMA até a data base, em DU ÷ 252.'},
 {k:'alvo',t:'Retorno alvo',g:'tax',kind:'alvo',sk:'retorno_alvo',u:'% a.a.',tip:'EDITÁVEL (R15/R21). ALVO_MANUAL > spread da posição explodida > VIEW_FUNDOS_DADOS_ATIVOS, no indexador do ativo. Muda o saldo na curva e a TIR s/ MTM. Digite em pontos percentuais (ex.: 2,5).'},
 {k:'carrego',t:'Carrego (spread)',g:'tax',kind:'alvo',sk:'carrego',u:'% a.a.',tip:'Spread da posição (IPCA+ = spread_ipca; CDI+ e PRE = spread_cdi). Muda com o mercado. Editável só como referência: não altera a curva.'},
 {k:'emi',t:'Taxa de emissão',g:'tax',kind:'tx',sk:'taxa_emissao',u:'% a.a.',tip:'Cadastro CE / FUNDOS_CADASTRO_ATIVOS / média das boletas de IPO. Fixa; não editável. "verificar" em vermelho = fora da faixa aceita.'},
 {k:'entrada',t:'Início da posição',g:'id',kind:'data',tip:'R20: data do primeiro desembolso do ativo no livro (dias corridos no tooltip).'},
 {k:'desembolso',t:'Desembolso total',g:'fl',kind:'brl',tip:'Aporte primário + compra secundário.'},
 {k:'aporte_primario',t:'Aporte primário',g:'fl',kind:'brl',tip:'R5: aplicação em cotas (MTTP 121) ou boleta IPO.'},
 {k:'compra_secundario',t:'Compra secundário',g:'fl',kind:'brl',tip:'Compras de título sem IPO.'},
 {k:'iof',t:'IOF / custos',g:'fl',kind:'brl',tip:'IOF é custo de aquisição.'},
 {k:'vendas',t:'Vendas',g:'fl',kind:'brl',tip:'Resgates e vendas.'},
 {k:'amortizacao',t:'Amortização',g:'fl',kind:'brl',tip:'Amortizações recebidas: caixa devolvido, não perda.'},
 {k:'juros',t:'Juros recebidos',g:'fl',kind:'brl',tip:'Rendimentos / cupons recebidos: caixa devolvido.'},
 {k:'retornado',t:'Valor retornado',g:'fl',kind:'brl',tip:'Vendas + amortização + juros recebidos.'},
 {k:'fluxo_liquido',t:'Fluxo líquido',g:'fl',kind:'brl',tip:'Retornado − desembolso − IOF (ótica do fundo: saída −, entrada +). No TOTAL: com caixa e saldos.'},
 {k:'mtm',t:'MTM',g:'pos',kind:'brl',tip:'R6: posição direta do FIM + posição do FIDC × participação. ⚠ = estimado pela última posição.'},
 {k:'curva',t:'Saldo na curva',g:'pos',kind:'curva',tip:'R16: fluxos capitalizados pelo indexador e pela taxa de emissão (ou retorno alvo editado). FIDC e fundos = cota. ● taxa de emissão · ○ sem taxa (curva = MTM) · ● laranja = retorno alvo editado.'},
 {k:'mtmcurva',t:'MTM / curva',g:'pos',kind:'pctc',u:'%',tip:'Preço relativo à curva da taxa de emissão. Abaixo de 98% ou acima de 102% vira flag.'},
 {k:'efeito_mtm',t:'Efeito MTM',g:'pos',kind:'brl',tip:'MTM − saldo na curva.'},
 {k:'resultado',t:'Resultado líquido',g:'ret',kind:'brl',tip:'Fluxo líquido + MTM = retornado − desembolso − IOF + MTM.'},
 {k:'tir',t:'TIR c/ MTM',g:'ret',kind:'pct',u:'% a.a.',tip:'R12/R22: XIRR dos fluxos com o MTM como fluxo final, '+TIRB+'. ⚠ = prazo curto ou mais de uma raiz.'},
 {k:'tir_curva',t:'TIR s/ MTM',g:'ret',kind:'pct',u:'% a.a.',tip:'XIRR com o saldo na curva como fluxo final (= se tudo correr na taxa de emissão / retorno alvo editado).'},
 {k:'spread',t:'CDI+ c/ MTM',g:'ret',kind:'pct',u:'% a.a.',tip:'R13: (1+TIR)/(1+TIR do CDI nos mesmos fluxos) − 1 (PME). Para IPCA+ e PRE é o equivalente CDI.'},
 {k:'spread_curva',t:'CDI+ s/ MTM',g:'ret',kind:'pct',u:'% a.a.',tip:'Mesmo spread usando a TIR s/ MTM.'},
 {k:'dpi',t:'DPI',g:'ret',kind:'x',tip:'Valor retornado ÷ (desembolso + IOF).'},
 {k:'tvpi',t:'TVPI',g:'ret',kind:'x',tip:'(Valor retornado + MTM) ÷ (desembolso + IOF).'},
 {k:'pct_pl',t:'% PL',g:'peso',kind:'pct1',bar:1,tip:'MTM ÷ PL do fundo na data base.'},
 {k:'pct_cap',t:'Desembolso / compromisso',g:'peso',kind:'pct1',bar:1,tip:'Desembolso ÷ capital comprometido (R$ '+(CAP?fmt(CAP,2):'—')+').'}
];
function val(c,r){switch(c.k){case 'pct_cap':return pcap(r);case 'alvo':return r.retorno_alvo;case 'emi':return r.taxa_emissao;case 'mtmcurva':return mtmCurva(r);case 'grupo':return grp(r);default:return r[c.k];}}
function inpTaxa(r,k){const [ik,fk]=TAXAS[k],ix=indexadorTaxa(r,ik),v=r[k],ed=Object.hasOwn(EDIT[r.id]||{},k),txt=typeof v==='number'?fmt(v*100,2):'';
 if(VON)return '<span class="ix">'+esc(ix)+'</span> <span title="Edição só na data base">'+(txt||(v==='verificar'?'verificar':'—'))+'</span>';
 const tip=(ed?'Editado localmente; apague para restaurar. ':'Digite em pontos percentuais e confirme com Enter ou Tab. ')+(r[fk]?'Fonte: '+r[fk]+'. ':'')+(k==='carrego'?'Referência: não altera a curva.':(!r.tem_posicao||!IXOK.includes(ix)?'Sem posição ou indexador válido: não altera a curva.':'Muda o saldo na curva e a TIR s/ MTM.'));
 return '<span class="ix">'+esc(ix)+'</span> <input class="ed'+(ed?' on':'')+'" data-id="'+esc(r.id)+'" data-k="'+k+'" data-o="'+txt+'" value="'+txt+'" placeholder="'+(v==='verificar'?'verificar':'—')+'" inputmode="decimal" title="'+esc(tip)+'" aria-label="'+esc(k+' de '+r.id)+'">';}
const veic=v=>!v?'':v==='Direto'?'<span class="vh dir">Direto</span>':v.startsWith('via')?'<span class="vh pm">FIDC</span>':'<span class="vh pm">Direto + FIDC</span>';
function cell(c,r,ag){
 const v=val(c,r),td=(h,cls,ex)=>'<td class="g'+c.g+' '+(cls==='neg'&&!/[1-9]/.test(h)?'':cls||'')+'"'+(ex||'')+'>'+h+'</td>';
 const mk={alvo:'retorno_alvo',carrego:'carrego',emi:'taxa_emissao'}[c.k];
 if(ag&&mk){const [t,tp]=mediaCel(r,mk);return td(t,'agm',tipA(tp));}
 if(ag&&(c.kind==='txt'||c.kind==='data'))return td('');
 if(ag&&c.kind==='num')return td(ok(v)?fmt(v):'—','agm',tipA(ok(v)?'<b>Duration média</b> ponderada pelo MTM, só dos ativos com duration ANBIMA ('+(r.medias?.todos?.duration_anos?.[0]?.[3]||0)+' ativo(s)).':'Nenhum ativo do bloco com duration.'));
 switch(c.kind){
  case 'tk':{const f=FLG(r);return td('<a class="lk" data-a="'+esc(r.id)+'">'+esc(r.id)+'</a>','l',tipA('<b>'+esc(r.id)+'</b>'+(r.emissor?' · '+esc(r.emissor):'')+(r.veiculo?'<br>Veículo: '+esc(r.veiculo):'')+(f.length?'<br>'+f.map(x=>(x.n==='erro'?'● ':'▲ ')+esc(x.t)).join('<br>'):'')+'<br><i>Clique para a ficha.</i>'));}
  case 'txt':{const s=c.k==='grupo'?grp(r):r[c.k];const t=c.k==='rating'&&r.rating_data?(r.rating_data==='1900-01-01'?'Rating Itaú: cadastro sem data':'Rating Itaú em '+dt(r.rating_data)):s;
   return td(esc(s==null||s===''?'—':s),'l',' title="'+esc(t||'')+'"');}
  case 'data':return td(dt(v),'l'+(v?'':' mu'),r.dias_posicao!=null?' title="'+r.dias_posicao+' dias corridos até a data base"':'');
  case 'num':return td(ag&&!ok(v)?'':fmt(v),'',r.duration_data?' title="ANBIMA em '+dt(r.duration_data)+'"':'');
  case 'alvo':return ag?td(''):td(r.fluxos_curva===undefined?'—':inpTaxa(r,mk));
  case 'tx':return td(tx(r.indexador,v),v==='verificar'?'neg':'',r.fonte_emissao?' title="Fonte: '+esc(r.fonte_emissao)+'"':'');
  case 'brl':{const z=!ok(v)||(v===0&&['mtm','resultado','fluxo_liquido','efeito_mtm'].includes(c.k));
   return td((z?'—':money(v))+(c.k==='mtm'&&r.mtm_data?' <span class="warn" data-tip="MTM estimado: última posição em '+dt(r.mtm_data)+'">⚠</span>':''),z?'mu':v<0?'neg':'');}
  case 'curva':{let d='';if(r.base_curva==='Taxa de emissão')d='<span class="dot d-taxa" data-tip="Curva pela taxa de emissão '+esc(pc(r.taxa_curva))+' a.a."></span>';
   else if(r.base_curva==='Retorno alvo (editado)')d='<span class="dot d-ed" data-tip="Curva pelo retorno alvo editado '+esc(tx(r.indexador_curva,r.taxa_curva))+' a.a."></span>';
   else if(SEM_CURVA.includes(r.base_curva))d='<span class="dot d-sem" data-tip="'+esc(r.base_curva)+': curva = MTM"></span>';
   return td(d+money(v),!ok(v)||r.base_curva==='Posição zerada'?'mu':v<0?'neg':'');}
  case 'pct':{let w='';if(c.k==='tir'&&r.curto)w+=' <span class="warn" data-tip="Prazo de '+r.dias+' dias: a TIR anualizada amplifica o resultado.">⚠</span>';
   if(c.k==='tir'&&r.n_raizes>1)w+=' <span class="warn" data-tip="'+r.n_raizes+' raízes de XIRR; exibida a mais próxima do chute.">⚠</span>';
   return td(pc1(v)+w,!ok(v)?'mu':v<0?'neg':'');}
  case 'pct1':return td(pc1(v),!ok(v)?'mu':(c.bar&&v>0?'pbar':''),c.bar&&v>0?' style="--p:'+Math.min(100,v*100*(c.k==='pct_pl'?2.2:2.8))+'%"':'');
  case 'pctc':return td(pc1(v),!ok(v)?'mu':(v<.98||v>1.02)?'warn':'');
  case 'x':return td(mult(v),ok(v)?'':'mu');
 }
 return td('');
}
function linha(r,cls,rot,attr){
 let h='<tr class="'+cls+'"'+(attr||'')+'>',i=0;
 if(rot!=null){h+='<td class="l gid s0" colspan="3">'+rot+'</td>';i=3;}
 for(;i<COLS.length;i++){const x=r?cell(COLS[i],r,rot!=null):'<td class="g'+COLS[i].g+'"></td>';h+=i<3?'<td class="s'+i+' '+x.slice(11):x;}
 return h+'</tr>';
}
function visiveis(){const ws=norm(CS.q).split(/\s+/).filter(Boolean);
 return R.filter(r=>(!CS.veic||(CS.veic==='Direto'?r.veiculo.includes('Direto'):r.veiculo.includes('via')))&&(CS.zer||r.tem_posicao)&&(!ws.length||ws.every(w=>norm([r.id,r.emissor,r.grupo,r.classe,r.indexador,r.rating].join(' ')).includes(w))));}
function ordenar(rows){if(!CS.sk)return rows;const c=COLS.find(x=>x.k===CS.sk);return rows.map((r,i)=>[r,i]).sort((a,b)=>{const x=val(c,a[0]),y=val(c,b[0]),z=cmp(x,y);return z?(nul(x)||nul(y)?z:z*CS.sd):a[1]-b[1];}).map(p=>p[0]);}
function renderTabela(){
 ORD=[];const off=Object.keys(GON).filter(g=>!GON[g]).map(g=>'h-'+g).join(' ');
 let h='<div class="tw" id="cwrap"><table class="t '+off+'" style="--tz:'+CS.z/100+'"><thead><tr>'+COLS.map(c=>'<th class="'+(c.lead?'s'+COLS.indexOf(c)+' ':'')+'g'+c.g+(c.kind==='tk'||c.kind==='txt'||c.kind==='data'?' l':'')+'" data-sk="'+c.k+'"'+tipA('<b>'+GR[c.g]+'</b> · '+esc(c.tip))+'>'+esc(c.t)+(c.kind==='brl'||c.kind==='curva'?' <span class="un">('+UN[un].l+')</span>':c.u?' <span class="un">('+c.u+')</span>':'')+(CS.sk===c.k?(CS.sd>0?' ▲':' ▼'):'')+'</th>').join('')+'</tr></thead><tbody>';
 const C=D.caixa_ativo;
 h+=linha({...TOT,medias:SUB.ativos.medias,duration_anos:SUB.ativos.duration_anos},'tot2','TOTAL posições <span class="mu">(ativos + caixa + saldos do fundo = PL)</span>');
 h+=linha({...C,curva:C.mtm,medias:{}},'tot','Subtotal caixa');
 h+=linha(null,'cx',(caixaAberto?'▾ ':'▸ ')+'CAIXA <span class="mu" style="font-weight:400">FIM + FIDC Altitude PM + Dolomitas (sem explodir)</span> <a class="lk" data-a="CAIXA" style="font-weight:400">ficha</a>',' data-tg="__caixa"');
 if(caixaAberto)for(const c of C.componentes)h+=linha({...c,grupo:'Caixa',emissor:c.nome,curva:c.mtm},'cxc',null,' data-ra="'+esc(c.id)+'"');
 h+=linha(SUB.ativos,'tot','Subtotal ativos (ex-caixa)');
 const vis=visiveis();
 const bloco=(tit,key,sub,rows,rot,ex)=>{if(CS.modo!=='lista'&&sub){const f=fechadas.has(key);
   h+=linha(sub,'grp',(f?'▸ ':'▾ ')+rot+' <span class="mu" style="font-weight:400">('+rows.length+')'+(ex||'')+'</span>',' data-tg="'+esc(key)+'"');if(f)return;}
  for(const r of rows){ORD.push(r.id);h+=linha(r,r.tem_posicao?'':'mut',null,' data-ra="'+esc(r.id)+'"');}};
 if(CS.modo==='classe'){for(const cl of D.ordem_classes){const rows=ordenar(vis.filter(r=>r.classe===cl));if(rows.length)bloco(cl,'c:'+cl,SUB[cl],rows,esc(cl));}
  const resto=ordenar(vis.filter(r=>!D.ordem_classes.includes(r.classe)));if(resto.length)bloco('Outros','c:outros',null,resto,'Outros');}
 else if(CS.modo==='grupo'){const gs={};for(const r of vis)(gs[grp(r)]=gs[grp(r)]||[]).push(r);
  for(const g of Object.keys(gs).sort((a,b)=>((SUB['g:'+b]||{}).mtm||0)-((SUB['g:'+a]||{}).mtm||0))){const m=membros('g:'+g,R),rat=[...new Set(m.map(r=>r.rating).filter(Boolean))].join(' / ');
   bloco(g,'g:'+g,SUB['g:'+g],ordenar(gs[g]),(g==='Sem grupo'?'Sem grupo':'<a class="lk" data-g="'+esc(g)+'">'+esc(g)+'</a>'),rat?' · '+esc(rat):'');}}
 else bloco('','',null,ordenar(vis));
 if(!vis.length)h+='<tr><td class="l mu" colspan="'+COLS.length+'">Nenhum ativo com esse filtro.</td></tr>';
 h+=linha({...D.saldos,curva:D.saldos.mtm,medias:{}},'sd','Saldos do fundo <span style="font-weight:400">(despesas pagas e provisionadas, IOF retido, ajustes, CPR outros, diferenças de caixa e contrapartida do MTM estimado)</span> <span class="info" data-tip="CPR outros: '+esc(dual(D.saldos.cpr_outros))+'">ⓘ</span>');
 const w0=$('cwrap'),sl=w0?[w0.scrollLeft,w0.scrollTop]:[0,0];
 $('ctab').innerHTML=h+'</tbody></table></div>';
 posTabela();$('cwrap').scrollLeft=sl[0];$('cwrap').scrollTop=sl[1];
}
function posTabela(){                                  /* 3 colunas fixas a esquerda (grupo, emissor, ticker): so 2 larguras lidas, nenhuma celula tocada */
 const tb=$('cwrap')?.querySelector('table');if(!tb||!tb.offsetParent)return;
 const h=tb.tHead.rows[0].cells,a=h[0].offsetWidth;tb.style.setProperty('--l1',a+'px');tb.style.setProperty('--l2',a+h[1].offsetWidth+'px');
}
function renderBarra(){
 const n=Object.keys(EDIT).length;
 $('cbar').innerHTML='<input class="sel" id="cq" type="search" placeholder="Buscar ticker, emissor, grupo…" value="'+esc(CS.q)+'"> '+segc('veic',CS.veic,[['','Todos'],['Direto','Direto'],['via','via FIDC Altitude PM']])+
  ' <span>Agrupar por</span> '+segc('modo',CS.modo,[['classe','Classe'],['grupo','Grupo econômico'],['lista','Sem grupos']])+' '+
  Object.keys(GON).map(g=>'<span class="chip cl g'+g+(GON[g]?' on':'')+'" data-gc="'+g+'" title="Mostrar/ocultar as colunas de '+GR[g]+'"><i class="gd"></i>'+GR[g]+'</span>').join('')+
  '<span class="chip cl'+(CS.zer?' on':'')+'" data-set="zer:!">Posições zeradas</span>'+
  '<span class="sg" title="Zoom da tabela"><span data-zoom="-10">−</span><span data-zoom="0" id="zv">'+CS.z+'%</span><span data-zoom="10">+</span></span>'+(n&&!VON?' <span class="btn alt" data-act="restaurar">Restaurar taxas ('+n+' editado'+(n>1?'s':'')+')</span>':'');
 $('cban').innerHTML=(VON?'<div class="banner">◷ Carteira em <b>'+dt(VD)+'</b> (data base: '+dt(D.meta.base)+'): fluxos até '+dt(VD)+', MTM da posição desse dia (com a regra do zero, R6), curva e TIRs até '+dt(VD)+'; participação do FIM no FIDC '+pc1(D.meta.share)+'. Grupo, emissor e taxas são os da data base; editar taxas, alertas do script, Ponte, Livro e Qualidade só na data base. <span class="btn" data-act="database">Voltar à data base</span></div>':'')+(n&&!VON?'<div class="banner">▲ '+n+' ativo(s) com retorno alvo/carrego editado localmente: curva, TIR s/ MTM e subtotais recalculados no navegador — não é o número oficial.</div>':'');
}
const custoV=x=>ok(x)?'bruta − cotista: '+bp(x)+' bps':'';
function takeResumo(){const k=D.kpis,c=k.cotista.cota_fechada||{},A=SUB.ativos;
 return 'Ativos + caixa rendem <b>'+cdi(k.spread)+'</b> bruto'+(ok(c.spread)?'; o cotista, <b>'+cdi(c.spread)+'</b> (bruta − cotista <b>'+bp(k.spread-c.spread)+' bps</b>)':'')+'. Ativos devolveram <b>'+mult(A.dpi)+'</b> do capital (DPI) e valem <b>'+mult(A.tvpi)+'</b> com o MTM (TVPI).';}
let KSA,TALT;
function renderKpis(){
 const k=D.kpis,c=k.cotista.cota_fechada||{},A=SUB.ativos,sd=D.saldos.mtm,u=UN[un].l;
 if(KSA===undefined){const ia=new Set(D.linhas.map(r=>r.id)),it=new Set(IDS);KSA=ksPme(D.livro.filter(x=>ia.has(x[8])),SUB.ativos.mtm);TALT=tirAlt(D.livro.filter(x=>it.has(x[8])),D.total_com_caixa.mtm-(D.caixa_ativo.sem_fluxo||0))[0];}
 const NEST=D.linhas.filter(r=>r.mtm_data).length,DB=VON?'em '+dt(VD):'na data-base';
 const tirSub=NEST?'Indicativa: inclui MTM estimado':!VON&&D.alertas.some(a=>a.titulo.includes('posição ausente na data base'))?'Indicativa: posição sem marca':'Fluxos e MTM de ativos + caixa, sem saldos';
 const h=kpi('PL '+DB,money(k.pl),'Ativos + caixa + saldos','','<b>PL '+DB.replace('-',' ')+'</b><br>Ativos '+pc1(k.ativos_mtm/k.pl)+' · caixa '+pc1(k.caixa_mtm/k.pl)+' · saldos '+pc1(sd/k.pl)+'<br>'+dual(k.pl))+
  kpi('Capital comprometido',CAP?money(CAP):'—',CAP?'PL atual / compromisso: '+pc1(k.pl/CAP)+'<div class="cbar"><i style="width:'+Math.min(100,(A.desembolso/CAP||0)*100)+'%"></i></div>'+money(A.desembolso)+' desembolsado ('+pc1(A.desembolso/CAP)+')':'','',CAP?'<b>Desembolsado pelos ativos</b><br>'+dual(A.desembolso)+' de '+dual(CAP):'')+
  kpi('Ativos (MTM, ex-caixa)',money(k.ativos_mtm),pc1(k.ativos_mtm/k.pl)+' do PL · DPI '+mult(A.dpi)+' · TVPI '+mult(A.tvpi),'','<b>Ativos (ex-caixa)</b><br>Devolvido: '+dual(A.retornado)+' (DPI '+mult(A.dpi)+')<br>TVPI '+mult(A.tvpi)+(ok(KSA)?'<br>KS-PME '+mult(KSA)+' (acima de 1,00x = bateu o CDI)':''))+
  kpi('Caixa '+DB,money(k.caixa_mtm),pc1(k.caixa_mtm/k.pl)+' do PL · sem CPR outros')+
  kpi('TIR bruta (ativos + caixa)',cdi(k.spread),(SEMCLS&&!VON?'<span class="neg">'+fmt(SEMCLS.valor,0)+' lançamento(s) sem classificação</span> · ':'')+tirSub+' · '+pc(k.tir)+' a.a.','n','<b>TIR bruta</b> '+pc(k.tir)+' a.a. nominal, '+esc(TIRB)+(ok(TALT)?'<br>Em '+esc(TAR)+': '+pc(TALT):'')+'<br>'+esc(tirSub)+(NEST?'<br>'+NEST+' ativo(s) com MTM estimado pela última posição':''))+
  kpi('TIR líquida do cotista',cdi(c.spread),ok(c.spread)?pc(c.nominal_aa)+' a.a. nominal · Fluxos e PL até '+dt(c.data):VON?'Só na data base':'TIR líquida indisponível','p',ok(c.spread)?'<b>TIR líquida do cotista</b><br>'+custoV(k.spread-c.spread):'');
 return slide('Carteira <span class="mu" style="text-transform:none;letter-spacing:0;font-weight:400">· '+u+(VON?' · em '+dt(VD):'')+'</span>','<div class="kpis">'+h+'</div>',{take:takeResumo(),tools:seletorData(),tip:'TIR = XIRR dos fluxos com o MTM como fluxo final; CDI+ = (1+TIR)/(1+TIR do CDI nos mesmos fluxos) − 1.'});
}
let CM='ativo',CMT=0;const NBAR=15;
function renderResultado(){
 const A=SUB.ativos,T=comCaixa();
 const it=CM==='ativo'?R.filter(r=>r.resultado).map(r=>({n:r.id,v:r.resultado,a:r.id})):Object.keys(SUB).filter(k=>k.startsWith('g:')).map(k=>({n:k.slice(2),v:SUB[k].resultado,g:k.slice(2)!=='Sem grupo'?k.slice(2):null}));
 it.push({n:'Caixa',v:D.caixa_ativo.resultado,a:'CAIXA',neu:1});
 const N=it.length,cx=it.at(-1),mostra=CMT||N<=NBAR?it:[cx,...it.slice(0,-1).sort((a,b)=>Math.abs(b.v)-Math.abs(a.v)||a.n.localeCompare(b.n)).slice(0,NBAR-1)];
 mostra.sort((a,b)=>a.v-b.v||a.n.localeCompare(b.n));
 const best=R.filter(r=>r.resultado).sort((a,b)=>b.resultado-a.resultado),mw=R.filter(r=>ok(r.retorno_alvo)&&indexadorTaxa(r,'indexador_alvo')==='CDI+'&&r.desembolso>0);
 const meta=mw.length?mw.reduce((s,r)=>s+r.retorno_alvo*r.desembolso,0)/mw.reduce((s,r)=>s+r.desembolso,0):null;
 const lk=r=>'<a class="lk" data-a="'+esc(r.id)+'">'+esc(r.id)+'</a> ('+sg(r.resultado,money(r.resultado))+')';
 const take='Resultado dos ativos <b>'+sg(A.resultado,money(A.resultado))+'</b> '+UN[un].l+(best.length?'; maior '+lk(best[0])+', pior '+lk(best.at(-1)):'')+'.'+(meta!=null&&ok(A.spread)?' Ativos rendem <b>'+cdi(A.spread)+'</b> vs retorno alvo médio <b>'+cdi(meta)+'</b> ('+sg(A.spread-meta,bp(A.spread-meta)+' bps')+').':'');
 $('cres').innerHTML=slide('Resultado',grafBarrasH(mostra,T.resultado)+'<p class="foot">'+(N>NBAR?(CMT?'Mostrando todos os '+N+' itens. <span class="btn" data-set="cmt:!">Mostrar só '+NBAR+'</span> · ':'Mostrando '+NBAR+' de '+N+' (Caixa + os '+(NBAR-1)+' maiores em valor absoluto). <span class="btn" data-set="cmt:!">Ver todos ('+N+')</span> · '):'')+'Do pior para o melhor; Caixa em cinza (não é ativo). Σ = resultado de ativos + caixa: <b>'+money(T.resultado)+'</b> '+UN[un].l+'. É dinheiro, não TIR. Clique numa barra para a ficha.</p>',
  {take,tools:segc('cm',CM,[['ativo','Por ativo'],['grupo','Por grupo']]),tip:'Contribuição de cada ativo (ou grupo) ao resultado líquido. Retorno alvo médio = retorno alvo CDI+ ponderado pelo desembolso.'});
}
function renderCarteira(){
 $('t_carteira').innerHTML=renderKpis()+'<section class="sl"><div class="bar" id="cbar"></div><div id="cban"></div><div id="ctab"></div><p class="foot">Valores em <b>'+UN[un].l+'</b> · negativo = saída de caixa · subtotais globais (ignoram filtros) · Retorno alvo e Carrego editáveis (Enter/Tab) · <span class="dot d-taxa"></span>curva pela taxa de emissão <span class="dot d-sem"></span>sem taxa <span class="dot d-ed"></span>editada · <span class="warn">⚠</span> MTM estimado ou prazo curto · totais: taxas e duration = média ponderada pelo MTM só dos ativos com número (<sup>*</sup> há outro indexador fora da média; passe o mouse) · veículo e flags: passe o mouse no ticker · clique na linha para a ficha</p></section><div id="cres"></div>';
 renderBarra();renderTabela();renderResultado();
}

/* ---------------- Carteira em outra data (seletor; Python pre-calcula cada data, a pagina so refaz somas e razoes) ---------------- */
const HI=D.historico&&D.historico.datas&&D.historico.datas.length?D.historico:null;
let VD=null,VON=false;                         /* VD = data escolhida (null = data base); VON = dados globais trocados para VD (so na aba Carteira e na gaveta) */
const B0={linhas:D.linhas,subtotais:D.subtotais,total_pl:D.total_pl,total_com_caixa:D.total_com_caixa,caixa_ativo:D.caixa_ativo,saldos:D.saldos,kpis:D.kpis,livro:D.livro,tau:TAU,fc:FC,ta:TA,fl:FL,share:D.meta.share},VC={};
const SOMA=['aporte_primario','compra_secundario','desembolso','iof','vendas','amortizacao','juros','retornado','fluxo_liquido','mtm','curva','efeito_mtm','resultado'];
function montarData(d){                        /* mesmas contas de montar_carteira / fechar_total (Python) sobre os numeros da data d */
 if(VC[d])return VC[d];
 const H=HI.por_data[d],[pl,sh,ta,taa,fc]=H.K,ef=B0.share?sh/B0.share:1,bm=new Map(B0.linhas.map(r=>[r.id,r])),pp=x=>pl?x/pl:null;
 const dias=s=>s?Math.round((Date.parse(d)-Date.parse(s))/864e5):null;
 const linhas=H.L.map(a=>{const [id,ci,vi,bi,md,en,pf,ddu,nr,ap,cs,iof,ve,am,ju,mtm,curva,tir,tc,sp,tcv,spcv,dur]=a,r0=bm.get(id)||HI.extra[id]||{};
  const bc=HI.bases_curva[bi],des=ap+cs,ret=ve+am+ju,fl=ret-des-iof,inv=des+iof,rh=(r0.rating_hist||[]).filter(x=>x[0]<=d),rt=rh.at(-1),di=dias(pf||null);
  return {...r0,id,classe:HI.classes[ci],veiculo:HI.veiculos[vi],base_curva:bc,mtm_data:md||null,entrada:en||null,primeiro_fluxo:pf||null,duration_data:ddu||null,duration_anos:dur,n_raizes:nr,
   aporte_primario:ap,compra_secundario:cs,desembolso:des,iof,vendas:ve,amortizacao:am,juros:ju,retornado:ret,fluxo_liquido:fl,mtm,curva,efeito_mtm:mtm-curva,resultado:fl+mtm,
   tir,tir_cdi:tc,spread:sp,tir_curva:tcv,spread_curva:spcv,curva_valida:bc==='Taxa de emissão'||bc==='Cota do administrador'||bc==='Posição zerada',
   dpi:inv>0?ret/inv:null,tvpi:inv>0?(ret+mtm)/inv:null,pct_pl:pp(mtm),dias:di,dias_posicao:en?dias(en):null,curto:di!=null&&di<HI.dias_curtos&&tir!=null,
   taxa_curva:bc==='Taxa de emissão'?r0.taxa_emissao:null,tem_posicao:mtm!==0,fonte_mtm:md?'estimado: posição de '+dt(md)+' (0 / ausente em '+dt(d)+', R6)':null,
   rating:rt?rt[1]:null,rating_data:rt?rt[0]:null,rating_hist:rh,compras:(r0.compras||[]).filter(c=>c[0]<=d),curva_detalhe:[],fluxos_curva:[],avisos:r0.avisos||[]};});
 const gk=r=>r.grupo!=null&&r.grupo!==''&&r.grupo!=='—'?r.grupo:'Sem grupo';
 const mem=k=>k==='ativos'?linhas:k.startsWith('g:')?linhas.filter(r=>gk(r)===k.slice(2)):linhas.filter(r=>r.classe===k||r.veiculo===k);
 const subtotais={};
 for(const [k,t] of Object.entries(H.S)){const sel=mem(k),s={};for(const c of SOMA)s[c]=sel.reduce((a,r)=>a+(r[c]||0),0);const inv=s.desembolso+s.iof;
  subtotais[k]=Object.assign(s,{tir:t[0],tir_cdi:t[1],spread:t[2],tir_curva:t[3],spread_curva:t[4],n:sel.length,pct_pl:pp(s.mtm),dpi:inv>0?s.retornado/inv:null,tvpi:inv>0?(s.retornado+s.mtm)/inv:null});}
 const comp=HI.componentes.map(([id,nome,veiculo],i)=>{const [m,res,tir]=H.C[i];return {id,nome,veiculo,mtm:m,resultado:res,tir,pct_pl:pp(m),fluxo_liquido:res-m};});
 const mc=comp.reduce((a,c)=>a+c.mtm,0),rc=comp.reduce((a,c)=>a+c.resultado,0),at=subtotais.ativos;
 const caixa_ativo={id:'CAIXA',nome:B0.caixa_ativo.nome,mtm:mc,resultado:rc,tir:H.CA[0],tir_cdi:H.CA[1],spread:H.CA[2],pct_pl:pp(mc),sem_fluxo:H.CA[3],componentes:comp,fluxo_liquido:rc-mc};
 const pick=o=>Object.fromEntries(['desembolso','aporte_primario','compra_secundario','iof','vendas','amortizacao','juros','retornado'].map(k=>[k,o[k]]));
 const tot={efeito_mtm:at.efeito_mtm,mtm:at.mtm+mc,resultado:at.resultado+rc,mtm_caixa:mc,resultado_caixa:rc,curva:at.curva+mc,pct_pl:pp(at.mtm+mc),...pick(at),
  tir:H.T[0],tir_cdi:H.T[1],spread:H.T[2],tir_curva:H.T[3],spread_curva:H.T[4]};tot.fluxo_liquido=tot.resultado-tot.mtm;
 const saldos={mtm:H.SD[0],resultado:H.SD[1],fluxo_liquido:H.SD[1]-H.SD[0],pct_pl:pp(H.SD[0]),cpr_outros:H.SD[2]};
 const mt=at.mtm+mc+saldos.mtm,rs=at.resultado+rc+saldos.resultado;
 const total_pl={...pick(at),fluxo_liquido:rs-mt,mtm:mt,curva:at.curva+mc+saldos.mtm,efeito_mtm:at.efeito_mtm,resultado:rs,pct_pl:pp(mt)};
 const livro=B0.livro.filter(x=>x[0]<=d).map(x=>x[1]==='FIDC PM'&&ef!==1?[...x.slice(0,6),x[6]*ef,...x.slice(7)]:x),fl={};   /* FIDC x participacao do dia */
 for(const x of livro)(fl[x[8]]=fl[x[8]]||[]).push(x);
 const rb=(o,f)=>o?Object.fromEntries(Object.entries(o).filter(([k])=>k<=d).map(([k,v])=>[k,f(v)])):null;
 return VC[d]={linhas,subtotais,total_pl,total_com_caixa:tot,caixa_ativo,saldos,kpis:{pl,ativos_mtm:at.mtm,caixa_mtm:mc,resultado:tot.resultado,tir:tot.tir,spread:tot.spread,cotista:{}},
  livro,tau:rb(B0.tau,v=>v-ta),fc:rb(B0.fc,v=>v/fc),ta:rb(B0.ta,v=>v-taa),fl,share:sh};
}
function vista(d){const v=d?montarData(d):B0;
 for(const k of ['linhas','subtotais','total_pl','total_com_caixa','caixa_ativo','saldos','kpis','livro'])D[k]=v[k];
 TAU=v.tau||{};FC=v.fc;TA=v.ta;FL=v.fl;D.meta.share=v.share;VON=!!d;KSA=undefined;OPS=null;recalcular();}
function escolherData(d){VD=d&&d!==D.meta.base&&HI&&HI.por_data[d]?d:null;vista(ABA==='carteira'?VD:null);SUJO=new Set(ABAS.map(a=>a[0]));mostrar(ABA);if(DR)desenharGaveta();}
function seletorData(){if(!HI)return '';const fm=new Set(Object.values(HI.datas.reduce((o,d)=>(o[d.slice(0,7)]=d,o),{})));
 return '<span class="dsel" title="'+esc('Carteira em outra data: '+HI.regra+' ('+HI.datas.length+' datas). Fluxos, MTM (regra do zero, R6), curva e TIRs até a data escolhida.')+'">Carteira em <select class="sel" id="cdata" aria-label="Data da carteira">'+
  '<option value="">'+dt(D.meta.base)+' · data base</option>'+HI.datas.slice().reverse().map(d=>'<option value="'+d+'"'+(d===VD?' selected':'')+'>'+dt(d)+(fm.has(d)?' · fim do mês':'')+'</option>').join('')+'</select>'+
  (VON?' <span class="btn" data-act="database">Data base</span>':'')+'</span>';}

/* ---------------- aba Livro de fluxos ---------------- */
const LF={fonte:'',coluna:'',cat:'',q:'',de:'',ate:'',inf:0};
const LCOLS=()=>[{t:'Data',l:1,v:x=>x[0],f:x=>dt(x[0])},{t:'Fundo',l:1,v:x=>x[1],f:x=>esc(x[1])},{t:'Fonte',l:1,v:x=>x[2],f:x=>esc(x[2])},
 {t:'Ticker vcra',l:1,v:x=>x[3],f:x=>esc(x[3]??'')},{t:'MTTP',v:x=>x[4],f:x=>x[4]??''},{t:'Descrição',l:1,v:x=>x[5],f:x=>'<span title="'+esc(x[5])+'">'+esc(x[5])+'</span>'},
 {t:'Valor',u:'R$',v:x=>x[6],f:x=>sg(x[6],fmt(x[6],2))},
 {t:'Categoria',l:1,v:x=>x[7],f:x=>esc(x[7]??'')},
 {t:'ID ativo',l:1,v:x=>x[8],f:x=>IDS.includes(x[8])?'<a class="lk" data-a="'+esc(x[8])+'">'+esc(x[8])+'</a>':'<span class="'+(x[8]==='NÃO MAPEADO'?'neg':'')+'">'+esc(x[8])+'</span>'},
 {t:'Coluna da carteira',l:1,v:x=>x[9],f:x=>'<span class="'+(x[9]==='NÃO CLASSIFICADO'?'neg':'')+'">'+esc(x[9])+'</span>'+(x[10]?' <span class="vh inf">INFERIDO</span>':'')}];
function filtrarLivro(){const ws=norm(LF.q).split(/\s+/).filter(Boolean);
 return D.livro.filter(x=>(!LF.fonte||x[2]===LF.fonte)&&(!LF.coluna||x[9]===LF.coluna)&&(!LF.cat||x[7]===LF.cat)&&(!LF.de||x[0]>=LF.de)&&(!LF.ate||x[0]<=LF.ate)&&(!LF.inf||x[10])&&(!ws.length||ws.every(w=>norm([x[8],x[3],x[5]].join(' ')).includes(w))));}
function renderLivro(){
 const opt=(i,k,l)=>'<select class="sel" data-lf="'+k+'"><option value="">'+l+'</option>'+[...new Set(D.livro.map(x=>x[i]))].sort().map(v=>'<option'+(LF[k]===v?' selected':'')+'>'+esc(v)+'</option>').join('')+'</select>';
 const inf=D.livro.filter(x=>x[10]),ninf=inf.reduce((a,x)=>a+x[6],0),ncl=D.livro.filter(x=>x[9]==='NÃO CLASSIFICADO'||x[8]==='NÃO MAPEADO').length;
 const take='<b>'+D.livro.length+'</b> lançamentos até '+dt(D.meta.base)+(inf.length?'; <b>'+inf.length+'</b> ajuste(s) inferido(s) somando <b>'+sg(ninf,fmt(ninf,2))+'</b> R$':'')+(ncl?'; <b class="neg">'+ncl+' sem classificação ou sem ativo</b>':'')+'.';
 $('t_livro').innerHTML=slide('Livro de fluxos','<div class="bar">'+opt(2,'fonte','Todas as fontes')+opt(9,'coluna','Todas as colunas')+opt(7,'cat','Todas as categorias')+'<input class="sel" type="search" data-lf="q" placeholder="ID, ticker ou descrição…" value="'+esc(LF.q)+'"> de <input class="sel" type="date" data-lf="de" value="'+LF.de+'"> até <input class="sel" type="date" data-lf="ate" value="'+LF.ate+'"> <span class="chip cl'+(LF.inf?' on':'')+'" data-set="inf:!">Só inferidos</span> <span class="btn" data-act="xlLivro">Exportar Excel (filtro atual)</span></div><div id="lres" class="foot" style="margin:0 0 8px"></div><div id="ltab"></div>',{take});
 renderLivroTab();
}
function renderLivroTab(){const rows=filtrarLivro(),s=rows.reduce((a,x)=>a+x[6],0);
 $('lres').innerHTML='<b>'+rows.length+'</b> lançamentos · soma <b>'+sg(s,fmt(s,2))+'</b> R$ · mais recentes primeiro (clique no título para ordenar) · uma linha por fluxo de caixa até a data base (R1–R4)';
 montar('ltab',()=>tabela('ltab',LCOLS(),filtrarLivro(),{k0:0,d0:-1,size:100}));}

/* ---------------- aba Ponte e checagens ---------------- */
function grafPonte(){
 const P=D.ponte,W=1240,rh=25,H=P.length*rh+30,L=600,u=UN[un];let run=0;const ext=[0];
 const bars=P.map(p=>{let a,b;if(p.tipo==='total'||p.tipo==='subtotal'){a=0;b=p.valor;run=p.valor;}else{a=run;b=run+p.valor;run=b;}ext.push(a,b);return {...p,a,b};});
 const lo=Math.min(...ext),hi=Math.max(...ext),sx=v=>L+(W-L-120)*(v-lo)/((hi-lo)||1);
 let s='<svg class="ch" viewBox="0 0 '+W+' '+H+'"><line x1="'+sx(0)+'" x2="'+sx(0)+'" y1="6" y2="'+(H-20)+'" style="stroke:var(--mu)"/>';
 bars.forEach((p,i)=>{const y=8+i*rh,tot=p.tipo==='total'||p.tipo==='subtotal',tip=tipA('<b>'+esc(p.rotulo)+'</b><br>'+dual(p.valor)+'<br>'+esc(p.fonte));
  s+='<text x="'+(L-10)+'" y="'+(y+13)+'" text-anchor="end"'+tip+' style="fill:var(--tx);font-size:11.5px;font-weight:'+(tot?600:400)+'">'+esc(p.rotulo.length>84?p.rotulo.slice(0,82)+'…':p.rotulo)+'</text>';
  s+='<rect'+tip+' x="'+Math.min(sx(p.a),sx(p.b))+'" y="'+(y+3)+'" width="'+Math.max(2,Math.abs(sx(p.b)-sx(p.a)))+'" height="16" rx="2" style="fill:'+(tot?'var(--navyl)':p.tipo==='dif'?'var(--warn)':p.valor>=0?'var(--pos)':'var(--neg)')+'"/>';
  s+='<text x="'+(Math.max(sx(p.a),sx(p.b))+6)+'" y="'+(y+15)+'">'+money(p.valor)+'</text>';});
 return s+'</svg><div class="leg"><span><i style="background:var(--navyl)"></i>Total / subtotal</span><span><i style="background:var(--pos)"></i>Positivo</span><span><i style="background:var(--neg)"></i>Negativo</span><span><i style="background:var(--warn)"></i>Diferença a explicar</span><span>eixo: '+u.l+'</span></div>';
}
const uni=c=>c.unidade||(/Participação/.test(c.nome)?'fração':/Lançamentos|Aplicações|duplicadas/.test(c.nome)?'n':'R$');
function renderPonte(){
 const P=D.ponte,calc=P.find(p=>p.tipo==='subtotal'),cot=P.filter(p=>p.tipo==='total').at(-1),dif=calc&&cot?calc.valor-cot.valor:null,pl=D.kpis.pl,c0=chk[0];
 const fecha=c0?c0.ok:Math.abs(dif)<=1;
 const take=(fecha?'<span class="pos">✓ A ponte fecha</span>':'<span class="neg">✗ A ponte não fecha</span>')+': dif = <b>R$ '+fmt(dif,2)+'</b> ('+bp(dif/pl)+' bps do PL); <b>'+FALHAS+'</b> de '+chk.length+' checagens falharam; participação do FIM no FIDC Altitude PM <b>'+pc(D.meta.share)+'</b>.';
 const rows=chk.map(c=>{const u=uni(c);return [c.ok?'<span class="ok">✓</span>':'<span class="err">✗</span>','<span class="'+(c.ok?'':'neg')+'">'+esc(c.nome)+'</span>',u==='fração'?pc(c.valor):u==='n'?fmt(c.valor,0):'R$ '+fmt(c.valor,2),c.tolerancia==null?'—':(u==='R$'?'R$ ':'')+fmt(c.tolerancia,0),'<span class="mu">'+esc(c.nota)+'</span>'];});
 $('t_ponte').innerHTML=slide('Ponte: resultado da carteira → resultado do cotista ('+UN[un].l+')',grafPonte(),{take,tip:'R17: resultado de ativos + caixa + despesas + ajustes + diferenças + CPR outros = PL − fluxo líquido de cotistas. Passe o mouse para a fonte de cada linha.'})+
  slide('Checagens',tsimples([['',1],['Checagem',1],['Valor'],['Tolerância'],['Regra',1]],rows).replace('<table class="t ns">','<table class="t ns" style="table-layout:auto">').replace(/<td class="l"><span class="mu">/g,'<td class="l wrap"><span class="mu">'));
}

/* ---------------- aba Qualidade dos dados ---------------- */
const LIM=D.limites||{};
const ESTR=/MTM \/ curva|Carrego \(spread\)|posição ausente|MTM estimado|rebaixado/;
function renderQual(){
 const m=D.meta,cc=m.cache,por={erro:[],aviso:[],info:[]};for(const a of D.alertas)por[a.nivel].push(a);
 const al=a=>'<div class="al '+a.nivel+'"><b>'+esc(a.titulo)+'</b><span>'+esc(a.texto)+'</span>'+(a.ids.length?'<span class="ids">'+a.ids.map(id=>'<a class="lk" data-a="'+esc(id)+'">'+esc(id)+'</a>').join(' · ')+'</span>':'')+'</div>';
 const kv=[['Fonte',esc(m.fonte)],['Linhas no livro',D.livro.length]];
 if(cc)kv.push(['Cache',esc(cc.modo)+(cc.carga_mais_antiga?' · carga mais antiga '+esc(cc.carga_mais_antiga)+' ('+cc.idade_dias+' d)':'')],['Linhas brutas cache / SQL',cc.linhas_cache==null?'—':fmt(cc.linhas_cache,0)+' / '+fmt(cc.linhas_sql,0)],['Hash do livro','<span class="form">'+esc(cc.livro_hash)+'</span>']);
 let h=slide('Resumo','<p style="margin:0 0 8px"><b class="neg">'+por.erro.length+'</b> erro(s) · <b class="warn">'+por.aviso.length+'</b> aviso(s) · <b>'+por.info.length+'</b> informativo(s).</p><table class="t ns" style="width:auto"><tbody>'+kv.map(([k,v])=>'<tr><td class="l mu">'+k+'</td><td class="l">'+v+'</td></tr>').join('')+'</tbody></table>');
 for(const [n,l] of [['erro','Erros (corrigir antes de usar)'],['aviso','Avisos'],['info','Informativos']])if(por[n].length)h+=slide(l+' ('+por[n].length+')',por[n].map(al).join(''));
 const lst=[...D.linhas,...D.caixa_ativo.componentes].map(r=>{const rr=R.find(x=>x.id===r.id);const f=rr?FLG(rr):(ALI[r.id]||[]).filter(a=>a.nivel!=='info').map(a=>({n:a.nivel,t:a.titulo+' — '+a.texto}));return {r,f,e:f.some(x=>ESTR.test(x.t))};}).filter(x=>x.f.length).sort((a,b)=>b.e-a.e);
 const G=LIM.grupo_max_pl?Object.keys(SUB).filter(k=>k.startsWith('g:')&&k!=='g:Sem grupo'&&SUB[k].pct_pl>LIM.grupo_max_pl):[];
 const li='<ul class="met">'+G.map(k=>'<li><a class="lk" data-g="'+esc(k.slice(2))+'">'+esc(k.slice(2))+'</a><span class="tg">limite</span><br><span class="warn">▲ Grupo com '+pc1(SUB[k].pct_pl)+' do PL, acima do limite de '+pc1(LIM.grupo_max_pl)+'</span></li>').join('')+
  lst.map(({r,f,e})=>'<li><a class="lk" data-a="'+esc(r.id)+'">'+esc(r.id)+'</a> <span class="mu">'+esc(r.emissor||r.nome||'')+'</span>'+(e?'<span class="tg">estresse</span>':'')+'<br>'+f.map(x=>'<span class="'+(x.n==='erro'?'neg':'warn')+'">'+(x.n==='erro'?'● ':'▲ ')+esc(x.t)+'</span>').join('<br>')+'</li>').join('')+'</ul>';
 h+=slide('Flags por ativo ('+(lst.length+G.length)+')',lst.length+G.length?li:'<p class="empty">Nenhuma flag por ativo.</p>',{tip:'Alertas de erro/aviso do ativo + flags derivadas na página (MTM/curva fora de 98–102%, carrego acima da emissão, MTM estimado, prazo curto, rebaixamento, várias raízes). "estresse" primeiro.'});
 $('t_qual').innerHTML=h;
}

/* ---------------- aba Regras ---------------- */
function renderRegras(){
 const tb=(t,h,rows,f)=>'<details class="more"><summary>'+t+' ('+rows.length+')</summary>'+tsimples(h.map(x=>[x,1]),rows.map(r=>r.map((c,i)=>f&&f[i]?f[i](c):esc(Array.isArray(c)?c.join(', '):c==null?'—':pv(c)))))+'</details>';
 const e=R.filter(r=>r.base_curva==='Taxa de emissão'&&r.tem_posicao).sort((a,b)=>b.mtm-a.mtm)[0]||R[0]||{id:'—'},u=UN[un].l;
 const li=(t,f,x)=>'<li><b>'+t+'</b> <span class="form">'+f+'</span><br><span class="mu">'+x+'</span></li>';
 const met='<ul class="met">'+
  li('Resultado','retornado − desembolso − IOF + MTM',money(e.retornado)+' − '+money(e.desembolso)+' − '+money(e.iof)+' + '+money(e.mtm)+' = <b>'+money(e.resultado)+'</b> '+u+'. Amortização e juros são caixa devolvido, nunca perda.')+
  li('TIR c/ MTM','XIRR(fluxos do livro, MTM como fluxo final), '+esc(TIRB),'<b>'+pc(e.tir)+'</b> a.a. Raízes numa grade em ln(1+r); com mais de uma, a mais próxima do chute (⚠).')+
  li('CDI+ (PME)','(1 + TIR) ÷ (1 + TIR do CDI nos mesmos fluxos) − 1','(1 + '+pc(e.tir)+') ÷ (1 + '+pc(e.tir_cdi)+') − 1 = <b>'+pc(e.spread)+'</b>.')+
  li('Saldo na curva (R16)','Σ −fluxo × fator do índice × (1 + taxa)^(du/252)',(e.fluxos_curva||[]).length+' fluxos, taxa '+pc(e.taxa_curva)+' → <b>'+money(e.curva)+'</b> '+u+'. FIDC e fundos: curva = cota.')+
  li('Efeito MTM','MTM − saldo na curva',money(e.mtm)+' − '+money(e.curva)+' = <b>'+sg(e.efeito_mtm,money(e.efeito_mtm))+'</b> '+u+'.')+
  li('DPI · TVPI','retornado ÷ (desembolso + IOF) · (retornado + MTM) ÷ (desembolso + IOF)','DPI <b>'+mult(e.dpi)+'</b>, TVPI <b>'+mult(e.tvpi)+'</b>.')+
  li('Subtotais','XIRR dos fluxos somados + Σ MTM','Nunca média de TIRs. Taxas médias só em CDI+, ponderadas pelo MTM.')+'</ul>';
 const orig=x=>'<span class="'+(x==='sem mapa'?'neg':String(x).startsWith('auto')?'warn':'')+'">'+esc(x)+'</span>';
 $('t_regras').innerHTML=slide('Regras aplicadas','<div class="rg">'+D.regras.texto.map(([k,t])=>'<p><b>'+esc(k)+'</b>&nbsp; '+esc(t)+'</p>').join('')+'</div>')+
  slide('Tabelas de regras (editáveis no topo do script)',tb('5A. MTTP_CD → categoria',['MTTP_CD','Categoria'],D.regras.mttp)+tb('5B. De-para ticker do vcra → ID da linha',['Chave','ID'],D.regras.mapa)+
   tb('Linhas de caixa do FIM e regra de MTM (R6/R8/R10)',['ID','Linha','Ativos da posição somados'],D.regras.caixa)+
   tb('Tickers do livro e como foram resolvidos',['Fonte','Ticker do vcra','ID','Origem'],D.regras.tickers,[null,null,x=>IDS.includes(x)?'<a class="lk" data-a="'+esc(x)+'">'+esc(x)+'</a>':esc(x),orig])+
   tb('Parâmetros desta execução',['Parâmetro','Valor'],D.regras.parametros))+
  slide('Como calculamos (exemplo: <a class="lk" data-a="'+esc(e.id)+'" style="text-transform:none">'+esc(e.id)+'</a>)',met);
}

/* ---------------- ficha (aba Fluxos por ativo e gaveta usam o mesmo desenho) ---------------- */
function cabecalho(ctx,tit,sub,chips){
 return '<div class="dh"><div><h2>'+tit+'</h2><div class="mu">'+sub+'</div></div>'+(ctx==='drw'?'<div class="nav"><span class="btn alt" data-act="abrirtab" title="Abrir esta ficha na aba Fluxos por ativo">Abrir em Fluxos por ativo</span>'+(DR.t==='a'?'<span class="btn" data-nav="-1" title="Anterior (←)">‹</span><span class="btn" data-nav="1" title="Próximo (→)">›</span>':'')+'<span class="btn" data-act="fechar" title="Fechar (Esc)">✕</span></div>':'')+'</div>'+
  '<div class="chips">'+chips.filter(Boolean).map(c=>'<span class="chip">'+c+'</span>').join('')+'</div>';}
function porColuna(fl){const m={};for(const x of fl)m[x[9]]=(m[x[9]]||0)+x[6];const s=fl.reduce((a,x)=>a+x[6],0);
 return tsimples([['Coluna da carteira',1],['Valor <span class="un">('+UN[un].l+')</span>']],Object.keys(m).sort().map(k=>[esc(k),sg(m[k],money(m[k]))]),'<tr class="tot"><td class="l">Soma dos fluxos</td><td>'+sg(s,money(s))+'</td></tr>');}
const fluxos=(fl,mtm,o,ex)=>'<div class="g2 ds"><div><h4>Fluxos de caixa e resultado acumulado ('+UN[un].l+')</h4>'+grafFluxos(fl,mtm,o)+'</div><div><h4>Fluxos por coluna da carteira</h4>'+porColuna(fl)+(ex||'')+'</div></div>';
function outras(fl,fim,tir){if(!TA&&!FC)return '';const [ta,sa]=tirAlt(fl,fim);
 return tsimples([['Medida',1],['Valor'],['Como',1]],[['TIR c/ MTM em '+esc(TAR),sg(ta,pc(ta)),'<span class="mu">mesmos fluxos e MTM; Δ vs '+esc(TIRB)+': '+(ok(ta)&&ok(tir)?bp(ta-tir)+' bps':'—')+'</span>'],
  ['CDI+ em '+esc(TAR),cdi(sa),'<span class="mu">(1 + TIR) ÷ (1 + TIR do CDI) − 1, na mesma base</span>'],['KS-PME',mult(ksPme(fl,fim)),'<span class="mu">(Σ entradas × fator CDI + MTM) ÷ Σ saídas × fator CDI; acima de 1,00x = bateu o CDI</span>']]);}
const lancs=(ctx,n)=>ds('Lançamentos do livro deste ativo ('+n+') — mais recentes primeiro','<div id="'+ctx+'_l"></div>');
const notas=(F,INF)=>ds('Notas de dados',F.length||INF.length?F.map(x=>'<div class="al '+x.n+'"><span>'+esc(x.t)+'</span></div>').join('')+INF.map(a=>'<div class="al info"><b>'+esc(a.titulo)+'</b><span>'+esc(a.texto)+'</span></div>').join(''):'<p class="mu">Nenhuma flag para este ativo.</p>');
function dAtivo(r,ctx){
 const fl=FL[r.id]||[],F=FLG(r),u=UN[un].l,mc=mtmCurva(r),dur=r.duration_anos,via=r.veiculo.includes('via'),ix=r.indexador;
 let h=cabecalho(ctx,esc(r.id),esc(r.emissor||''),[esc(r.classe),esc(r.veiculo)+(via?' · part. '+pc1(D.meta.share):''),esc(ix||'—'),grp(r)!=='Sem grupo'?'<a class="lk" data-g="'+esc(grp(r))+'">'+esc(grp(r))+'</a>':'Sem grupo',
  '<span'+((r.rating_hist||[]).length>1?tipA('<b>Histórico de rating</b><br>'+r.rating_hist.map(x=>dt(x[0])+': '+esc(x[1]||'NR')).join('<br>')):'')+'>Rating '+esc(r.rating||'—')+(r.rating_data?' ('+(r.rating_data==='1900-01-01'?'sem data':dt(r.rating_data))+')':'')+((r.rating_hist||[]).length>1?' ⓘ':'')+(rebaixa(r)?' <span class="neg">rebaixado</span>':'')+'</span>',
  ok(dur)?'Duration '+fmt(dur)+' anos ('+dt(r.duration_data)+')':null,r.entrada?'Início '+dt(r.entrada)+' · '+r.dias_posicao+' dias':'Início anterior ao livro',r.fonte_mtm?'MTM: '+esc(r.fonte_mtm):null,r.tem_posicao?null:'<span class="warn">encerrado</span>']);
 const er=F.filter(x=>x.n==='erro');if(er.length)h+='<p class="neg" style="margin:4px 0 0">● '+esc(er[0].t)+(er.length>1?' (+'+(er.length-1)+')':'')+'</p>';
 const ef=ok(r.efeito_mtm)&&r.curva?r.efeito_mtm/r.curva:null,sp=ef!=null&&ok(dur)&&dur>0?bp(-ef/dur):null;
 h+='<div class="kpis k4" style="margin-top:12px">'+
  kpi('MTM'+(r.mtm_data?' <span class="warn">⚠</span>':''),money(r.mtm),r.mtm_data?'estimado: última posição '+dt(r.mtm_data):pc1(r.pct_pl)+' do PL'+(pcap(r)!=null?' · '+pc1(pcap(r))+' do comprometido':''),'','<b>MTM</b> '+dual(r.mtm))+
  kpi('Resultado líquido',sg(r.resultado,money(r.resultado)),'MTM + fluxo líquido','p','<b>Resultado</b> = retornado − desembolso − IOF + MTM<br>Desembolso '+money(r.desembolso)+' (primário '+money(r.aporte_primario)+' · secundário '+money(r.compra_secundario)+') · IOF '+money(r.iof)+'<br>Retornado '+money(r.retornado)+' (vendas '+money(r.vendas)+' · amort. '+money(r.amortizacao)+' · juros '+money(r.juros)+')<br>valores em '+u)+
  kpi('TIR c/ MTM'+(r.curto||r.n_raizes>1?' <span class="warn">⚠</span>':''),sg(r.tir,pc(r.tir)),r.curto?'<span class="warn">⚠ prazo de '+r.dias+' dias</span>':r.n_raizes>1?'<span class="warn">'+r.n_raizes+' raízes</span>':'a.a. · '+esc(TIRB),'p')+
  kpi('CDI+ c/ MTM',cdi(r.spread),'TIR do CDI nos mesmos fluxos: '+pc(r.tir_cdi))+
  kpi('TIR s/ MTM',sg(r.tir_curva,pc(r.tir_curva)),r.tir_curva==null?'sem curva':'CDI+ s/ MTM '+cdi(r.spread_curva))+
  kpi('DPI / TVPI',mult(r.dpi)+' / '+mult(r.tvpi),'desembolso / compromisso '+pc1(pcap(r)),'','DPI = retornado ÷ (desembolso + IOF)<br>TVPI = (retornado + MTM) ÷ (desembolso + IOF)')+
  kpi('Saldo na curva',money(r.curva),esc(r.base_curva||'')+(ok(r.taxa_curva)?' · '+tx(r.indexador_curva||ix,r.taxa_curva):'')+(mc!=null?' · MTM/curva <span class="'+(mc<.98||mc>1.02?'warn':'')+'">'+pc1(mc)+'</span>':''))+
  kpi('Efeito MTM',sg(r.efeito_mtm,money(r.efeito_mtm)),'MTM − curva'+(ef!=null?' · '+pc(ef)+(sp?' ≈ '+sp+' bps de spread':''):''),'',sp?'Aproximação: −efeito ÷ curva ÷ duration':'')+'</div>';
 const dd=v=>ok(v)&&ok(r.taxa_emissao)?bp(v-r.taxa_emissao):'—';
 h+=ds('Taxas',tsimples([['Taxa',1],['Valor (% a.a.)',1],['Δ vs emissão (bps)'],['Fonte',1]],[
  ['Taxa de emissão',tx(ix,r.taxa_emissao),'—','<span class="mu">'+esc(r.fonte_emissao||'—')+'</span>'],
  ['Carrego (spread)',inpTaxa(r,'carrego'),r.indexador_carrego===ix?dd(r.carrego):'—','<span class="mu">'+esc(r.fonte_carrego||'—')+'</span>'],
  ['Retorno alvo'+(r.editado?' <span class="vh inf">editado</span>':''),inpTaxa(r,'retorno_alvo'),indexadorTaxa(r,'indexador_alvo')===ix?dd(r.retorno_alvo):'—','<span class="mu">'+esc(r.fonte_retorno_alvo||'—')+'</span>'],
  ['Taxa média de compra',tx(ix,r.taxa_compra),dd(r.taxa_compra),'<span class="mu">'+(ok(r.taxa_compra)?'boletas de compra com taxa, média ponderada pelo financeiro':r.taxa_compra===undefined?'—':'nenhuma boleta de compra com taxa')+'</span>'],
  ['Realizado c/ MTM',cdi(r.spread),ix==='CDI+'?dd(r.spread):'—','<span class="mu">XIRR + PME</span>'],
  ['Realizado s/ MTM',cdi(r.spread_curva),ix==='CDI+'?dd(r.spread_curva):'—','<span class="mu">curva na taxa de emissão ou no retorno alvo editado</span>']])+
  '<p class="foot">Retorno alvo e carrego: digite em p.p. e confirme com Enter ou Tab (apague para restaurar). Só o retorno alvo muda a curva.'+(Object.keys(EDIT).length?' <span class="btn alt" data-act="restaurar">Restaurar taxas</span>':'')+'</p>'+
  (r.compras?.length?'<details class="more"><summary>Boletas de compra ('+r.compras.length+')</summary>'+tsimples([['Liquidação',1],['Veículo',1],['Tipo',1],['Financeiro ('+u+')'],['Taxa (% a.a.)'],['Δ vs emissão (bps)']],r.compras.map(c=>[dt(c[0]),esc(c[4]),esc(c[3]),money(c[1]),tx(ix,c[2]),dd(c[2])]))+
   '<p class="foot">Δ positivo = taxa da boleta acima da taxa de emissão (preço abaixo do par). Boletas do FIDC × participação de hoje. A vcra não traz taxa: compras diretas do FIM em secundário ficam sem taxa.</p></details>':''));
 h+=fluxos(fl,r.mtm,{},D.hist_mtm?.[r.id]?.length>1?ds('MTM no fim de cada mês ('+u+')',grafMtm(D.hist_mtm[r.id])+'<p class="foot">FIM direto + FIDC × participação do dia. A curva não é recalculada nessas datas.</p>'):'');
 if(r.curva_detalhe?.length){const s=r.curva_detalhe.reduce((a,d)=>a+d.contribuicao,0),bate=Math.abs(s-r.curva)<1;
  h+=ds('Saldo na curva, fluxo a fluxo (R16)','<p class="foot" style="margin:0 0 6px">Índice: <b>'+({'CDI+':'CDI','IPCA+':'IPCA',PRE:'nenhum (pré)'}[r.indexador_curva||ix]||esc(r.indexador_curva||ix))+'</b> · taxa: <b>'+tx(r.indexador_curva||ix,r.taxa_curva)+'</b> ('+esc(r.base_curva)+')</p>'+
   tsimples([['Data',1],['Valor ('+u+')'],['Dias úteis CDI'],['Fator do índice'],['Fator do spread'],['Fator total'],['Contribuição ('+u+')']],r.curva_detalhe.map(d=>[dt(d.data),sg(d.valor,money(d.valor)),d.du,fmt(d.fator_indice,6),fmt(d.fator_spread,6),fmt(d.fator,6),sg(d.contribuicao,money(d.contribuicao))]),
   '<tr class="tot"><td class="l" colspan="6">Saldo na curva = Σ contribuição '+(bate?'<span class="ok">✓</span>':'<span class="err">✗ difere de '+money(r.curva)+'</span>')+'</td><td>'+money(s)+'</td></tr>'));}
 let sens='';
 if(r.mtm>0&&fl.length){const vs=fl.map(x=>x[6]),ts=fl.map(x=>TAU[x[0]]);
  const sn=[0,-.01,-.05].map(s=>{const t=xirrJS(vs.concat(r.mtm*(1+s)),ts.concat(0),r.resultado+s*r.mtm<0?-0.5:0.1);return [s,t,ok(t)&&ok(r.tir_cdi)?(1+t)/(1+r.tir_cdi)-1:null];});
  sens='<p class="foot" style="margin:6px 0 4px"><b>Sensibilidade da TIR à marca</b></p>'+tsimples([['Choque no MTM',1],['TIR c/ MTM (% a.a.)'],['CDI+ (% a.a.)'],['Δ TIR (bps)']],sn.map(([s,t,c])=>[s?pc(s,0):'sem choque',pc(t),cdi(c),s&&ok(t)&&ok(sn[0][1])?bp(t-sn[0][1]):'—']))+
   (ok(sn[0][1])&&ok(r.tir)&&Math.abs(sn[0][1]-r.tir)>1e-4?'<p class="foot warn">Recalculada no navegador ('+pc(sn[0][1])+') difere da TIR do script ('+pc(r.tir)+').</p>':'');}
 const om=outras(fl,r.mtm,r.tir);
 if(sens||om)h+='<details class="more ds"><summary>Sensibilidade e outras medidas</summary>'+sens+(om?'<p class="foot" style="margin:10px 0 4px"><b>Outras medidas</b></p>'+om:'')+'</details>';
 h+=lancs(ctx,fl.length)+notas(F,(VON?[]:ALI[r.id]||[]).filter(a=>a.nivel==='info'));
 return {h,fl};
}
function dCaixa(id,ctx){
 const C=D.caixa_ativo,c=id==='CAIXA'?C:C.componentes.find(x=>x.id===id),ids=new Set(id==='CAIXA'?C.componentes.map(x=>x.id):[id]),fl=D.livro.filter(x=>ids.has(x[8])),u=UN[un].l;
 let h=cabecalho(ctx,esc(c.nome),id==='CAIXA'?'Caixa total (FIM + FIDC Altitude PM + Dolomitas, sem explodir)':esc(c.id),['Caixa',esc(c.veiculo||'')]);
 h+='<div class="kpis k4" style="margin-top:12px">'+kpi('MTM',money(c.mtm),pc1(c.pct_pl)+' do PL')+kpi('Resultado líquido',sg(c.resultado,money(c.resultado)),'MTM + fluxo líquido','p')+kpi('TIR c/ MTM',pc(c.tir),ok(c.spread)?cdi(c.spread):'a.a. · '+esc(TIRB),'p')+kpi('Fluxo líquido',sg(c.fluxo_liquido,money(c.fluxo_liquido)),'ótica do fundo')+'</div>';
 if(id==='CAIXA')h+=ds('Componentes',tsimples([['Componente',1],['MTM ('+u+')'],['Resultado ('+u+')'],['TIR (% a.a.)'],['% PL']],C.componentes.map(x=>['<a class="lk" data-a="'+esc(x.id)+'">'+esc(x.nome)+'</a>',money(x.mtm),sg(x.resultado,money(x.resultado)),pc(x.tir),pc1(x.pct_pl)])));
 h+=fluxos(fl,c.mtm)+lancs(ctx,fl.length);
 const al=ALI[id]||[];if(al.length)h+=ds('Notas de dados',al.map(a=>'<div class="al '+a.nivel+'"><b>'+esc(a.titulo)+'</b><span>'+esc(a.texto)+'</span></div>').join(''));
 return {h,fl};
}
function dGrupo(g,ctx){
 const k='g:'+g,S=SUB[k]||{},m=membros(k,R),u=UN[un].l,f=m.flatMap(FLG),fl=m.flatMap(r=>FL[r.id]||[]).sort((a,b)=>a[0]<b[0]?-1:a[0]>b[0]?1:0);
 let h=cabecalho(ctx,esc(g),'Grupo econômico · '+m.length+' papel(is)',[...new Set(m.map(r=>r.rating).filter(Boolean))].map(x=>'Rating '+esc(x)));
 h+='<div class="kpis k4" style="margin-top:12px">'+kpi('MTM',money(S.mtm),pc1(S.pct_pl)+' do PL')+kpi('Desembolso / compromisso',pc1(CAP?m.reduce((a,r)=>a+(r.desembolso||0),0)/CAP:null),'Σ desembolso ÷ capital')+kpi('Resultado líquido',sg(S.resultado,money(S.resultado)),'DPI '+mult(S.dpi)+' · TVPI '+mult(S.tvpi),'p')+kpi('TIR c/ MTM',sg(S.tir,pc(S.tir)),cdi(S.spread)+' · fluxos somados','p')+'</div>';
 h+=ds('Papéis',tsimples([['Ticker',1],['Taxa de emissão (% a.a.)'],['Carrego (% a.a.)'],['MTM / curva'],['MTM ('+u+')'],['CDI+ c/ MTM'],['',1]],m.map(r=>['<a class="lk" data-a="'+esc(r.id)+'">'+esc(r.id)+'</a>'+veic(r.veiculo),tx(r.indexador,r.taxa_emissao),tx(r.indexador_carrego,r.carrego),pc1(mtmCurva(r)),money(r.mtm),cdi(r.spread),flagHtml(FLG(r))])));
 h+=fluxos(fl,S.mtm||0);
 const om=outras(fl,S.mtm,S.tir);if(om)h+='<details class="more ds"><summary>Outras medidas</summary>'+om+'</details>';
 if(f.length)h+=ds('Notas de dados',f.map(x=>'<div class="al '+x.n+'"><span>'+esc(x.t)+'</span></div>').join(''));
 return {h,fl:null};
}
function dCarteira(ctx){
 const A=SUB.ativos,ids=new Set(R.map(r=>r.id)),fl=D.livro.filter(x=>ids.has(x[8]));
 let h=cabecalho(ctx,'Carteira — todos os ativos (ex-caixa)','Fluxos mensais dos ativos, sem caixa e sem saldos do fundo',[R.filter(r=>r.tem_posicao).length+' com posição',R.filter(r=>!r.tem_posicao).length+' encerrado(s)']);
 h+='<div class="kpis k4" style="margin-top:12px">'+kpi('MTM',money(A.mtm),pc1(A.pct_pl)+' do PL')+kpi('Resultado líquido',sg(A.resultado,money(A.resultado)),'retornado '+money(A.retornado)+' · desembolso '+money(A.desembolso),'p')+kpi('TIR c/ MTM',sg(A.tir,pc(A.tir)),cdi(A.spread)+' · '+esc(TIRB),'p')+kpi('DPI / TVPI',mult(A.dpi)+' / '+mult(A.tvpi),'desembolso / compromisso '+pc1(pcap(A)))+'</div>';
 h+='<div class="ds"><h4>Curva J: fluxos por mês e resultado acumulado ('+UN[un].l+')</h4>'+grafFluxos(fl,A.mtm,{mes:true,cap:CAP})+'</div>'+ds('Fluxos por coluna da carteira',porColuna(fl));
 const om=outras(fl,A.mtm,A.tir);if(om)h+='<details class="more ds"><summary>Outras medidas</summary>'+om+'</details>';
 return {h,fl:null};
}
function ficha(k,ctx){const t=k[0],id=k.slice(2);
 if(t==='a'){const r=R.find(x=>x.id===id);if(r)return dAtivo(r,ctx);}
 if(t==='c')return dCaixa(id,ctx);if(t==='g')return dGrupo(id,ctx);return dCarteira(ctx);}
function pinta(el,k,ctx){const o=ficha(k,ctx);el.innerHTML=o.h;if(o.fl)montar(ctx+'_l',()=>tabela(ctx+'_l',LCOLS(),o.fl,{k0:0,d0:-1,size:50}));}
const chave=id=>(D.linhas.some(r=>r.id===id)?'a:':'c:')+id;

/* ---------------- aba Fluxos por ativo ---------------- */
let ASEL=D.linhas.length?'a:'+D.linhas[0].id:'p:',OPS=null,CBV=[],CBK=0;
function opcoes(){if(OPS)return OPS;const C=D.caixa_ativo;
 OPS=[{k:'p:',a:'Carteira — todos os ativos (ex-caixa)',b:''},...D.linhas.map(r=>({k:'a:'+r.id,a:grp(r)+' · '+(r.emissor||'–')+' · ',b:r.id})),{k:'c:CAIXA',a:'Caixa · Total (FIM + FIDC Altitude PM + Dolomitas) · ',b:'CAIXA'},
  ...C.componentes.map(c=>({k:'c:'+c.id,a:'Caixa · '+c.nome+' · ',b:c.id})),...[...new Set(D.linhas.map(grp))].filter(g=>g!=='Sem grupo').sort().map(g=>({k:'g:'+g,a:'Grupo · ',b:g}))].map(x=>({...x,z:norm(x.a+' '+x.b)}));
 return OPS;}
const rotulo=k=>{const o=opcoes().find(x=>x.k===k);return o?o.a+o.b:'';};
function cbDesenha(q){const ws=norm(q).split(/\s+/).filter(Boolean);CBV=opcoes().filter(x=>ws.every(w=>x.z.includes(w)));CBK=Math.min(CBK,Math.max(0,CBV.length-1));
 $('cbl').innerHTML=CBV.length?CBV.map((x,i)=>'<div data-cbi="'+i+'" class="'+(i===CBK?'sel':'')+'">'+esc(x.a)+'<b>'+esc(x.b)+'</b></div>').join(''):'<div class="mu">Nenhum ativo encontrado</div>';$('cbl').classList.add('on');
 const s=$('cbl').children[CBK];if(s&&s.scrollIntoView)s.scrollIntoView({block:'nearest'});}
function selAtivo(k){ASEL=k;delete TS.tab_l;renderAtivo();}
function renderAtivo(){
 $('t_ativo').innerHTML='<section class="sl"><div class="bar" style="margin:0"><b style="color:var(--tx)">Ativo</b><div class="cb"><input id="cb" autocomplete="off" spellcheck="false" placeholder="Buscar por grupo econômico, emissor ou ticker…" value="'+esc(rotulo(ASEL))+'"><div id="cbl"></div></div><span class="btn" data-anav="-1" title="Ativo anterior na ordem da tabela">‹</span><span class="btn" data-anav="1" title="Próximo ativo">›</span></div></section><section class="sl" id="afi"></section>';
 pinta($('afi'),ASEL,'tab');
}

/* ---------------- gaveta ---------------- */
let DR=null;
function abrir(t,id){DR={t,id};delete TS.drw_l;desenharGaveta(true);$('drw').classList.add('on');$('dim').classList.add('on');try{history.replaceState(null,'','#'+t+'='+encodeURIComponent(id));}catch(e){}}
function desenharGaveta(topo){if(!DR)return;const w=$('drw'),sc=w.scrollTop;pinta(w,DR.t+':'+DR.id,'drw');w.scrollTop=topo?0:sc;}
function fechar(){DR=null;$('drw').classList.remove('on');$('dim').classList.remove('on');try{history.replaceState(null,'','#');}catch(e){}}
function irAtivo(id){const k=chave(id);abrir(k[0],id);}
const ordem=()=>ORD.length?ORD:D.linhas.map(r=>r.id);

/* ---------------- busca global ---------------- */
let QS=[],QK=0;
const QI=[...D.linhas.map(r=>({t:'a',k:r.id,n:r.id,s:[r.emissor,grp(r),r.classe].filter(Boolean).join(' · ')})),
 ...[...new Set(D.linhas.map(grp))].filter(g=>g!=='Sem grupo').map(g=>({t:'g',k:g,n:g,s:'grupo econômico'})),
 {t:'c',k:'CAIXA',n:'Caixa',s:'total'},...D.caixa_ativo.componentes.map(c=>({t:'c',k:c.id,n:c.nome,s:'caixa · '+c.id}))].map(x=>({...x,z:norm(x.n+' '+x.k+' '+x.s)}));
function buscar(q){const ws=norm(q).split(/\s+/).filter(Boolean);if(!ws.length)return [];
 const sub=(w,z)=>{let i=0;for(const ch of z){if(ch===w[i])i++;if(i===w.length)return true;}return false;};
 return QI.map(x=>{let s=0;for(const w of ws){if(norm(x.n).startsWith(w))s+=3;else if(x.z.includes(w))s+=2;else if(sub(w,x.z))s+=.5;else return null;}return [s,x];}).filter(Boolean).sort((a,b)=>b[0]-a[0]).slice(0,12).map(p=>p[1]);}
function qDesenha(){$('qres').innerHTML=QS.length?QS.map((x,i)=>'<div data-qi="'+i+'" class="'+(i===QK?'sel':'')+'"><span><b>'+esc(x.n)+'</b></span><small>'+esc(x.s)+'</small></div>').join(''):'<div><small>Nada encontrado</small></div>';$('qres').classList.add('on');}
function qAbre(x){$('qres').classList.remove('on');$('q').blur();abrir(x.t,x.k);}

/* ---------------- navegacao: cada aba so e desenhada quando aparece ---------------- */
const ABAS=[['carteira','Carteira',renderCarteira],['ativo','Fluxos por ativo',renderAtivo],['livro','Livro de fluxos',renderLivro],['ponte','Ponte e checagens',renderPonte],['qual','Qualidade dos dados',renderQual],['regras','Regras',renderRegras]];
let ABA='carteira',SUJO=new Set(ABAS.map(a=>a[0]));const CK=[0,0,0,null,null];
function mostrar(id){ABA=id;if(HI&&!!(id==='carteira'&&VD)!==VON){vista(id==='carteira'?VD:null);SUJO=new Set(ABAS.map(a=>a[0]));if(DR)desenharGaveta();}document.querySelectorAll('.tab').forEach(t=>t.classList.toggle('on',t.id==='t_'+id));document.querySelectorAll('#nav a').forEach(a=>a.classList.toggle('on',a.dataset.tab===id));
 if(SUJO.delete(id))ABAS.find(a=>a[0]===id)[2]();else if(id==='carteira')posTabela();}
function atualizar(){SUJO=new Set(ABAS.map(a=>a[0]));mostrar(ABA);if(DR)desenharGaveta();}   /* unidade ou taxa editada: redesenha so o visivel */
function tema(m){document.documentElement.dataset.theme=m==='dark'?'dark':'';$('tema').title='Tema: '+(m==='dark'?'escuro':'claro')+' (clique para trocar)';}
function iniciar(){
 const atr=D.alertas.find(a=>/Data base anterior/.test(a.titulo)),b=D.meta.base.split('-').reverse().join('/');
 $('sub').innerHTML='Data base (D-1): <b>'+b+'</b> · gerado em '+esc(D.meta.gerado)+' · TIR '+esc(TIRB)+(NEST?' · <span class="am" data-tip="Ativos com MTM estimado pela última posição: TIR indicativa">⚠ '+NEST+' MTM estimado</span>':'')+(atr?' · <span class="am"'+tipA(esc(atr.texto))+'>base &lt; D-1</span>':'');
 $('unidade').innerHTML=Object.entries(UN).map(([k,v])=>'<span data-un="'+k+'" class="'+(k===un?'on':'')+'">'+v.l+'</span>').join('');
 $('nav').innerHTML=ABAS.map(([id,l])=>'<a data-tab="'+id+'">'+l+(id==='ponte'?'<span class="cnt'+(FALHAS?'':' ok')+'">'+(FALHAS||'✓')+'</span>':id==='qual'?'<span class="cnt'+(NERR+NAV?'':' ok')+'">'+(NERR+NAV)+'</span>':'')+'</a>').join('');
 $('main').innerHTML=ABAS.map(([id])=>'<div class="tab" id="t_'+id+'"></div>').join('');
 let tm=LSG('tema')==='dark'?'dark':'light';tema(tm);
 $('tema').onclick=()=>{tm=tm==='dark'?'light':'dark';LSG('tema',tm);tema(tm);};
 $('btnxl').onclick=exportarExcel;
 mostrar('carteira');
 const TIP=$('tip');
 document.addEventListener('mouseover',e=>{const t=e.target.closest&&e.target.closest('[data-tip]');if(!t||!t.dataset.tip){TIP.style.display='none';return;}TIP.innerHTML=t.dataset.tip;TIP.style.display='block';});
 document.addEventListener('mousemove',e=>{if(TIP.style.display!=='block')return;const p=14,r=TIP.getBoundingClientRect();let x=e.clientX+p,y=e.clientY+p;if(x+r.width>innerWidth-8)x=e.clientX-r.width-p;if(y+r.height>innerHeight-8)y=e.clientY-r.height-p;TIP.style.left=Math.max(4,x)+'px';TIP.style.top=Math.max(4,y)+'px';});
 document.addEventListener('click',e=>{const t=e.target,c=s=>t.closest&&t.closest(s);let x;
  if(!c('.srch'))$('qres').classList.remove('on');
  if(c('input'))return;
  const naAba=!c('#drw')&&c('#t_ativo');
  if((x=c('[data-a]'))){const k=chave(x.dataset.a);return naAba?selAtivo(k):abrir(k[0],x.dataset.a);}
  if((x=c('[data-g]')))return naAba?selAtivo('g:'+x.dataset.g):abrir('g',x.dataset.g);
  if((x=c('[data-qi]')))return qAbre(QS[+x.dataset.qi]);
  if((x=c('#nav a')))return mostrar(x.dataset.tab);
  if((x=c('[data-un]'))){un=x.dataset.un;document.querySelectorAll('#unidade span').forEach(s=>s.classList.toggle('on',s===x));return atualizar();}
  if((x=c('[data-gc]'))){const g=x.dataset.gc;GON[g]=GON[g]?0:1;x.classList.toggle('on',!!GON[g]);$('cwrap').querySelector('table').classList.toggle('h-'+g,!GON[g]);return;}
  if((x=c('[data-zoom]'))){const z=+x.dataset.zoom;CS.z=z?Math.max(70,Math.min(140,CS.z+z)):100;$('zv').textContent=CS.z+'%';$('cwrap').querySelector('table').style.setProperty('--tz',CS.z/100);return posTabela();}
  if((x=c('[data-set]'))){const [k,v]=x.dataset.set.split(':');if(k==='cm'){CM=v;return renderResultado();}if(k==='cmt'){CMT=CMT?0:1;return renderResultado();}if(k==='inf'){LF.inf=LF.inf?0:1;x.classList.toggle('on',!!LF.inf);TS.ltab&&(TS.ltab.p=0);return renderLivroTab();}
   CS[k]=v==='!'?(CS[k]?0:1):v;renderBarra();return renderTabela();}
  if((x=c('[data-act]'))){const a=x.dataset.act;if(a==='fechar')return fechar();if(a==='database')return escolherData(null);if(a==='restaurar'){for(const k of Object.keys(EDIT))delete EDIT[k];recalcular();return atualizar();}
   if(a==='abrirtab'){const k=DR.t+':'+DR.id;fechar();ASEL=k;delete TS.tab_l;SUJO.add('ativo');return mostrar('ativo');}
   if(a==='xlLivro')return baixarBlob('livro_altitude_'+D.meta.base+'.xlsx',buildXlsx([livroSheet(filtrarLivro(),'Livro de fluxos')]));}
  if((x=c('[data-nav]'))){const o=ordem(),i=o.indexOf(DR.id)+ +x.dataset.nav;if(o[i])abrir('a',o[i]);return;}
  if((x=c('[data-anav]'))){const o=ordem(),i=ASEL[0]==='a'?o.indexOf(ASEL.slice(2))+ +x.dataset.anav:0;if(o[i])selAtivo('a:'+o[i]);return;}
  if((x=c('[data-pg]'))){const id=x.closest('[id]').id,st=TS[id];st.p=Math.max(0,st.p+ +x.dataset.pg);return refaz(id);}
  if((x=c('th[data-sk]'))){const k=x.dataset.sk;if(CS.sk===k){if(CS.sd===1)CS.sd=-1;else{CS.sk=null;CS.sd=1;}}else{CS.sk=k;CS.sd=1;}return renderTabela();}
  if((x=c('th[data-ti]'))){const id=x.closest('table').dataset.tab,st=TS[id],i=+x.dataset.ti;if(st.k===i)st.d=-st.d;else{st.k=i;st.d=1;}st.p=0;return refaz(id);}
  if((x=c('tr[data-ra]'))){const id=x.dataset.ra;if(e.detail===0)return irAtivo(id);if(e.detail>1||String(getSelection()).trim()||Math.abs(e.clientX-CK[0])>4||Math.abs(e.clientY-CK[1])>4||Date.now()-CK[2]>350)return;
   clearTimeout(CK[3]);CK[3]=setTimeout(()=>{if(!String(getSelection()).trim())irAtivo(id);},280);return;}
  if((x=c('tr[data-tg]'))){const k=x.dataset.tg;if(k==='__caixa')caixaAberto=!caixaAberto;else fechadas.has(k)?fechadas.delete(k):fechadas.add(k);return renderTabela();}
  if(t.id==='dim')fechar();
 });
 document.addEventListener('mousedown',e=>{CK[0]=e.clientX;CK[1]=e.clientY;CK[2]=Date.now();clearTimeout(CK[3]);const x=e.target.closest&&e.target.closest('[data-cbi]');if(x){e.preventDefault();selAtivo(CBV[+x.dataset.cbi].k);}});   /* clique na linha: so um clique limpo (sem selecao, arrasto ou duplo clique) abre a ficha */
 document.addEventListener('dblclick',()=>clearTimeout(CK[3]));
 addEventListener('resize',()=>{clearTimeout(CK[4]);CK[4]=setTimeout(posTabela,80);});
 document.addEventListener('change',e=>{const t=e.target;if(t.id==='cdata')return escolherData(t.value||null);if(t.dataset.pgs){const id=t.closest('[id]').id,st=TS[id];st.n=+t.value;st.p=0;refaz(id);}
  else if(t.dataset.lf&&t.tagName==='SELECT'||t.type==='date'){LF[t.dataset.lf]=t.value;TS.ltab&&(TS.ltab.p=0);renderLivroTab();}});
 document.addEventListener('input',e=>{const t=e.target;
  if(t.id==='cq'){CS.q=t.value;renderTabela();}
  else if(t.dataset.lf==='q'){LF.q=t.value;TS.ltab&&(TS.ltab.p=0);renderLivroTab();}
  else if(t.id==='cb'){CBK=0;cbDesenha(t.value);}
  else if(t.id==='q'){QS=buscar(t.value);QK=0;qDesenha();}});
 document.addEventListener('focusin',e=>{const t=e.target;if(t.classList.contains('ed'))t.select();else if(t.id==='cb'){t.select();CBK=Math.max(0,opcoes().findIndex(x=>x.k===ASEL));cbDesenha('');}});
 document.addEventListener('focusout',e=>{const t=e.target;
  if(t.id==='cb'){$('cbl').classList.remove('on');t.value=rotulo(ASEL);return;}
  if(!t.classList||!t.classList.contains('ed')||t.value.trim()===t.dataset.o.trim())return;
  const res=confirmarTaxa(t.dataset.id,t.dataset.k,t.value);
  if(res==='invalido'){t.value=t.dataset.o;t.classList.add('inv');setTimeout(()=>t.classList.remove('inv'),1400);return;}
  if(!res){t.value=t.dataset.o;return;}
  const rt=e.relatedTarget,nx=rt&&rt.classList&&rt.classList.contains('ed')?[rt.dataset.id,rt.dataset.k,rt.closest('#drw')?'#drw':rt.closest('#t_ativo')?'#t_ativo':'#ctab']:null;
  atualizar();
  if(nx){const n=[...document.querySelectorAll(nx[2]+' input.ed')].find(i=>i.dataset.id===nx[0]&&i.dataset.k===nx[1]);if(n)n.focus();}});
 document.addEventListener('keydown',e=>{const t=e.target;
  if(t.classList&&t.classList.contains('ed')){if(e.key==='Enter'){e.preventDefault();t.blur();}else if(e.key==='Escape'){t.value=t.dataset.o;t.blur();}return;}
  if(t.id==='cb'){if(e.key==='ArrowDown'||e.key==='ArrowUp'){e.preventDefault();CBK=Math.max(0,Math.min(CBV.length-1,CBK+(e.key==='ArrowDown'?1:-1)));[...$('cbl').children].forEach((d,i)=>d.classList.toggle('sel',i===CBK));const s=$('cbl').children[CBK];if(s)s.scrollIntoView({block:'nearest'});}
   else if(e.key==='Enter'){e.preventDefault();if(CBV[CBK])selAtivo(CBV[CBK].k);}else if(e.key==='Escape')t.blur();return;}
  if(t.id==='q'){if(e.key==='ArrowDown'||e.key==='ArrowUp'){e.preventDefault();QK=Math.max(0,Math.min(QS.length-1,QK+(e.key==='ArrowDown'?1:-1)));qDesenha();}
   else if(e.key==='Enter'&&QS[QK])qAbre(QS[QK]);else if(e.key==='Escape'){$('qres').classList.remove('on');t.blur();}return;}
  if(/INPUT|SELECT|TEXTAREA/.test(t.tagName))return;
  if(e.key==='Escape'&&DR)return fechar();
  if(e.key==='/'||(e.key==='k'&&(e.ctrlKey||e.metaKey))){e.preventDefault();$('q').focus();return;}
  if(DR&&DR.t==='a'&&(e.key==='ArrowLeft'||e.key==='ArrowRight')){const o=ordem(),i=o.indexOf(DR.id)+(e.key==='ArrowRight'?1:-1);if(o[i])abrir('a',o[i]);}});
 const m=/^#([acg])=(.+)$/.exec(location.hash);if(m)abrir(m[1],decodeURIComponent(m[2]));
}
recalcular();
if(UI)iniciar();
</script></body></html>
'''


def verificar_colunas(html: str) -> None:
    """Falha alto se a tabela da carteira (HTML) ou a aba Carteira do Excel perderem uma coluna obrigatoria."""
    colunas_html = set(re.findall(r"\{k:'[A-Za-z_]+',t:'([^']+)'", html))
    colunas_xlsx = set(re.findall(r"\{h:'([^']+)'", html[html.index('const CART_COLS'):html.index('function cartSheet')]))
    faltam_html = [c for c in COLUNAS_OBRIGATORIAS if c not in colunas_html]
    faltam_xlsx = [c for c in COLUNAS_OBRIGATORIAS if c not in colunas_xlsx]
    if faltam_html or faltam_xlsx:
        raise ValueError(f'Colunas obrigatorias ausentes. HTML: {faltam_html} | Excel: {faltam_xlsx}')
    LOG.info('OK | Colunas obrigatorias presentes no HTML e no Excel (%s)', len(COLUNAS_OBRIGATORIAS))


def salvar_html(m: dict, destino: Path, meta: dict) -> None:
    html = HTML
    verificar_colunas(html)
    payload = json.dumps(montar_payload(m, meta), ensure_ascii=False, allow_nan=False, separators=(',', ':')).replace('<', '\\u003c')
    tmp = destino.with_suffix('.tmp')
    tmp.write_text(html.replace('__DADOS__', payload), encoding='utf-8')
    tmp.replace(destino)


# ======================================================================================
# 13. SAIDAS DE AUDITORIA E EXECUCAO
# ======================================================================================
def exportar_auditoria(m: dict, run: Path) -> None:
    car = m['carteira']
    csv = lambda df, nome, **kw: df.to_csv(run / nome, index=False, sep=';', encoding='utf-8-sig', **kw)   # noqa: E731
    cols = ['id', 'classe', 'veiculo', 'grupo', 'emissor', 'indexador', 'indexador_alvo', 'retorno_alvo', 'fonte_retorno_alvo', 'indexador_carrego', 'carrego', 'fonte_carrego',
            'taxa_emissao', 'fonte_emissao', 'entrada', 'dias_posicao', 'primeiro_fluxo', 'desembolso', 'aporte_primario', 'compra_secundario', 'iof',
            'vendas', 'amortizacao', 'juros', 'retornado', 'fluxo_liquido', 'mtm', 'curva', 'base_curva', 'efeito_mtm',
            'resultado', 'tir', 'tir_curva', 'tir_cdi', 'spread', 'spread_curva', 'dpi', 'tvpi', 'pct_pl', 'dias', 'curto',
            'n_raizes', 'rating', 'rating_data', 'duration_anos', 'duration_data', 'mtm_fonte', 'mtm_data']
    csv(pd.DataFrame(car['linhas'], columns=cols), 'carteira.csv', decimal=',')
    cx = car['caixa_ativo']
    csv(pd.DataFrame([{k: v for k, v in cx.items() if k != 'componentes'}] + cx['componentes']), 'caixa.csv', decimal=',')
    csv(pd.DataFrame([dict(linha='TOTAL', **car['total_pl']), dict(linha='ATIVOS + CAIXA', **car['total']), dict(linha='SALDOS', **car['saldos'])]),
        'total_saldos.csv', decimal=',')
    csv(m['livro'], 'livro.csv', decimal=',')
    csv(pd.DataFrame(m['ponte']), 'ponte.csv', decimal=',')
    csv(pd.DataFrame(m['checagens']), 'checagens.csv', decimal=',')
    csv(pd.DataFrame(m['alertas']), 'alertas.csv')
    det = [dict(id=r['id'], **d) for r in car['linhas'] for d in r['curva_detalhe']]
    if det:
        csv(pd.DataFrame(det), 'curva_detalhe.csv', decimal=',')


def conferir_planilha(m: dict, caminho: Path) -> list[str]:
    """Compara linhas, totais e ponte com os valores salvos na aba 'carteira' (R$ conforme Div)."""
    import openpyxl
    ws = openpyxl.load_workbook(caminho, data_only=True)['carteira']
    div = float(ws['D4'].value or 1_000_000)
    mapa = {'K': 'aporte_primario', 'L': 'compra_secundario', 'M': 'desembolso', 'N': 'iof', 'O': 'vendas', 'P': 'amortizacao',
            'Q': 'juros', 'R': 'retornado', 'S': 'fluxo_liquido', 'T': 'mtm', 'X': 'resultado', 'Y': 'tir', 'Z': 'tir_cdi', 'AA': 'spread',
            'AB': 'dpi', 'AD': 'pct_pl', 'AC': 'tvpi'}
    if m['base_tir'] != 365:                # a planilha usa XIRR (365 dias corridos)
        for col in ('Y', 'Z', 'AA'):
            mapa.pop(col)
    dinheiro = {'aporte_primario', 'compra_secundario', 'desembolso', 'iof', 'vendas', 'amortizacao', 'juros', 'retornado', 'fluxo_liquido', 'mtm', 'resultado'}
    difs: list[str] = []
    vazio = lambda x: x is None or (isinstance(x, float) and np.isnan(x))                       # noqa: E731

    def cmp(rot, ev, mv, tol):
        if ev in (None, '—', 'sem dado'):
            if not vazio(mv):
                difs.append(f'{rot}: planilha vazia, script {mv}')
        elif vazio(mv):
            difs.append(f'{rot}: planilha {ev}, script vazio')
        elif abs(float(ev) - float(mv)) > tol * max(1.0, abs(float(ev))):
            difs.append(f'{rot}: planilha {float(ev):.8g}, script {float(mv):.8g}')

    mine, vistos = {r['id']: r for r in m['carteira']['linhas']}, set()
    for lin in range(10, 34):
        tk = ws[f'F{lin}'].value
        if not tk:
            continue
        vistos.add(tk)
        if tk not in mine:
            difs.append(f'{tk}: linha da planilha ausente no script')
            continue
        for col, k in mapa.items():
            mv = mine[tk][k]
            cmp(f'{tk} {k}', ws[f'{col}{lin}'].value, mv / div if k in dinheiro and mv is not None else mv, 1e-5 if k in ('tir', 'tir_cdi', 'spread') else 1e-6)
        for col, k in (('B', 'classe'), ('C', 'veiculo'), ('D', 'grupo'), ('G', 'indexador')):
            ev = ws[f'{col}{lin}'].value
            if not (k == 'grupo' and ev in (None, '—')) and str(ev) != str(mine[tk][k]):
                difs.append(f'{tk} {k}: planilha {ev!r}, script {mine[tk][k]!r}')
    difs += [f'{tk}: linha do script ausente na planilha' for tk in sorted(set(mine) - vistos)]
    sa = m['carteira']['subtotais']['ativos']
    cmp('Total ativos MTM', ws['T34'].value, sa['mtm'] / div, 1e-6)
    cmp('Total ativos Resultado', ws['X34'].value, sa['resultado'] / div, 1e-6)
    if m['base_tir'] == 365:
        cmp('Total ativos TIR', ws['Y34'].value, sa['tir'], 1e-5)
    for k, lin in enumerate(range(47, 57), start=1):      # ponte: so os itens de despesas/caixa/FIDC
        cmp(f'Ponte linha {lin}', ws[f'C{lin}'].value, m['ponte'][k]['valor'] / div, 1e-6)
    return difs


def proveniencia(opt, cache: CacheDados | None, m: dict) -> dict:
    """Rodape de proveniencia: modo, carga mais antiga do cache, linhas do cache x SQL e um hash do livro."""
    modo = 'snapshot' if opt.raw_dir else 'planilha' if opt.xlsx else opt.cache
    cargas = [v['carregado_em'] for v in (cache.man.values() if cache and cache.ativo else []) if isinstance(v, dict) and v.get('carregado_em')]
    antiga = min(cargas) if cargas else None
    return dict(modo=modo, carga_mais_antiga=antiga[:16].replace('T', ' ') if antiga else None,
                idade_dias=(datetime.now() - datetime.fromisoformat(antiga)).days if antiga else None,
                linhas_cache=sum(r['cache'] for r in cache.resumo) if cache else None, linhas_sql=sum(r['sql'] for r in cache.resumo) if cache else None,
                livro_hash=_hash(m['livro'].to_csv(index=False)))


def args_cli():
    p = argparse.ArgumentParser(description='Carteira do Altitude FIM com o FIDC Altitude PM explodido.')
    p.add_argument('--ate', '--data', dest='ate', type=date.fromisoformat,
                   help='Data base AAAA-MM-DD (--data e --ate sao a mesma opcao): a ultima posicao valida ate ela. Padrao: D-1.')
    p.add_argument('--sem-historico', action='store_true', help='Nao calcula a Carteira das outras datas (o seletor de data some).')
    p.add_argument('--xlsx', type=Path, help='Usa os extratos das abas do altitude.xlsx em vez de SQL.')
    p.add_argument('--raw-dir', type=Path, help='Reprocessa um snapshot salvo (sem SQL).')
    p.add_argument('--out-dir', type=Path, default=PASTA)
    p.add_argument('--capital-comprometido', type=float, default=CAPITAL_COMPROMETIDO, help='Capital comprometido (R$) da coluna Desembolso / compromisso.')
    p.add_argument('--atributos', type=Path, default=ARQUIVO_ATRIBUTOS, help='xlsx curado com ticker, grupo economico e emissor.')
    p.add_argument('--base-tir', type=int, choices=(252, 365), default=BASE_TIR, help='TIR em 252 dias uteis (padrao) ou 365 dias corridos (XIRR do Excel).')
    p.add_argument('--cache', choices=('auto', 'so', 'recarregar', 'off'), default='auto',
                   help='auto (padrao: reaproveita e consulta so a janela final), so (sem SQL), recarregar (refaz tudo), off.')
    p.add_argument('--cache-dir', type=Path, default=None, help='Pasta do cache (padrao: CARTEIRA_CACHE_DIR, CE_DADOS_DIR/cache_carteira_altitude ou PASTA/cache).')
    p.add_argument('--janela', type=int, default=CACHE_JANELA_DIAS, help='Dias finais recarregados do SQL a cada execucao (padrao %(default)s).')
    p.add_argument('--verificar-cache', action='store_true', help='Confere (contagem e soma) o trecho antigo do cache com uma consulta agregada no SQL.')
    p.add_argument('--sql-paralelo', type=int, default=1, choices=range(1, 6), metavar='1-5',
                   help='Consultas simultaneas por onda (padrao 1; use 5 so se o try_retry abrir uma conexao por chamada).')
    p.add_argument('--sem-inferidos', action='store_true', help='Desliga o ajuste inferido de quebra de caixa (R9).')
    p.add_argument('--conferir', type=Path, help='Compara o resultado com os valores salvos na aba carteira do altitude.xlsx.')
    p.add_argument('--abrir', action='store_true', help='Abre o HTML no navegador.')
    return p.parse_args()


def main() -> None:
    opt = args_cli()
    hoje = date.today()
    run = opt.out_dir / 'execucoes' / datetime.now().strftime('%Y%m%d_%H%M%S_%f')
    run.mkdir(parents=True, exist_ok=False)
    fh = logging.FileHandler(run / 'execucao.log', encoding='utf-8')
    fh.setFormatter(logging.Formatter('%(asctime)s %(levelname)s | %(message)s'))
    LOG.addHandler(fh)
    ate, cache = opt.ate, None
    if opt.raw_dir:
        fonte, dados = f'snapshot {opt.raw_dir}', ler_snapshot(opt.raw_dir)
    elif opt.xlsx:
        fonte, dados = f'planilha {opt.xlsx.name}', carregar_xlsx(opt.xlsx)
        (run / 'raw').mkdir()
        for n, df in dados.items():
            if isinstance(df, pd.DataFrame) and len(df):
                _csv_gz(df, run / 'raw' / f'{n}.csv.gz')
    else:
        ate = ate or (hoje - timedelta(days=1))
        if ate < date.fromisoformat(INICIO) or ate >= hoje:
            raise ValueError('--ate deve estar entre o inicio do fundo e ontem')
        cache = CacheDados(pasta_cache(opt.cache_dir), opt.cache, opt.janela, CACHE_COMPLETO_DIAS, CACHE_TTL_HORAS, opt.verificar_cache)
        fonte = f'SQL {BANCO} (somente leitura; cache {opt.cache})' if opt.cache != 'so' else f'cache em disco ({cache.pasta})'
        raw = run / 'raw'
        raw.mkdir()
        t_sql = time.time()
        dados = sql_snapshots(raw, ate, cache, opt.sql_paralelo)
        (raw / 'manifesto.json').write_text(json.dumps({'fundo': FUNDO, 'banco': BANCO, 'inicio': INICIO, 'ate': str(ate), 'cache': opt.cache,
                                                        'pasta_cache': str(cache.pasta) if cache.ativo else None, 'cache_resumo': cache.resumo},
                                                       indent=2, ensure_ascii=False), encoding='utf-8')
        LOG.info('OK | dados brutos prontos em %.1fs', time.time() - t_sql)
    extra = carregar_atributos_xlsx(opt.atributos) if opt.atributos else None
    m = construir(dados, ate, inferidos=not opt.sem_inferidos, ate_explicito=opt.ate is not None, atributos_extra=extra, base_tir=opt.base_tir,
                  historico=not opt.sem_historico)
    if not (opt.raw_dir or opt.xlsx or opt.cache == 'so'):
        try:
            m['cotista']['cota_fechada'] = tir_cota_fechada(m['base'])
            if not m['cotista']['cota_fechada']:
                LOG.warning('TIR LIQUIDA | sem dados para %s ate %s', FUNDO, m['base'])
        except Exception:                                                   # noqa: BLE001
            LOG.exception('TIR LIQUIDA | calculate_irr falhou; card fica em branco')
    meta = dict(fundo=FUNDO, base=m['base'], gerado=datetime.now().strftime('%d/%m/%Y %H:%M'), fonte=fonte, share=m['share'],
                inferidos=not opt.sem_inferidos, capital=opt.capital_comprometido, dec=dict(pct=DEC_PCT_HTML),
                base_tir=m['base_tir'], tir_rotulo=m['tempo_rotulo'], cache=proveniencia(opt, cache, m))
    html = run / 'carteira_altitude.html'
    salvar_html(m, html, meta)
    exportar_auditoria(m, run)
    ultimo = opt.out_dir / 'carteira_altitude.html'
    ultimo.write_bytes(html.read_bytes())
    falhas = [c['nome'] for c in m['checagens'] if not c['ok']]
    LOG.info('OK | base %s | linhas %s | livro %s | PL %.2f | resultado carteira %.2f', f"{m['base']:%Y-%m-%d}",
             len(m['carteira']['linhas']), len(m['livro']), m['carteira']['pl'], m['carteira']['total']['resultado'])
    LOG.info('OK | checagens: %s/%s ok', len(m['checagens']) - len(falhas), len(m['checagens']))
    for f in falhas:
        LOG.error('CHECAGEM | %s', f)
    if any(re.search(r'caixa|ponte|PL |Explos|boletas', f, re.I) for f in falhas) and not (opt.raw_dir or opt.xlsx) and opt.cache in ('auto', 'so'):
        LOG.warning('CACHE | ha checagens falhando; se a causa puder ser dado antigo do cache (lancamento retroativo), rode com --cache recarregar')
    for a in m['alertas']:
        if a['nivel'] != 'info':
            LOG.warning('%s | %s | %s', a['nivel'].upper(), a['titulo'], a['texto'])
    if opt.conferir:
        difs = conferir_planilha(m, opt.conferir)
        if m['base_tir'] != 365:
            LOG.info('CONFERENCIA | TIR, TIR CDI e spread da planilha sao XIRR 365: nao comparados em base %s (use --base-tir 365)', m['base_tir'])
        (run / 'conferencia_planilha.txt').write_text('\n'.join(difs) or 'sem divergencias', encoding='utf-8')
        LOG.info('CONFERENCIA | %s divergencia(s) em relacao a %s', len(difs), opt.conferir.name)
        for d in difs[:30]:
            LOG.warning('CONFERENCIA | %s', d)
    LOG.info('OK | HTML: %s', ultimo.resolve())
    LOG.info('OK | Auditoria: %s', run.resolve())
    if opt.abrir:
        webbrowser.open(ultimo.resolve().as_uri())


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(levelname)s | %(message)s', stream=sys.stdout)
    try:
        main()
    except Exception:
        LOG.exception('Falha na geracao; ver a etapa acima e os arquivos brutos ja salvos')
        sys.exit(1)
