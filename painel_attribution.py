"""
Painel de attribution: parte de DADOS (tudo menos o HTML/JS). build(base) -> dict `dados`; main() escreve o HTML único
(página HTML/JS na constante HTML, no fim do arquivo).
  • Posição ajustada por termos (trades com operação <= D < liquidação que ainda não estão na explodida).
  • Holders dinâmicos (VW_FUNDOS_POSICAO_EXPLODIDA_DOWN_COTAS), attribution, trades, TIR de debêntures, posição.
Cache: <CE_DADOS_DIR>/attribution/cache/v5/<consulta>/<AAAA-MM>.parquet (um arquivo por mês; os dias já baixados ficam
no próprio arquivo). Os últimos CACHE_DIAS dias úteis voltam ao SQL a cada execução.
Uso:  python painel_attribution.py [AAAA-MM-DD] [--limpar-cache] [--atualizar-cadastro] [--recarregar-tir]
      python painel_attribution.py --converter-cache    (uma vez: cache antigo .pkl/.csv.gz -> v5, sem SQL; o antigo fica)
"""
import base64
import gzip
import hashlib
import json
import math
import os
import re
import sys
import unicodedata
import webbrowser
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from pathlib import Path
from time import perf_counter, sleep

import numpy as np
import pandas as pd
from sql_func import try_retry


def publicar(origem, nome):
    """Copia o HTML para DASHBOARD_PUBLISH_DIR de forma atômica."""
    destino = Path(os.environ["DASHBOARD_PUBLISH_DIR"]) / nome
    destino.parent.mkdir(parents=True, exist_ok=True)
    tmp = destino.with_name(f".{nome}.{os.getpid()}.tmp")
    try:
        tmp.write_bytes(Path(origem).read_bytes())
        os.replace(tmp, destino)
    finally:
        tmp.unlink(missing_ok=True)
    print(f"Dashboard published: {destino}", flush=True)


# ============================== CONFIG ==============================
FUNDOS = {
    'FICFI54347': 'Dual', 'FICFI58573': 'Dual Global', 'FICFI57848': 'Dual Prev',
    'FLEFIM59015': 'Dual Prev Dist', 'FICFI56462': 'Prev', 'ITADFIM57826': 'Prev BB',
    'FICFI54079': 'Precision', 'FUJIFI59181': 'Fuji', 'GDRFMOPP_CCI': 'GD RF',
    'RPGD_MOPP_CCI': 'GD RF Flexprev', 'MPGD_MOPPHF_CCI': 'GD MM Flexprev',
    'MOPPHFGD_CCI': 'GD MM', 'ULMOPPHF_CCI': 'GD MM Ultra', 'OMNCREDIT_CCI': 'GD Omni'
}
# GD: (PL target em R$, taxa em % a.a.)  -> igual ao PARAM_GD do attribution.py
PARAM_GD = {
    'RPGD_MOPP_CCI':   (133_605_286.83, 0.9),
    'GDRFMOPP_CCI':    (166_394_713.17, 0.9),
    'MPGD_MOPPHF_CCI': (91_347_582.44, 1.5),
    'MOPPHFGD_CCI':    (96_080_385.42, 1.5),
    'ULMOPPHF_CCI':    (12_594_490.16, 2.0),
}
FATOR_LIQUIDO = 0.8                   # Spread CDI+ Líquido = (Spread CDI+ - taxa) * fator
MESES_HIST = 36                       # posições diárias
CACHE_DIAS = 7                        # dias ÚTEIS: dados mais antigos que isso não voltam ao SQL
DIAS_DETALHE = 63                     # ~3 meses de posição detalhada na aba Posição
PASTA = Path(__file__).resolve().parent
DADOS = Path(os.environ.get("CE_DADOS_DIR") or (PASTA / "Cache Scripts"))   # CE_DADOS_DIR: aponta os dados para outro disco (ex.: local)
SAIDA = Path(
    os.environ.get("CE_LOCAL_DIR")
    or (Path(os.environ.get("LOCALAPPDATA") or PASTA) / "codigos_max_CE")
) / "saida"
CACHE = DADOS / "attribution" / "cache"
TESTE = any(t in Path(__file__).stem.lower() for t in ("teste", "test"))   # arquivo de teste: mesmo cache (reaproveita), mas saída própria e sem publicar
from config_local import DB_PRINCIPAL
DATABASE_TRADES = DB_PRINCIPAL           # mesmo database do relatorio_trades.py
VIEW_ATIVOS = "VIEW_FUNDOS_DADOS_ATIVOS"
DATABASE_ATIVOS = None                # None = database padrão do try_retry
LIMITE_PARTICIPACAO = 1.05
LIMITES = {}                          # {cod_fundo: {"emissor_max": %PL, "setor_max": %PL, "rating_min": "A", "caixa_min": %PL}}; vazio = sem cor de limite
V5 = CACHE / "v5"
# ====================================================================
HEDGES = ["Hedge USD", "Hedge IPCA", "Hedge Pre", "Hedge Bonds"]
FORA = HEDGES + ["Outros"]
ORDEM = ["Cash", "LF", "LFSN", "LFSC", "DEB", "DEBIN", "Bonds", "CRA", "CR", "CRI", "NC", "FIDC"]
COLS_HEDGE = ["PnL Hedge IPCA", "PnL Hedge PRE", "PnL Hedge USD", "PnL Hedge Bonds", "PnL Hedgeado", "PnL %CDI"]
FILTRO_GD = """
AND (
    codigo_IAM_fundo NOT IN (
        'GDRFMOPP_CCI', 'RPGD_MOPP_CCI', 'MPGD_MOPPHF_CCI',
        'MOPPHFGD_CCI', 'ULMOPPHF_CCI'
    )
    OR date >= '2026-09-01'
)
"""
INTERNOS_SQL = """('ADFIM54217','DOLOMITAS2','ITAUTITLISSEN','ZERARF54582','VERTIOFF53940',
            'ITADFIM56470','VERFIM58509','FLEFIM59015','ITADFIM57826','ESP_MOPPGDULT',
            'MOGD_MOPPHF_CCI','FLEXPREVDI1928','FICFI57848','ESP_MOPPGD',
            'MOPPHFGD_CCI','ESP_OPPITUB','INITAUPIRIIMEZ','ITDOLOMITASUB',
            'ITFIM57865','ITDFIM57862','WEALTHMAS53004','PIRINEUIIIMEZ',
            'FICFI54079','FICFI54347','DOLOMITASSUB','FUJIFI59181',
            'ROGD_MOPP_CCI','ESP_GDFIMOPP','SUBDOLOMITAS2','RPGD_MOPP_CCI',
            'PIRINEUSIISUB','FICFI56462','FICFI58573','GDRFMOPP_CCI',
            'MPGD_MOPPHF_CCI','ULMOPPHF_CCI','INITAUPIRIISUB','ITDOLOMITSUB')"""

SQL_POSICAO = """
WITH base AS (
SELECT
    date,
    codigo_IAM_fundo,
    codigo_IAM_fundo_origem,
    codigo_IAM_ativo,
    CONCAT(CASE WHEN ticker_bolsa IS NULL OR ticker_bolsa = 'B' THEN codigo_IAM_ativo ELSE ticker_bolsa END, ' - ', vencimento) AS ticker_venc,
    CASE WHEN ticker_bolsa = 'B' THEN NULL ELSE ticker_bolsa END AS ticker_bolsa,
    ativo,
    tipo,
    CASE
      WHEN UPPER(codigo_IAM_ativo) = 'CAIXA_USD' THEN 'Bonds'
        WHEN ativo IN ('Future Cupom Cambial', 'Future FX', 'FX Spot', 'Option FX', 'FX Option') THEN 'Hedge USD'
        WHEN ativo = 'Bond Swap' THEN 'Hedge Bonds'
        WHEN ativo IN ('Bonds', 'Bond Collateral') THEN 'Bonds'
        WHEN ativo IN ('DEB', 'DEBIT') THEN 'DEB'
        WHEN ativo = 'Future CPI' THEN 'Hedge IPCA'
        WHEN ativo = 'Future Interest Rate' THEN 'Hedge Pre'
        WHEN ativo IN ('PL Cota Senior', 'PL Cota Mezanino', 'PL Cota Mesanino') THEN 'FIDC'
        WHEN ativo IN ('LFT', 'Overnight', 'Itaú Zeragem', 'Cash', 'Compromissada Longa', 'Compromissada_longa') THEN 'Cash'
        WHEN tipo = 'Despesa' OR codigo_IAM_ativo = 'CaixaCPROutros' OR ativo IN ('CPR Resgate') THEN 'Outros'
        WHEN ativo = 'Compromissada_gerencial' THEN 'Cash'
        WHEN codigo_IAM_ativo IN """ + INTERNOS_SQL + """
            THEN CASE WHEN moeda_ativo = 'USD' THEN 'Bonds' ELSE 'FIDC' END
        ELSE ativo
    END AS categoria,
    CASE WHEN tipo = 'Future' THEN NULL ELSE indexador END AS indexador,
    moeda_ativo,
    grupo_economico_iam,
    CASE WHEN ativo IN ('Compromissada_gerencial', 'Compromissada Longa', 'Compromissada_longa') THEN 'Compromissada' ELSE setor_iam END AS setor_iam,
    CASE WHEN ativo IN ('Compromissada_gerencial', 'Compromissada Longa', 'Compromissada_longa') THEN 'Compromissada' ELSE subsetor_iam END AS subsetor_iam,
    rating_itau,
    ISNULL(perc_nav, 0) AS perc_nav,
    total_nav_moeda_fundo,
    ISNULL(quantidade, 0) AS quantidade,
    taxa,
    spread_cdi,
    macaulay_duration,
    pnl_total_perc,
    perc_nav / NULLIF(perc_pl_explosao, 0) * pnl_cambio_explosao_perc AS pnl_cambio,
    benchmark_pnl_moeda_ativo_perc
FROM {view}
WHERE date BETWEEN '{ini}' AND '{fim}' AND codigo_IAM_fundo IN ({fundos})
  AND codigo_IAM_ativo NOT LIKE 'COTSE[_]%' AND codigo_IAM_ativo NOT LIKE 'COTMZ[_]%'
""" + FILTRO_GD + """
)
SELECT
    date,
    codigo_IAM_fundo,
    codigo_IAM_fundo_origem,
    codigo_IAM_ativo,
    COALESCE(MAX(CASE WHEN tipo <> 'CaixaCPR' THEN ticker_venc END), MAX(ticker_venc)) AS ticker_venc,
    MAX(ticker_bolsa) AS ticker_bolsa,
    COALESCE(MAX(CASE WHEN tipo <> 'CaixaCPR' THEN ativo END), MAX(ativo)) AS ativo,
    COALESCE(MAX(CASE WHEN tipo <> 'CaixaCPR' THEN tipo END), MAX(tipo)) AS tipo,
    COALESCE(MAX(CASE WHEN tipo <> 'CaixaCPR' THEN categoria END), MAX(categoria)) AS categoria,
    COALESCE(MAX(CASE WHEN tipo <> 'CaixaCPR' THEN indexador END), MAX(indexador)) AS indexador,
    COALESCE(MAX(CASE WHEN tipo <> 'CaixaCPR' THEN moeda_ativo END), MAX(moeda_ativo)) AS moeda_ativo,
    COALESCE(MAX(CASE WHEN tipo <> 'CaixaCPR' THEN grupo_economico_iam END), MAX(grupo_economico_iam)) AS grupo_economico_iam,
    COALESCE(MAX(CASE WHEN tipo <> 'CaixaCPR' THEN setor_iam END), MAX(setor_iam)) AS setor_iam,
    COALESCE(MAX(CASE WHEN tipo <> 'CaixaCPR' THEN subsetor_iam END), MAX(subsetor_iam)) AS subsetor_iam,
    MAX(rating_itau) AS rating_itau,
    SUM(perc_nav) AS perc_nav,
    SUM(total_nav_moeda_fundo) AS total_nav_moeda_fundo,
    SUM(quantidade) AS quantidade,
    SUM(CASE WHEN tipo <> 'CaixaCPR' THEN taxa * perc_nav END)
        / NULLIF(SUM(CASE WHEN tipo <> 'CaixaCPR' AND taxa IS NOT NULL THEN perc_nav END), 0) AS taxa,
    SUM(CASE WHEN tipo <> 'CaixaCPR' THEN spread_cdi * perc_nav END)
        / NULLIF(SUM(CASE WHEN tipo <> 'CaixaCPR' AND spread_cdi IS NOT NULL THEN perc_nav END), 0) AS spread_cdi,
    SUM(CASE WHEN tipo <> 'CaixaCPR' THEN macaulay_duration * perc_nav END)
        / NULLIF(SUM(CASE WHEN tipo <> 'CaixaCPR' AND macaulay_duration IS NOT NULL THEN perc_nav END), 0) AS macaulay_duration,
    SUM(ISNULL(pnl_total_perc, 0)) AS pnl_total_perc,
    SUM(ISNULL(pnl_cambio, 0)) AS pnl_cambio,
    SUM(ISNULL(benchmark_pnl_moeda_ativo_perc, 0)) AS benchmark_pnl_moeda_ativo_perc
FROM base
GROUP BY date, codigo_IAM_fundo, codigo_IAM_fundo_origem, codigo_IAM_ativo
"""
COLS_POS = ["date", "codigo_IAM_fundo", "codigo_IAM_fundo_origem", "codigo_IAM_ativo", "ticker_venc", "ticker_bolsa",
            "ativo", "tipo", "categoria", "indexador", "moeda_ativo", "grupo_economico_iam", "setor_iam", "subsetor_iam",
            "rating_itau", "perc_nav", "total_nav_moeda_fundo", "quantidade", "taxa", "spread_cdi", "macaulay_duration",
            "pnl_total_perc", "pnl_cambio", "benchmark_pnl_moeda_ativo_perc"]
NUM_POS = ["perc_nav", "total_nav_moeda_fundo", "quantidade", "taxa", "spread_cdi", "macaulay_duration",
           "pnl_total_perc", "pnl_cambio", "benchmark_pnl_moeda_ativo_perc"]

SQL_PEND = """
SELECT date_operacao, date_liquidacao, codigo_IAM_fundo AS holder, codigo_IAM_ativo,
       tipo AS cv, exec_qt, exec_financeiro, perc_pl, ativo, moeda_ativo
FROM VIEW_FUNDOS_OPERACOES
WHERE date_operacao BETWEEN '{ini}' AND '{fim}'
  AND date_liquidacao > date_operacao
  AND date_liquidacao > '{ini_liq}'
  AND codigo_IAM_fundo IN ({fundos})
  AND tipo IN ('C', 'V')
  AND ISNULL(tipo_ativo, '') NOT IN ('Fund', 'Future')
  AND ISNULL(ativo, '') NOT IN ('LFT', 'Overnight', 'Itaú Zeragem', 'Cash', 'Compromissada',
                                'Compromissada Longa', 'Compromissada_longa', 'Compromissada_gerencial')
  AND codigo_IAM_ativo NOT LIKE 'COTSE[_]%' AND codigo_IAM_ativo NOT LIKE 'COTMZ[_]%'
"""
H_POS = hashlib.sha256(SQL_POSICAO.encode()).hexdigest()[:8]   # SQL mudou -> cache de posições novo
H_POS_V4 = "13f2195e"                                            # SQL do cache antigo pos_v4_mensal (--converter-cache)


def limite_cache(fim):
    """Último dia que ainda fica no cache: 7 dias ÚTEIS antes de `fim`. Dias depois dele voltam ao SQL."""
    fim = pd.Timestamp(fim).normalize()
    return pd.Timestamp(np.busday_offset(fim.date(), -CACHE_DIAS, roll="backward"))


def log(m):
    print(m, flush=True)


def _fmt_t(s):
    s = max(0, int(round(float(s))))
    if s < 60:
        return f"{s}s"
    if s < 3600:
        return f"{s // 60}m{s % 60:02d}s"
    return f"{s // 3600}h{(s % 3600) // 60:02d}m"


class Prog:
    """Progresso de um laço: no máximo ~11 linhas, com o tempo decorrido e a estimativa do que falta."""

    def __init__(self, nome, total, oque="consulta(s) ao SQL"):
        self.nome, self.total, self.i, self.t0 = nome, int(total), 0, perf_counter()
        self.cada = max(1, math.ceil(self.total / 10)) if self.total else 1
        if self.total:
            log(f"   {nome}: {self.total} {oque}")

    def ok(self, msg=""):
        self.i += 1
        if self.total and (self.i == 1 or self.i == self.total or self.i % self.cada == 0):
            dec = perf_counter() - self.t0
            falta = dec / self.i * (self.total - self.i)
            log(f"   {self.nome}: {self.i}/{self.total} ({self.i / self.total:.0%}) · {_fmt_t(dec)}"
                + (f" · faltam ~{_fmt_t(falta)}" if self.i < self.total else " · ok") + (f" · {msg}" if msg else ""))


class Etapas:
    """[k/n] etapa, quanto levou, total e quanto falta (pela última execução)."""
    NOMES = ["CDI e lista de fundos", "Posições (explodida)", "Cadastro de ativos", "Termos", "Cotas oficiais", "Trades",
             "Ativos por fundo", "TIR de debêntures", "Explorador de trades", "Marcação ANBIMA e eventos", "HTML"]

    def __init__(self):
        self.k, self.t0, self.dur, self.arq = 0, perf_counter(), {}, CACHE / "tempos_execucao.json"
        try:
            self.ant = json.loads(self.arq.read_text(encoding="utf-8"))
        except Exception:
            self.ant = {}

    def inicio(self, nome):
        self.k, self.atual, self.ti = self.k + 1, nome, perf_counter()
        a = self.ant.get(nome)
        log(f"\n[{self.k}/{len(self.NOMES)}] {nome}" + (f"  (última execução: {_fmt_t(a)})" if a else ""))

    def fim(self, msg=""):
        self.dur[self.atual] = d = perf_counter() - self.ti
        falta = sum(self.ant.get(n, 0) for n in self.NOMES[self.k:])
        log(f"   ✓ {self.atual}: {_fmt_t(d)}" + (f" · {msg}" if msg else "") + f" · total {_fmt_t(perf_counter() - self.t0)}"
            + (f" · faltam ~{_fmt_t(falta)}" if falta else ""))
        try:
            self.arq.parent.mkdir(parents=True, exist_ok=True)
            self.arq.write_text(json.dumps({**self.ant, **self.dur}, indent=1, ensure_ascii=False), encoding="utf-8")
        except Exception:
            pass


def mascara_unicos(serie, fn):
    """= fn(serie.astype(str)) linha a linha (nulos = False), calculado só nos textos distintos."""
    k, u = pd.factorize(serie.to_numpy(dtype=object))
    return pd.Series(np.r_[np.asarray(fn(pd.Series(u, dtype=object).astype(str)), dtype=bool), False][k], index=serie.index)


def mapeia_unicos(serie, fn):
    """= serie.map(fn) (inclusive nos nulos), chamando fn uma vez por texto distinto."""
    a = serie.to_numpy(dtype=object)
    k, u = pd.factorize(a)
    m = np.empty(len(u) + 1, dtype=object)
    m[:-1] = [fn(v) for v in u]
    res = m[k]
    if (k < 0).any():
        res[k < 0] = [fn(v) for v in a[k < 0]]
    return pd.Series(res, index=serie.index)


def sql_data(d):
    return pd.Timestamp(d).strftime("%Y-%m-%d")


def lista(vals):
    return ", ".join("'" + str(v).replace("'", "''") + "'" for v in vals)


def sql(q, db=None):
    return try_retry(q) if db is None else try_retry(q, database=db)


def txt(v, padrao=""):
    if v is None or (isinstance(v, float) and not np.isfinite(v)):
        return padrao
    s = str(v).strip()
    return padrao if s in ("", "None", "nan", "NaN", "NULL", "NaT") else s


def cat_ativo(a):
    a = txt(a)
    if a.upper().replace(" ", "").replace("-", "").replace("_", "").startswith("NTNB"):
        return "Cash"
    if a in ("PL Cota Senior", "PL Cota Mezanino", "PL Cota Mesanino"):
        return "FIDC"
    if a in ("DEB", "DEBIT"):
        return "DEB"
    if a.upper() in ("BONDS", "BOND", "BOND COLLATERAL"):
        return "Bonds"
    return a or "Sem categoria"


def norm(s):
    """Chave de comparação: sem acento, sem pontuação, maiúscula ('Assaí' = 'ASSAI')."""
    s = unicodedata.normalize("NFKD", str(s or ""))
    return re.sub(r"[^A-Z0-9]", "", "".join(c for c in s if not unicodedata.combining(c)).upper())


def venc_de(tv):
    s = txt(tv)
    return s.rsplit(" - ", 1)[1] if " - " in s else ""


@lru_cache(maxsize=None)
def _venc_fmt(v):
    d = pd.to_datetime(v, errors="coerce")
    return d.strftime("%d/%m/%y") if pd.notna(d) else v


def rotulo(grupo, venc, cod="", tk="", ativo=""):
    """Nome exibido: grupo econômico + vencimento (collateral usa 'Collateral')."""
    vs = _venc_fmt(txt(venc)[:10])
    s = " ".join(txt(x).upper() for x in (cod, tk, ativo))
    base = "Collateral" if "COLLATERAL" in s else (txt(grupo) or txt(tk) or txt(cod))
    return f"{base} {vs}".strip()


# ----------------------------- cache: um arquivo por mês -----------------------------
_LIDOS = set()                     # (consulta, dia) já relidos do SQL nesta execução


def _troca(tmp, arq):
    """os.replace com novas tentativas: o OneDrive pode segurar o arquivo por alguns segundos."""
    for i in range(6):
        try:
            return os.replace(tmp, arq)
        except PermissionError:
            if i == 5:
                raise
            sleep(1.5)


def grava(df, arq):
    """parquet (zstd); pickle se alguma coluna de texto tiver outro tipo misturado (o parquet mudaria o valor)."""
    arq.parent.mkdir(parents=True, exist_ok=True)
    txt_ok = all(pd.api.types.infer_dtype(df[c], skipna=True) in ("string", "empty") for c in df.columns if df[c].dtype == object)
    for ext in ((".parquet", ".pkl") if txt_ok else (".pkl",)):
        tmp = arq.with_name(f"{arq.name}{ext}.{os.getpid()}.tmp")
        try:
            df.to_parquet(tmp, compression="zstd") if ext == ".parquet" else df.to_pickle(tmp)
        except (ImportError, ValueError, TypeError, ArithmeticError):
            tmp.unlink(missing_ok=True)
            continue
        _troca(tmp, arq.with_name(arq.name + ext))
        arq.with_name(arq.name + (".pkl" if ext == ".parquet" else ".parquet")).unlink(missing_ok=True)
        return


def le(arq):
    """DataFrame gravado por grava() (attrs inclusive) ou None (ausente/ilegível: volta ao SQL)."""
    for ext, f in ((".parquet", pd.read_parquet), (".pkl", pd.read_pickle)):
        a = arq.with_name(arq.name + ext)
        if a.exists():
            try:
                return f(a)
            except MemoryError:
                raise
            except Exception as e:
                log(f"   {a.parent.name}/{a.name}: ilegível ({type(e).__name__}); volta ao SQL")
    return None


def interna(df):
    """Linhas com o mesmo texto passam a apontar para UM objeto (o SQL devolve um objeto por linha: milhões de cópias)."""
    for c in df.columns[df.dtypes == object]:
        a = df[c].to_numpy(dtype=object).copy()
        k, u = pd.factorize(a)
        a[k >= 0] = np.asarray(u, dtype=object)[k[k >= 0]]
        df[c] = a
    return df


def mensal(nome, dias, col, buscar, rot=None):
    """Linhas dos `dias` pedidos (ordem de data; dentro do dia, a do SQL). Por mês: dias que faltam no arquivo e os
    posteriores a limite_cache voltam ao SQL numa consulta só (buscar(1º dia, último dia)); o resto vem do arquivo."""
    dias = pd.DatetimeIndex(dias).normalize()
    lim, pasta = limite_cache(dias.max()), V5 / nome
    meses = {}
    for d in dias:
        meses.setdefault(d.to_period("M"), []).append(d)
    cache, pend = {}, []
    with ThreadPoolExecutor(min(8, len(meses) or 1)) as ex:     # arquivos do mês lidos em paralelo (o parquet solta o GIL)
        lidos = dict(zip(meses, ex.map(lambda per: le(pasta / str(per)), meses)))
    for per, ds in meses.items():
        df = lidos[per]
        tem = set(pd.to_datetime(df.attrs.pop("dias", []))) if df is not None else set()
        cache[per] = (df, tem)
        falta = [d for d in ds if d not in tem or (d > lim and (nome, d) not in _LIDOS)]
        if falta:
            pend.append((per, falta))
    pg = Prog(rot or nome, len(pend)) if len(pend) > 1 else None
    for per, falta in pend:
        t0, (velho, tem) = perf_counter(), cache[per]
        novo = buscar(falta[0], falta[-1])
        if not isinstance(novo, pd.DataFrame) or col not in novo:
            raise RuntimeError(f"{nome}: consulta inválida; cache preservado")
        novo = interna(novo.copy())
        novo[col] = pd.to_datetime(novo[col], errors="raise").dt.normalize()
        refeitos = [d for d in meses[per] if falta[0] <= d <= falta[-1]]
        novo = novo[novo[col].isin(refeitos)]
        if velho is not None:
            velho = velho[~velho[col].isin(refeitos)]
            novo = pd.concat([velho, novo], ignore_index=True) if len(velho) and len(novo) else (novo if len(novo) else velho)
        novo = novo.iloc[np.argsort(novo[col].to_numpy(), kind="stable")].reset_index(drop=True)
        tem = tem | set(refeitos)
        novo.attrs = {"dias": sorted(d.strftime("%Y-%m-%d") for d in tem)}
        grava(novo, pasta / str(per))
        novo.attrs = {}
        cache[per] = (novo, tem)
        _LIDOS.update((nome, d) for d in refeitos)
        if pg:
            pg.ok(f"{per}: {len(novo):,} linhas")
        else:
            log(f"   {rot or nome}: SQL {sql_data(falta[0])} a {sql_data(falta[-1])} · {_fmt_t(perf_counter() - t0)}")
    partes, vazio = [], None
    for per, ds in meses.items():
        df = cache[per][0]
        if df is not None:
            vazio = df.iloc[:0]
            df = df[df[col].isin(ds)]
            if len(df):
                partes.append(df)
    return pd.concat(partes, ignore_index=True) if partes else (vazio if vazio is not None else pd.DataFrame(columns=[col]))


# ----------------------------- séries básicas -----------------------------
def carrega_cdi(ini, fim):
    q = lambda a, b: sql(f"SELECT date, pnl_perc FROM FUNDOS_DADOS_INDICES WHERE codigo_IAM_indice = 'CDI' "
                         f"AND date BETWEEN '{sql_data(a)}' AND '{sql_data(b)}'")
    return mensal("cdi", pd.date_range(ini, fim), "date", q).set_index("date")["pnl_perc"].astype(float).sort_index()


def carrega_cotas(fundos, ini, fim):
    fs = sorted(set(fundos))
    q = lambda a, b: sql(f"SELECT date, codigo_IAM_fundo, fundo_pnl_perc FROM VIEW_FUNDOS_COTAS_PL "
                         f"WHERE codigo_IAM_fundo IN ({lista(fs)}) AND tipo_dado = 'oficial' "
                         f"AND date BETWEEN '{sql_data(a)}' AND '{sql_data(b)}' " + FILTRO_GD)
    df = mensal(f"cotas_{hashlib.sha256('|'.join(fs).encode()).hexdigest()[:12]}", pd.date_range(ini, fim), "date", q)
    return df.assign(fundo_pnl_perc=df.fundo_pnl_perc.astype(float))


def carrega_ptax(ini, fim):
    def q(a, b):
        px = sql(f"SELECT date, preco_limpo FROM FUNDOS_DADOS_INDICES WHERE codigo_IAM_indice = 'BRL_PTAXV_1' "
                 f"AND date BETWEEN '{sql_data(a)}' AND '{sql_data(b)}'", DATABASE_TRADES)
        px.columns = px.columns.str.strip().str.lower()
        px["date"] = pd.to_datetime(px.date).dt.normalize()
        px["preco_limpo"] = pd.to_numeric(px.preco_limpo, errors="coerce")
        return px.dropna().sort_values("date").drop_duplicates("date")
    px = mensal("ptax", pd.date_range(pd.Timestamp(ini).normalize() - pd.Timedelta(days=15), fim), "date", q)
    px["date"] = pd.to_datetime(px.date).astype("datetime64[ns]")
    return px


def cotas_origem(ini, fim):
    """Participação de cada holder em cada fundo comercial por dia (holders dinâmicos e termos)."""
    def q(a, b):
        df = sql(f"SELECT date, codigo_IAM_fundo AS fundo, codigo_IAM_fundo_origem AS holder, "
                 f"SUM(perc_pl_explosao) AS part, SUM(total_moeda_fundo_explosao) AS pos_origem "
                 f"FROM VW_FUNDOS_POSICAO_EXPLODIDA_DOWN_COTAS WHERE codigo_IAM_fundo IN ({lista(FUNDOS)}) "
                 f"AND date BETWEEN '{sql_data(a)}' AND '{sql_data(b)}' GROUP BY date, codigo_IAM_fundo, codigo_IAM_fundo_origem",
                 DATABASE_TRADES)
        df.columns = df.columns.str.strip().str.lower()
        return df
    return mensal("cotas_origem", pd.date_range(ini, fim), "date", q, "holders")


def carrega_proventos(datas):
    """Provento unitário (juros + amortização) por (ativo, dia): só as linhas com pagamento."""
    q = lambda a, b: sql(f"SELECT [date] AS date, codigo_IAM_ativo AS cod, proventos AS pv FROM {VIEW_ATIVOS} "
                         f"WHERE proventos <> 0 AND [date] BETWEEN '{sql_data(a)}' AND '{sql_data(b)}'", DATABASE_ATIVOS)
    df = mensal("proventos", datas, "date", q)
    df = df.assign(cod=df.cod.map(txt), pv=pd.to_numeric(df.pv, errors="coerce"))
    return df.groupby(["cod", "date"]).pv.sum()


def carrega_anbima(datas):
    """Marcação ANBIMA (taxa indicativa, PU, % PU par) de todas as debêntures, por dia."""
    q = lambda a, b: deb_sql("SELECT data_referencia, codigo_ativo AS cod, taxa_indicativa AS taxa, pu, percent_pu_par AS pp "
                             "FROM tbhh3003_anbima_debenture_mercado_secundario "
                             f"WHERE data_referencia BETWEEN '{sql_data(a)}' AND '{sql_data(b)}'")
    df = mensal("anbima", datas, "data_referencia", q, "ANBIMA")
    return df.assign(cod=df.cod.map(txt).str.upper(), **{c: pd.to_numeric(df[c], errors="coerce") for c in ("taxa", "pu", "pp")})


def carrega_fluxo(base, dias=63):
    """Eventos (juros/amortização) dos próximos `dias` dias úteis na última data <= base: {cod: [[du, tipo, valor_unit]]}."""
    try:
        df = deb_sql("SELECT codigo_IAM_ativo AS cod, tipo_evento AS tipo, du, valor_futuro_fluxo AS vf "
                     "FROM FUNDOS_DADOS_ATIVOS_FIXED_INCOME_FLUXO WHERE date = (SELECT MAX(date) FROM FUNDOS_DADOS_ATIVOS_FIXED_INCOME_FLUXO "
                     f"WHERE date BETWEEN '{sql_data(pd.Timestamp(base) - pd.Timedelta(days=15))}' AND '{sql_data(base)}') "
                     f"AND tipo_evento <> 'AGRUP' AND du BETWEEN 1 AND {dias}")
    except Exception as e:
        log(f"   fluxo de eventos: falhou ({type(e).__name__}); 'Para agir' sem eventos futuros")
        return {}
    df[["du", "vf"]] = df[["du", "vf"]].apply(pd.to_numeric, errors="coerce")
    df = df.dropna(subset=["du"]).assign(cod=df.cod.map(txt).str.upper()).sort_values(["cod", "du"])
    return {c: [[int(r.du), txt(r.tipo), _f(r.vf)] for r in g.itertuples(index=False)] for c, g in df.groupby("cod")}


# ----------------------------- posições -----------------------------
def busca_posicoes(fundos, ini, fim):
    """Explodida: últimos 6M na _DOWN, o resto na _DOWN_HIST."""
    ini, fim = pd.Timestamp(ini), pd.Timestamp(fim)
    corte = pd.Timestamp.today().normalize() - pd.DateOffset(months=6)
    partes = []
    if ini < corte:
        partes.append(("VW_FUNDOS_POSICAO_EXPLODIDA_DOWN_HIST", ini, min(fim, corte - pd.Timedelta(days=1))))
    if fim >= corte:
        partes.append(("VW_FUNDOS_POSICAO_EXPLODIDA_DOWN", max(ini, corte), fim))
    dfs = [try_retry(SQL_POSICAO.format(view=v, ini=sql_data(a), fim=sql_data(b), fundos=lista(fundos)))
           for v, a, b in partes if a <= b]
    dfs = [d for d in dfs if d is not None and len(d)]
    df = pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame(columns=COLS_POS)
    df = df.reindex(columns=COLS_POS)
    df["date"] = pd.to_datetime(df.date)
    for c in NUM_POS:
        df[c] = pd.to_numeric(df[c], errors="coerce")
        if c not in ("spread_cdi", "macaulay_duration", "taxa"):
            df[c] = df[c].fillna(0.0)
    for c in COLS_POS:
        if c not in NUM_POS and c != "date":
            df[c] = df[c].astype(object).where(df[c].notna(), None)
    return df


def carrega_posicoes(fundos, datas):
    df = mensal(f"pos_{H_POS}", datas, "date", lambda a, b: busca_posicoes(fundos, a, b), "posições")
    df = df[df.codigo_IAM_fundo.isin(fundos) & ~mascara_unicos(df.codigo_IAM_ativo, lambda s: s.str.upper().str.match(r"COT(?:SE|MZ)_"))]
    df = df.reindex(columns=COLS_POS)
    df["date"] = pd.to_datetime(df.date)
    for c in NUM_POS:
        df[c] = pd.to_numeric(df[c], errors="coerce")
        if c not in ("spread_cdi", "macaulay_duration", "taxa"):
            df[c] = df[c].fillna(0.0)
    df.loc[df.macaulay_duration > 50 * 252, "macaulay_duration"] = 0.0          # duration > 50 anos = erro da fonte
    df.loc[mascara_unicos(df.categoria, lambda s: s.str.upper().str.replace(r"[\s_-]", "", regex=True).str.startswith("NTNB")), "categoria"] = "Cash"
    gkeys = ["codigo_IAM_fundo", "codigo_IAM_fundo_origem", "codigo_IAM_ativo"]
    df = df.sort_values(gkeys + ["date"], ignore_index=True)
    grupo = df.groupby(gkeys, dropna=False, sort=False).ngroup()
    cpr = df.tipo.eq("CaixaCPR")
    for col in ["tipo", "indexador", "categoria", "ativo", "ticker_venc", "ticker_bolsa", "moeda_ativo"]:
        ant = df[col].mask(cpr).groupby(grupo).ffill()           # metadados de CaixaCPR/vazios: último valor do mesmo ativo
        sel = (df[col].isna() | mascara_unicos(df[col], lambda s: s.str.strip().eq("")) | cpr) & ant.notna()
        df.loc[sel, col] = ant[sel]
    df.loc[mascara_unicos(df.codigo_IAM_ativo, lambda s: s.str.upper().eq("CAIXA_USD")), "categoria"] = "Bonds"
    df = calcula_hedge(df.sort_values(["date", "codigo_IAM_fundo"], ignore_index=True))
    df["termo"] = 0
    return df


def calcula_hedge(df):
    """PnL dos hedges distribuído pelas posições que eles cobrem (pelo perc_nav), igual ao attribution.py."""
    chave = df.groupby(["date", "codigo_IAM_fundo"], sort=False).ngroup()
    soma = lambda mask, col: df[col].where(mask, 0).groupby(chave).transform("sum")
    cat, nav, moeda = df.categoria, df.perc_nav, df.moeda_ativo
    ix = mapeia_unicos(df.indexador, lambda v: norm(v.replace("+", "MAIS")) if isinstance(v, str) else "")   # 'Pré', 'PRE ' = 'PRE'
    grupos = [
        ("PnL Hedge IPCA", "Hedge IPCA", (ix == "IPCAMAIS") & (moeda == "BRL")),
        ("PnL Hedge PRE", "Hedge Pre", (ix == "PRE") & (moeda == "BRL")),
        ("PnL Hedge USD", "Hedge USD", (moeda == "USD") & ~cat.isin(HEDGES)),
        ("PnL Hedge Bonds", "Hedge Bonds", cat == "Bonds"),
    ]
    orfao = pd.Series(False, index=df.index)          # hedge sem posição a cobrir no dia: o PnL fica na linha do hedge
    for col, hedge, m in grupos:
        m = m & ~cat.isin(HEDGES)
        s = soma(m, "perc_nav")
        df[col] = np.where(m & (s != 0), nav / s.replace(0, np.nan) * soma(cat == hedge, "pnl_total_perc"), 0)
        orfao |= (cat == hedge) & (s == 0)
    df["PnL Hedgeado"] = np.where(cat.isin(HEDGES), np.where(orfao, df.pnl_total_perc, 0),
                                  df.pnl_total_perc + df.pnl_cambio + df[[c for c, _, _ in grupos]].sum(axis=1))
    bench = df.benchmark_pnl_moeda_ativo_perc
    df["PnL %CDI"] = np.where(bench != 0, df["PnL Hedgeado"] / bench.replace(0, np.nan), 0)
    return df


def retorno_fundo(pos, cotas, cdi, datas):
    """Igual ao attribution.py: calculado nos dois últimos dias, cota oficial nos anteriores."""
    calc = pos.groupby(["codigo_IAM_fundo", "date"])["PnL Hedgeado"].sum().rename("pnl_calc")
    ofic = cotas.groupby(["codigo_IAM_fundo", "date"])["fundo_pnl_perc"].sum().rename("pnl_oficial")
    df = pd.concat([calc, ofic], axis=1).reset_index()
    df = df[df.date.isin(datas)]
    df["pnl_usado"] = np.where(df.date.isin(datas[-2:]), df["pnl_calc"], df["pnl_oficial"])
    return df


def pl_fundos(pos):
    t = pos.groupby(["date", "codigo_IAM_fundo"]).agg(f=("total_nav_moeda_fundo", "sum"), w=("perc_nav", "sum"))
    return (t.f / t.w.where(t.w.abs() > 1e-9)).rename("pl_fundo").reset_index()


# ----------------------------- VIEW_FUNDOS_DADOS_ATIVOS -----------------------------
COLS_CAD = ["date", "cod", "tk", "venc", "cat", "idx", "grupo", "setor", "sub", "sp", "tx", "du"]


def pick(df, *cands):
    for c in cands:
        if c in df.columns:
            return df[c]
    return pd.Series([None] * len(df), index=df.index, dtype=object)


def norm_ativos(df):
    if df is None or df.empty:
        return pd.DataFrame(columns=COLS_CAD)
    df = df.copy()
    df.columns = df.columns.str.strip().str.lower()
    out = pd.DataFrame({
        "date": pd.to_datetime(pick(df, "date", "data", "data_referencia"), errors="coerce").dt.normalize(),
        "cod": pick(df, "codigo_iam_ativo", "codigo_iam"),
        "tk": pick(df, "ticker_bolsa", "ticker"),
        "venc": pick(df, "vencimento", "data_vencimento"),
        "cat": pick(df, "ativo", "tipo_ativo", "categoria"),
        "idx": pick(df, "indexador"),
        "grupo": pick(df, "grupo_economico_iam", "grupo_economico"),
        "setor": pick(df, "setor_iam", "setor"),
        "sub": pick(df, "subsetor_iam", "subsetor"),
        "sp": pd.to_numeric(pick(df, "spread_cdi"), errors="coerce"),
        "tx": pd.to_numeric(pick(df, "taxa", "taxa_indicativa", "exec_taxa"), errors="coerce"),
    })
    du = pd.to_numeric(pick(df, "macaulay_duration", "duration", "duration_macaulay"), errors="coerce")
    if "macaulay_duration" in df.columns or (du.notna().any() and du.median() > 50):
        du = du / 252                                                   # dias úteis -> anos
    out["du"] = du
    out.loc[out.du > 50, "du"] = np.nan
    out["tk"] = out.tk.map(lambda v: txt(v) if txt(v) != "B" else "")
    out["col"] = pick(df, "ativo", "tipo_ativo", "categoria").astype(str).str.upper().str.contains("COLLATERAL").values
    out["cat"] = out.cat.map(cat_ativo)
    out["cod"] = out.cod.map(txt)
    return out[out.cod.ne("") & ~out.cod.str.upper().str.match(r"COT(?:SE|MZ)_")]


def cadastro(base):
    """Cadastro de ativos (1 consulta por mês; --atualizar-cadastro refaz). SQL indisponível: último mês guardado."""
    per, pasta = pd.Timestamp(base).to_period("M"), V5 / "cadastro"
    c = None if "--atualizar-cadastro" in sys.argv else le(pasta / str(per))
    if c is not None:
        log(f"{VIEW_ATIVOS}: {len(c)} ativos (cache mensal {per})")
        return c
    c = _cadastro_sql(base)
    if len(c):
        grava(c, pasta / str(per))
        return c
    for a in sorted(pasta.glob("*.*"), reverse=True):
        x = le(a.with_suffix(""))
        if x is not None:
            log(f"{VIEW_ATIVOS}: SQL indisponível; usando o cadastro de {a.stem}, {len(x)} ativos")
            return x
    return c


def _cadastro_sql(base):
    """Todos os ativos da VIEW_FUNDOS_DADOS_ATIVOS na última data <= base (janela de 15 dias)."""
    v = VIEW_ATIVOS
    ini = sql_data(pd.Timestamp(base) - pd.Timedelta(days=15))
    q = (f"SELECT * FROM {v} WHERE date = (SELECT MAX(date) FROM {v} "
         f"WHERE date BETWEEN '{ini}' AND '{sql_data(base)}')")
    try:
        df = sql(q, DATABASE_ATIVOS)
        c = norm_ativos(df)
        faltam = [k for k in ("codigo_iam_ativo", "ticker_bolsa", "spread_cdi") if k not in df.columns.str.lower()]
        log(f"{v}: {len(c)} ativos" + (f" (colunas não encontradas: {faltam})" if faltam else ""))
        return c.drop_duplicates("cod", keep="last")
    except Exception as e:
        log(f"{v}: falhou ({type(e).__name__}: {e}) -> concentração só com ativos em carteira")
        return pd.DataFrame(columns=COLS_CAD)


# ----------------------------- termos (igual ao posicao_fundos.py, dia a dia) -----------------------------
def termos(pos, datas, base, holders, pl, cad, co):
    """Para cada dia D: trades com operação <= D < liquidação que ainda não estão na explodida.
    Devolve as linhas delta para somar na posição (ativo + caixa)."""
    vazio = pd.DataFrame(columns=pos.columns)
    D = pd.DatetimeIndex(datas)
    ini = D[0] - pd.Timedelta(days=40)
    try:
        tr = sql(SQL_PEND.format(ini=sql_data(ini), fim=sql_data(base), ini_liq=sql_data(D[0]),
                                 fundos=lista(holders)), DATABASE_TRADES)
    except Exception as e:
        log(f"Termos: falhou ({type(e).__name__}: {e})")
        return vazio
    if tr is None or tr.empty:
        log("Termos: nenhum trade a termo no período")
        return vazio
    tr.columns = tr.columns.str.strip().str.lower()
    for c in ("date_operacao", "date_liquidacao"):
        tr[c] = pd.to_datetime(tr[c]).dt.normalize().astype("datetime64[ns]")
    s = np.where(tr.cv.eq("V"), -1.0, 1.0)
    for c in ("exec_qt", "exec_financeiro", "perc_pl"):
        tr[c] = pd.to_numeric(tr[c], errors="coerce").abs() * s
    px = carrega_ptax(ini, base).rename(columns={"date": "date_operacao", "preco_limpo": "ptax"})
    tr = pd.merge_asof(tr.sort_values("date_operacao"), px, on="date_operacao", direction="backward")
    usd = tr.moeda_ativo.astype("string").str.upper().eq("USD").fillna(False)
    tr["fin"] = tr.exec_financeiro * np.where(usd, tr.ptax.fillna(1.0), 1.0)
    tr = (tr.groupby(["holder", "codigo_iam_ativo", "date_operacao", "date_liquidacao"], as_index=False)
            .agg(qt=("exec_qt", "sum"), fin=("fin", "sum"), pl=("perc_pl", "sum"), ativo=("ativo", "first")))
    tr = tr[tr.qt.ne(0)].reset_index(drop=True)
    tr["pl_holder"] = (tr.fin.abs() / tr.pl.abs()).where(tr.pl.abs() > 0)
    lo = D.searchsorted(tr.date_operacao.values)                        # dias D com operação <= D < liquidação
    n = np.where(tr.date_liquidacao.notna(), np.maximum(D.searchsorted(tr.date_liquidacao.values) - lo, 0), 0)
    if not n.sum():
        log("Termos: nenhum trade pendente nos dias do painel")
        return vazio
    tid = np.repeat(np.arange(len(tr)), n)
    ex = pd.DataFrame({"tid": tid, "date": D[lo[tid] + np.arange(n.sum()) - np.repeat(np.cumsum(n) - n, n)]}).join(tr, on="tid")
    k_ant = D.searchsorted(ex.date_operacao.values) - 1
    ex["d_ant"] = D[np.maximum(k_ant, 0)].where(k_ant >= 0)
    diretos = ex[ex.holder.isin(FUNDOS)].assign(fundo=lambda x: x.holder, qshare=1.0)
    if co is None:
        raise RuntimeError("Termos: participação dos holders indisponível")
    cot = co[co.holder.isin(set(ex.holder)) & co.date.between(ex.date.min(), ex.date.max())].copy()
    for c in ("part", "pos_origem"):
        cot[c] = pd.to_numeric(cot[c], errors="coerce")
    cot = cot[cot.fundo.ne(cot.holder) & cot.part.le(LIMITE_PARTICIPACAO)]
    ind = ex.merge(cot[["date", "fundo", "holder", "pos_origem"]], on=["date", "holder"])
    ind["qshare"] = ind.pos_origem / ind.pl_holder
    ex = pd.concat([diretos, ind], ignore_index=True)
    ex = ex[ex.qshare.notna() & ex.qshare.ne(0)]
    if ex.empty:
        return vazio
    bp = pos[pos.termo.eq(0) & pos.codigo_IAM_ativo.isin(ex.codigo_iam_ativo.unique())
             & pos.date.isin(set(ex.date) | set(ex.d_ant.dropna()))]
    k = ["date", "codigo_IAM_fundo", "codigo_IAM_fundo_origem", "codigo_IAM_ativo"]
    qq = (bp.groupby(k, as_index=False)[["quantidade", "total_nav_moeda_fundo"]].sum()
            .rename(columns={"codigo_IAM_fundo": "fundo", "codigo_IAM_fundo_origem": "holder",
                             "codigo_IAM_ativo": "codigo_iam_ativo"}))
    ex = ex.merge(qq.rename(columns={"quantidade": "q_d", "total_nav_moeda_fundo": "f_d"}),
                  on=["date", "fundo", "holder", "codigo_iam_ativo"], how="left")
    ex = ex.merge(qq.drop(columns="total_nav_moeda_fundo").rename(columns={"date": "d_ant", "quantidade": "q_ant"}),
                  on=["d_ant", "fundo", "holder", "codigo_iam_ativo"], how="left")
    ex["dQ"] = ex.qt * ex.qshare
    delta = ex.q_d.fillna(0) - ex.q_ant.fillna(0)
    # outros trades do mesmo papel que mexeram na base em (d_ant, d] saem do delta: o efeito de cada um é na operação se
    # no seu 1º dia pendente já estava na base, senão na liquidação; esse 1º dia também é testado sem os outros trades
    # (repete até as datas de efeito pararem de mudar: trades encadeados)
    k3 = ["fundo", "holder", "codigo_iam_ativo"]
    o0 = ex.reset_index()[["index", "tid", "date", "d_ant"] + k3]
    corr, ef = pd.Series(0.0, index=ex.index), None
    for _ in range(5):
        d1 = delta - corr
        pri = ex.assign(ja=(d1 - ex.dQ).abs() < d1.abs()).sort_values("date", kind="stable").drop_duplicates(["tid", "fundo"])
        pri = pri.assign(efeito=pri.date_operacao.where(pri.ja, pri.date_liquidacao))[["tid", "efeito", "dQ"] + k3]
        if ef is not None and pri.efeito.equals(ef):
            break
        ef = pri.efeito
        o = o0.merge(pri.rename(columns={"tid": "tid2", "dQ": "dQ2"}), on=k3)
        o = o[o.tid2.ne(o.tid) & o.efeito.le(o.date) & (o.d_ant.isna() | o.efeito.gt(o.d_ant))]
        corr = o.groupby("index").dQ2.sum().reindex(ex.index, fill_value=0.0)
    delta = delta - corr
    ex["status"] = np.where((delta - ex.dQ).abs() < delta.abs(), "Já na base", "Ajustado")
    ex = ex.merge(pl.rename(columns={"codigo_IAM_fundo": "fundo"}), on=["date", "fundo"], how="left")
    # preço a mercado só se a qtd em carteira for relevante; senão usa o financeiro do trade
    ok_q = ex.q_d.abs() >= 0.01 * ex.dQ.abs()
    preco = (ex.f_d / ex.q_d).where(ok_q & ex.q_d.abs().gt(0))
    fin_tr = ex.fin * ex.qshare
    ex["dF"] = (ex.dQ * preco).fillna(fin_tr)
    ex.loc[ex.dF.abs() > 3 * fin_tr.abs().clip(lower=1), "dF"] = fin_tr  # trava: no máx. 3x o valor do trade
    ex["dP"] = ex.dF / ex.pl_fundo
    ex["dFc"] = -ex.fin * ex.qshare
    ex["dPc"] = ex.dFc / ex.pl_fundo
    aj = ex[ex.status.eq("Ajustado") & ex.pl_fundo.notna()].copy()
    log(f"Termos: {len(tr)} trade(s) pendente(s) -> {len(aj)} ajuste(s) fundo-dia, "
        f"{int(ex.status.eq('Já na base').sum())} já na base")
    info_cols = ["ticker_venc", "ticker_bolsa", "ativo", "tipo", "categoria", "indexador", "moeda_ativo",
                 "grupo_economico_iam", "setor_iam", "subsetor_iam", "rating_itau", "taxa"]
    ult = pos[pos.termo.eq(0) & pos.codigo_IAM_ativo.isin(aj.codigo_iam_ativo.unique())].sort_values("date")
    info = ult.groupby("codigo_IAM_ativo")[info_cols + ["spread_cdi", "macaulay_duration"]].last()
    dia = bp.groupby(["date", "codigo_IAM_ativo"])[["spread_cdi", "macaulay_duration"]].mean()
    cadi = cad.drop_duplicates("cod").set_index("cod") if len(cad) else pd.DataFrame(columns=COLS_CAD).set_index("cod")
    A = pd.DataFrame({"date": aj.date.values, "codigo_IAM_fundo": aj.fundo.values,
                      "codigo_IAM_fundo_origem": aj.holder.values, "codigo_IAM_ativo": aj.codigo_iam_ativo.values,
                      "perc_nav": aj.dP.values, "total_nav_moeda_fundo": aj.dF.values, "quantidade": aj.dQ.values})
    for c in info_cols:
        A[c] = A.codigo_IAM_ativo.map(info[c]) if c in info else None
    novo = ~A.codigo_IAM_ativo.isin(info.index)
    trade_ativo = dict(zip(aj.codigo_iam_ativo, aj.ativo))
    A.loc[novo, "ticker_venc"] = A.loc[novo, "codigo_IAM_ativo"]
    A.loc[novo, "ativo"] = A.loc[novo, "codigo_IAM_ativo"].map(trade_ativo)
    A.loc[novo, "categoria"] = A.loc[novo, "ativo"].map(cat_ativo)
    A.loc[novo, "tipo"] = "Fixed Income"
    for c, cc in (("ticker_bolsa", "tk"), ("indexador", "idx"), ("grupo_economico_iam", "grupo"),
                  ("setor_iam", "setor"), ("subsetor_iam", "sub"), ("taxa", "tx")):
        A.loc[novo, c] = A.loc[novo, "codigo_IAM_ativo"].map(cadi[cc]) if cc in cadi else None
    mi = pd.MultiIndex.from_arrays([A.date, A.codigo_IAM_ativo])
    A["spread_cdi"] = (dia.spread_cdi.reindex(mi).values if len(dia) else np.nan)
    A["macaulay_duration"] = (dia.macaulay_duration.reindex(mi).values if len(dia) else np.nan)
    # Missing same-day marks remain unavailable; no future mark is substituted.
    C = pd.DataFrame({"date": aj.date.values, "codigo_IAM_fundo": aj.fundo.values,
                      "codigo_IAM_fundo_origem": aj.fundo.values, "codigo_IAM_ativo": "CAIXA_TERMO",
                      "ticker_venc": "Caixa termos", "ativo": "Cash", "tipo": "Cash", "categoria": "Cash",
                      "moeda_ativo": "BRL", "grupo_economico_iam": "Caixa dos Fundos",
                      "perc_nav": aj.dPc.values, "total_nav_moeda_fundo": aj.dFc.values, "quantidade": 0.0,
                      "spread_cdi": 0.0, "macaulay_duration": 0.0, "taxa": 0.0})
    deltas = pd.concat([A, C], ignore_index=True).reindex(columns=pos.columns)
    for c in NUM_POS + COLS_HEDGE + ["termo"]:
        deltas[c] = pd.to_numeric(deltas[c], errors="coerce")
        if c not in ("spread_cdi", "macaulay_duration", "taxa"):
            deltas[c] = deltas[c].fillna(0.0)
    deltas["termo"] = 1
    return deltas



# ----------------------------- trades (igual ao relatorio_trades.py) -----------------------------
CATEGORIAS_TRADE = {"DEB", "DEBIT", "DEBIN", "BOND", "BONDS", "FIDC", "CRI", "CRA", "CR", "NC", "LF", "LFSC", "LFSN", "CDB"}
COLS_TR = [
    "fundo_comercial", "date_operacao", "date_liquidacao",
    "codigo_iam_ativo", "ticker_vencimento", "tipo",
    "categoria", "grupo_economico_iam", "subsetor_iam",
    "indexador", "exec_taxa", "primario",
    "percentual_pl", "financeiro",
    "holder", "exec_qt", "moeda_ativo", "mercado", "par_interno",
    "financeiro_origem", "fracao_interna", "quantidade_atr",
]


def classifica_mercado(tr):
    """Original operation identity; selected-fund matching is performed in the HTML."""
    import hashlib
    tr = tr.copy().reset_index(drop=True)
    for c in ("codigo_iam_ativo", "codigo_iam_fundo", "moeda_ativo", "tipo"):
        tr[c] = tr[c].map(txt).str.strip().str.upper()
    for c in ("date_operacao", "date_liquidacao"):
        tr[c] = pd.to_datetime(tr[c], errors="coerce").dt.normalize()
    for c in ("exec_qt", "exec_financeiro", "exec_taxa"):
        tr[c] = pd.to_numeric(tr[c], errors="coerce")
    tr["holder"] = tr.codigo_iam_fundo
    tr["financeiro_origem"] = tr.exec_financeiro
    tr["fracao_interna"] = 0.0
    tr["mercado"] = np.where(tr.primario.map(txt).str.upper().eq("IPO"), "Primário", "Secundário")
    keys = ["date_operacao", "date_liquidacao", "codigo_iam_fundo", "codigo_iam_ativo",
            "tipo", "moeda_ativo", "exec_qt", "exec_financeiro", "exec_taxa"]
    if tr.empty:
        tr["par_interno"] = pd.Series(dtype=str)
        return tr
    raw = tr[keys].astype("string").fillna("").agg("|".join, axis=1)
    occurrence = raw.groupby(raw).cumcount()
    tr["par_interno"] = [hashlib.sha256((v + "|" + str(n)).encode()).hexdigest()[:24]
                           for v, n in zip(raw, occurrence)]
    return tr


def trades_mes(ini, fim, holders):
    a, b = sql_data(ini), sql_data(fim)
    q_trades = f"""
    SELECT date_operacao, date_liquidacao, codigo_IAM_ativo,
        CASE WHEN ticker_bolsa IS NULL OR ticker_bolsa = 'B'
            THEN CONCAT(codigo_IAM_ativo, ' - ', vencimento)
            ELSE CONCAT(ticker_bolsa, ' - ', vencimento) END AS ticker_vencimento,
        codigo_IAM_fundo, tipo, grupo_economico_iam, subsetor_iam, indexador, exec_taxa, primario,
        exec_financeiro, exec_qt, perc_pl, moeda_ativo,
        CASE WHEN ativo IN ('PL Cota Senior', 'PL Cota Mezanino', 'PL Cota Mesanino') THEN 'FIDC'
            WHEN ativo IN ('LFT', 'Overnight', 'Itaú Zeragem', 'Cash') THEN NULL
            ELSE ativo END AS categoria
    FROM VIEW_FUNDOS_OPERACOES
    WHERE date_operacao BETWEEN '{a}' AND '{b}'
      AND codigo_IAM_fundo IN ({lista(holders)}) AND tipo IN ('C', 'V') AND tipo_ativo <> 'Fund' AND tipo_ativo <> 'Future'
      AND codigo_IAM_ativo NOT LIKE 'COTSE[_]%' AND codigo_IAM_ativo NOT LIKE 'COTMZ[_]%'
    """
    q_cotas = f"""
    SELECT date, codigo_IAM_fundo, codigo_IAM_fundo_origem, perc_pl_explosao, total_moeda_fundo_explosao
    FROM VW_FUNDOS_POSICAO_EXPLODIDA_DOWN_COTAS
    WHERE codigo_IAM_fundo IN ({lista(FUNDOS)}) AND date BETWEEN '{a}' AND '{b}'
    """
    tr = sql(q_trades, DATABASE_TRADES)
    tr.columns = tr.columns.str.strip().str.lower()
    if tr.empty:
        return pd.DataFrame(columns=COLS_TR)
    ct = sql(q_cotas, DATABASE_TRADES)
    ct.columns = ct.columns.str.strip().str.lower()
    px = carrega_ptax(ini, fim)
    tr["date_operacao"] = pd.to_datetime(tr.date_operacao).dt.normalize().astype("datetime64[ns]")
    tr["date_liquidacao"] = pd.to_datetime(tr.date_liquidacao, errors="coerce").dt.normalize()
    ct["date"] = pd.to_datetime(ct.date).dt.normalize()
    tr["categoria"] = tr.categoria.astype("string").str.strip().str.upper()
    tr = tr[tr.categoria.isin(CATEGORIAS_TRADE)].copy()
    tr = tr[tr.tipo.isin(["C", "V"])].copy()
    tr = classifica_mercado(tr)
    tr = pd.merge_asof(tr.sort_values("date_operacao"), px.rename(columns={"date": "date_operacao", "preco_limpo": "ptax"}),
                       on="date_operacao", direction="backward")
    tr[["exec_financeiro", "perc_pl", "exec_taxa"]] = tr[["exec_financeiro", "perc_pl", "exec_taxa"]].apply(pd.to_numeric, errors="coerce")
    sinal = np.where(tr.tipo.eq("V"), -1.0, 1.0)
    tr["financeiro"] = tr.exec_financeiro.abs() * np.where(tr.moeda_ativo.astype("string").str.upper().eq("USD"), tr.ptax, 1.0) * sinal
    tr["perc_pl"] = tr.perc_pl.abs() * sinal
    tr["quantidade_atr"] = tr.exec_qt.abs()
    dir_ = tr[tr.codigo_iam_fundo.isin(FUNDOS)].assign(fundo_comercial=lambda d: d.codigo_iam_fundo, percentual_pl=lambda d: d.perc_pl)
    mapa = ct.copy()
    for c in ("perc_pl_explosao", "total_moeda_fundo_explosao"):
        mapa[c] = pd.to_numeric(mapa[c], errors="coerce")
    mapa = (mapa.groupby(["date", "codigo_iam_fundo", "codigo_iam_fundo_origem"], as_index=False)[["perc_pl_explosao", "total_moeda_fundo_explosao"]]
            .sum(min_count=1).rename(columns={"date": "date_operacao", "codigo_iam_fundo": "fundo_comercial",
                                              "perc_pl_explosao": "participacao", "total_moeda_fundo_explosao": "posicao_origem"}))
    mapa = mapa[mapa.fundo_comercial.ne(mapa.codigo_iam_fundo_origem)]
    mapa.loc[mapa.participacao.gt(LIMITE_PARTICIPACAO), ["participacao", "posicao_origem"]] = 0.0
    intn = tr.merge(mapa, left_on=["date_operacao", "codigo_iam_fundo"],
                    right_on=["date_operacao", "codigo_iam_fundo_origem"], how="inner")
    intn["percentual_pl"] = intn.perc_pl * intn.participacao
    original_fin = intn.financeiro.copy()
    intn["financeiro"] = intn.perc_pl * intn.posicao_origem
    intn["quantidade_atr"] = intn.exec_qt.abs() * (
        intn.financeiro.abs() / original_fin.abs().where(original_fin.abs().gt(1e-12))
    )
    at = pd.concat([dir_, intn], ignore_index=True, sort=False)
    at = at[at.percentual_pl.notna() & at.percentual_pl.ne(0)]
    at["categoria"] = at.categoria.replace({"BONDS": "Bonds", "BOND": "Bonds", "DEBIT": "DEB"})
    return at[COLS_TR].reset_index(drop=True)


def carrega_trades(ini, fim, holders):
    """Trades atribuídos aos fundos comerciais, cache mensal (1 consulta por mês com dias faltando ou recentes)."""
    t0 = perf_counter()
    df = mensal("trades", pd.date_range(ini, fim), "date_operacao", lambda a, b: trades_mes(a, b, holders), "trades")
    df = df if len(df) else pd.DataFrame(columns=COLS_TR)
    log(f"   trades carregados: {len(df):,} linhas em {_fmt_t(perf_counter() - t0)}")
    return df


# ----------------------------- abas -----------------------------
def limpo(o):
    """Para o JSON: numpy -> Python, NaN/inf -> null, datas -> texto."""
    if isinstance(o, dict):
        return {str(k): limpo(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):              # caminho rápido: listas de números/textos (a maior parte do payload)
        out = []
        for v in o:
            t = type(v)
            out.append((None if v != v or v in _INF else v) if t is float else v if v is None or t is int or t is str else limpo(v))
        return out
    if isinstance(o, float):
        return None if (math.isnan(o) or math.isinf(o)) else o
    if isinstance(o, np.integer):
        return int(o)
    if isinstance(o, np.floating):
        return None if not np.isfinite(o) else float(o)
    if isinstance(o, pd.Timestamp):
        return None if pd.isna(o) else o.strftime("%Y-%m-%d")
    return o


_INF = (math.inf, -math.inf)


def rnd(v, n):
    return [None if x != x or x in _INF else round(x, n) for x in np.asarray(v, dtype=float).tolist()]


def ordem_rating(r):
    s = str(r).upper().strip()
    letras = ["AAA", "AA", "A", "BAA", "BBB", "BA", "BB", "B", "CAA", "CCC", "CA", "CC", "C", "D", "E", "F", "G", "H"]
    s2 = s.replace("BR", "", 1) if s.startswith("BR") else s
    base = "".join(ch for ch in s2 if ch.isalpha())
    resto = s2[len(base):]
    i = letras.index(base) if base in letras else len(letras)
    n = int(resto) if resto.isdigit() else {"+": 0, "-": 2}.get(resto, 1)
    return (i, n, s)


def ativos_fundo(p, didx, ridx, prov=None):
    """Uma série diária por ativo (ticker_venc), alinhada às datas do HTML."""
    if p.empty:
        return []
    p = p.copy()
    p["key"] = (p.ticker_venc.where(p.ticker_venc.notna() & p.ticker_venc.astype(str).str.strip().ne("-"), p.codigo_IAM_ativo)
                .astype(str).str.replace(r"\s*-\s*$", "", regex=True))
    cx = p.categoria.eq("Cash")
    p["sp_bad"] = p.spread_cdi.isna() & p.perc_nav.abs().gt(1e-10)
    p["du_bad"] = p.macaulay_duration.isna() & p.perc_nav.abs().gt(1e-10)
    p["spw"] = np.where(cx, 0, p.spread_cdi) * p.perc_nav
    p["duw"] = np.where(cx, 0, p.macaulay_duration / 252) * p.perc_nav
    p["tx_bad"] = p.taxa.isna() & p.perc_nav.abs().gt(1e-10)
    p["txw"] = np.where(cx, 0, p.taxa) * p.perc_nav
    p["pvf"] = (np.nan_to_num(prov.reindex(pd.MultiIndex.from_arrays([p.codigo_IAM_ativo, p.date])).to_numpy(float)) * p.quantidade
                if prov is not None and len(prov) else 0.0)
    g = p.groupby(["key", "date"]).agg(txw=("txw", "sum"), tx_bad=("tx_bad", "max"), q=("quantidade", "sum"), pv=("pvf", "sum"),
                                       w=("perc_nav", "sum"), spw=("spw", "sum"), duw=("duw", "sum"),
                                       pb=("pnl_total_perc", "sum"), ph=("PnL Hedgeado", "sum"),
                                       b=("benchmark_pnl_moeda_ativo_perc", "sum"), fin=("total_nav_moeda_fundo", "sum"),
                                       rt=("rating_itau", "first"), sp_bad=("sp_bad", "max"), du_bad=("du_bad", "max")).reset_index()
    g["sp"] = (g.spw / g.w).where((g.w.abs() > 1e-12) & ~g.sp_bad)
    g["du"] = (g.duw / g.w).where((g.w.abs() > 1e-12) & ~g.du_bad)
    g["tx"] = (g.txw / g.w).where((g.w.abs() > 1e-12) & ~g.tx_bad)
    g["i"] = g.date.map(didx)
    g["r"] = mapeia_unicos(g.rt, lambda x: ridx.get(txt(x), -1))
    g = g.dropna(subset=["i"]).reset_index(drop=True)
    cols = ["categoria", "setor_iam", "grupo_economico_iam", "subsetor_iam", "tipo", "codigo_IAM_ativo", "ticker_bolsa",
            "indexador", "ticker_venc", "ativo"]
    info = p[["date", "key"] + cols].sort_values("date").groupby("key")[cols].last()
    val = {c: (g[c].to_numpy(float) * m) for c, m in (("w", 100), ("sp", 1), ("du", 1), ("pb", 1e4), ("ph", 1e4), ("b", 1e4), ("fin", 1e-6),
                                                   ("tx", 1), ("q", 1), ("pv", 1e-6))}
    nd = {"w": 5, "sp": 3, "du": 3, "pb": 4, "ph": 4, "b": 4, "fin": 3, "tx": 4, "q": 2, "pv": 4}
    ii, rr_ = g.i.to_numpy(int), g.r.to_numpy(int)
    corte = np.flatnonzero(g.key.to_numpy()[1:] != g.key.to_numpy()[:-1]) + 1
    out = []
    for a, b in zip(np.r_[0, corte], np.r_[corte, len(g)]):
        k, i0, i1 = g.key.iat[a], int(ii[a:b].min()), int(ii[a:b].max())
        pos = ii[a:b] - i0

        def arr(c):
            x = np.full(i1 - i0 + 1, np.nan)
            x[pos] = val[c][a:b]
            return rnd(x, nd[c])
        rr = np.full(i1 - i0 + 1, -1)
        rr[pos] = rr_[a:b]
        rt = int(rr[0]) if (rr == rr[0]).all() else [int(v) for v in rr]
        inf = info.loc[k]
        out.append({"k": k, "c": txt(inf.categoria, "Sem categoria"), "s": txt(inf.setor_iam, "Sem setor"),
                    "g": txt(inf.grupo_economico_iam), "ss": txt(inf.subsetor_iam), "fi": int(inf.tipo == "Fixed Income"),
                    "cod": txt(inf.codigo_IAM_ativo), "tk": txt(inf.ticker_bolsa), "ix": txt(inf.indexador),
                    "n": k if inf.categoria == "Cash" else rotulo(inf.grupo_economico_iam, venc_de(inf.ticker_venc),
                                                                  inf.codigo_IAM_ativo, inf.ticker_bolsa, inf.ativo),
                    "i0": i0, "w": arr("w"), "sp": arr("sp"), "du": arr("du"), "pb": arr("pb"),
                    "ph": arr("ph"), "b": arr("b"), "fin": arr("fin"), "rt": rt,
                    "tx": arr("tx"), "q": arr("q"), "pv": arr("pv")})
    return out


def detalhe_posicao(pos, datas, didx, fidx, ridx):
    """Aba Posição: últimos DIAS_DETALHE dias, por fundo + codigo_IAM_ativo (soma dos holders)."""
    dd = set(datas[-DIAS_DETALHE:])
    p = pos[pos.date.isin(dd) & pos.codigo_IAM_fundo.isin(fidx)].copy()
    p = p[~p.categoria.eq("Outros") & ~p.tipo.fillna("").eq("Future")]
    cx = p.categoria.eq("Cash")
    for c, v in {"codigo_IAM_ativo": "Caixa", "ticker_bolsa": "", "grupo_economico_iam": "Caixa dos Fundos",
                 "categoria": "Caixa", "setor_iam": "Caixa", "rating_itau": ""}.items():
        p.loc[cx, c] = v
    p.loc[cx, ["spread_cdi", "macaulay_duration"]] = 0.0
    p["codigo_IAM_ativo"] = p.codigo_IAM_ativo.map(txt)
    p["sp_bad"] = p.spread_cdi.isna() & p.perc_nav.abs().gt(1e-10)
    p["du_bad"] = p.macaulay_duration.isna() & p.perc_nav.abs().gt(1e-10)
    p["spw"] = p.spread_cdi * p.perc_nav
    p["duw"] = p.macaulay_duration / 252 * p.perc_nav
    k = ["codigo_IAM_fundo", "codigo_IAM_ativo"]
    g = p.groupby(["date"] + k, as_index=False).agg(w=("perc_nav", "sum"), f=("total_nav_moeda_fundo", "sum"),
                                                    spw=("spw", "sum"), duw=("duw", "sum"), sp_bad=("sp_bad", "max"), du_bad=("du_bad", "max"))
    g = g[(g.w.abs() > 1e-10) | (g.f.abs() > 1)]
    inf = (p.sort_values("date").groupby(k).agg(tk=("ticker_bolsa", "last"), cat=("categoria", "last"),
                                                gr=("grupo_economico_iam", "last"), se=("setor_iam", "last"),
                                                rt=("rating_itau", "last"), tv=("ticker_venc", "last"),
                                                at=("ativo", "last")).reset_index())
    inf["r"] = np.arange(len(inf))
    g = g.merge(inf[k + ["r"]], on=k)
    nz = g.w.abs() > 1e-12
    g["s"] = (g.spw / g.w).where(nz & ~g.sp_bad)
    g["u"] = (g.duw / g.w).where(nz & ~g.du_bad)
    g["d"] = g.date.map(didx).astype(int)
    g = g.sort_values(["d", "w"], ascending=[True, False]).reset_index(drop=True)
    dias = sorted(int(x) for x in g.d.unique())
    off = [int(x) for x in np.searchsorted(g.d.values, dias)] + [len(g)]
    R = [[fidx[r.codigo_IAM_fundo], txt(r.codigo_IAM_ativo), txt(r.tk), txt(r.cat, "Sem categoria"), txt(r.gr, "Sem grupo"),
          txt(r.se, "Sem setor"), ridx.get(txt(r.rt), -1),
          "Caixa" if r.cat == "Caixa" else rotulo(r.gr, venc_de(r.tv), r.codigo_IAM_ativo, r.tk, r.at)]
         for r in inf.itertuples(index=False)]
    return {"dias": dias, "off": off, "R": R, "r": g.r.astype(int).tolist(), "w": rnd(g.w * 100, 5),
            "f": rnd(g.f / 1e6, 4), "s": rnd(g.s, 3), "u": rnd(g.u, 3)}


def soma1(df, keys, col, dropna=True):
    """= groupby(keys)[col].agg(lambda x: x.sum(min_count=1)) bit a bit, mas o lambda só roda nos grupos de 3+ linhas
    (em 1-2 linhas a soma do groupby é a mesma; em 3+ a ordem de soma difere no último bit)."""
    gb = df.groupby(keys, dropna=dropna)
    s = gb[col].sum(min_count=1)
    big = (gb[col].transform("size") >= 3).to_numpy()
    if big.any():
        r = df[big].groupby(keys, dropna=dropna)[col].agg(lambda x: x.sum(min_count=1))
        s.loc[r.index] = r
    return s


def pega(ix, k, v, vazio):
    """v[posição de k no índice ix]; `vazio` onde k não existe."""
    i = ix.get_indexer(k)
    return np.where(i >= 0, v[np.maximum(i, 0)], vazio) if len(v) else np.full(len(k), vazio)


def explorador(pos, didx, fidx, pos_pnl, trades, pl):
    """Explorador de trades: por fundo x ativo, série diária de financeiro, peso, spread, PnL e capital em R$ mm.
    Capital = exposição bruta original de D-1 x PL(D) + compras liquidadas em D (convenção de capital de abertura).
    Vendido aumentando e USD (câmbio/hedge não validados) ficam sem retorno, com o motivo."""
    keys = ["date", "codigo_IAM_fundo", "codigo_IAM_ativo"]
    k2 = keys[1:]
    ok = lambda p: p[p.codigo_IAM_fundo.isin(fidx) & ~p.categoria.isin(FORA + ["Cash"]) & ~p.tipo.fillna("").eq("Future")].copy()
    p, raw = ok(pos), ok(pos_pnl)
    for x in (p, raw):
        x["codigo_IAM_ativo"] = mapeia_unicos(x.codigo_IAM_ativo, txt)
    p["sp_fin"] = p.spread_cdi * p.total_nav_moeda_fundo
    p["sp_missing"] = p.spread_cdi.isna() & p.total_nav_moeda_fundo.abs().gt(1)
    E = p.groupby(keys).agg(fin=("total_nav_moeda_fundo", "sum"), peso=("perc_nav", "sum"), q=("quantidade", "sum"),
                            sp_fin=("sp_fin", "sum"), spm=("sp_missing", "max"))
    raw["gross_w"] = raw.perc_nav.abs()
    raw["usd"] = raw.moeda_ativo.eq("USD")
    O = raw.groupby(keys).agg(ow=("perc_nav", "sum"), gw=("gross_w", "sum"), usd=("usd", "max"))
    O["ph"], O["pb"] = soma1(raw, keys, "PnL Hedgeado"), soma1(raw, keys, "pnl_total_perc")
    E, O = E.reset_index(), O.reset_index()
    # info do ativo: último valor não nulo pela data (empate: pos depois de pos_pnl, linha de baixo)
    cols = ["ticker_bolsa", "grupo_economico_iam", "setor_iam", "categoria", "indexador", "ticker_venc", "ativo", "moeda_ativo"]
    info = {}
    for c in cols:
        x = pd.concat([d.loc[d[c].notna(), k2 + ["date", c]] for d in (raw, p)], ignore_index=True)
        info[c] = x.iloc[np.argsort(x.date.to_numpy(), kind="stable")].drop_duplicates(k2, keep="last").set_index(k2)[c]
    dias = pd.DatetimeIndex(sorted(set(didx) | set(pos_pnl.date[pos_pnl.date < min(didx)].unique())))
    n, nf = len(dias), len(fidx)
    pares = sorted(set(zip(E.codigo_IAM_fundo, E.codigo_IAM_ativo)) | set(zip(O.codigo_IAM_fundo, O.codigo_IAM_ativo)))
    mi = pd.MultiIndex.from_tuples(pares) if pares else pd.MultiIndex.from_arrays([[], []])
    info = pd.DataFrame(info).reindex(mi)
    fi_par = np.array([fidx[f] for f, _ in pares], dtype=int)
    chave = lambda df, f, c, d: mi.get_indexer(pd.MultiIndex.from_arrays([df[f], df[c]])) * n + dias.get_indexer(df[d])
    kE, kO = chave(E, *keys[1:], "date"), chave(O, *keys[1:], "date")
    # dias de carteira e PL de cada fundo (matriz fundo x dia)
    fd = pos_pnl.loc[pos_pnl.codigo_IAM_fundo.isin(fidx), ["codigo_IAM_fundo", "date"]].drop_duplicates()
    disp = np.zeros((nf, n), bool)
    j = dias.get_indexer(fd.date)
    disp[fd.codigo_IAM_fundo.map(fidx).to_numpy()[j >= 0], j[j >= 0]] = True
    plm = np.full((nf, n), np.nan)
    x = pl[pl.codigo_IAM_fundo.isin(fidx)]
    j = dias.get_indexer(x.date)
    plm[x.codigo_IAM_fundo.map(fidx).to_numpy()[j >= 0], j[j >= 0]] = x.pl_fundo.to_numpy()[j >= 0]
    # compras/vendas liquidadas em D (fundo, ativo)
    ts = trades.assign(date_liquidacao=pd.to_datetime(trades.date_liquidacao).dt.normalize())
    cv = {}
    for t in ("C", "V"):
        s = ts[ts.tipo.eq(t)].groupby(["date_liquidacao", "fundo_comercial", "codigo_iam_ativo"]).financeiro.sum().reset_index()
        k = chave(s, "fundo_comercial", "codigo_iam_ativo", "date_liquidacao")
        ok_ = (mi.get_indexer(pd.MultiIndex.from_arrays([s.fundo_comercial, s.codigo_iam_ativo])) >= 0) & (dias.get_indexer(s.date_liquidacao) >= 0)
        cv[t] = pd.Series(s.financeiro.abs().to_numpy()[ok_], index=k[ok_])
    no_didx = ~dias.isin(list(didx))
    di = np.array([didx.get(d, -1) for d in dias])
    # janela de cada par: do 1º ao último dia com dado, mais um dia
    pid = np.r_[kE // n, kO // n]
    jj = np.r_[kE % n, kO % n]
    ini = pd.Series(jj).groupby(pid).min().to_numpy()
    fim = np.minimum(pd.Series(jj).groupby(pid).max().to_numpy() + 1, n - 1)
    iE, iO = pd.Index(kE), pd.Index(kO)
    usd_par = (info.moeda_ativo.map(txt).str.upper() == "USD").to_numpy()
    m1 = "Capital de abertura/aumento da posição vendida não reconciliado"
    m2 = "CDI+ USD indisponível: validar câmbio e hedge nas pernas de liquidação"
    m3 = "Capital original indisponível; retorno não estimado"
    L = fim - ini + 1
    gp = np.repeat(np.arange(len(pares)), L)
    gj = np.repeat(ini, L) + np.arange(L.sum()) - np.repeat(np.cumsum(L) - L, L)
    gk, gf = gp * n + gj, fi_par[gp]
    tem_ant = gj > 0
    ow = pega(iO, gk, O.ow.to_numpy(), 0.0)
    ow_ant = np.where(tem_ant, pega(iO, gk - 1, O.ow.to_numpy(), 0.0), 0.0)
    gw = pega(iO, gk, O.gw.to_numpy(), 0.0)
    prev = np.where(tem_ant & disp[gf, np.maximum(gj - 1, 0)], pega(iO, gk - 1, O.gw.to_numpy(), 0.0), np.nan)
    ph, pb = (np.nan_to_num(pega(iO, gk, O[c].to_numpy(float), np.nan), nan=0.0) for c in ("ph", "pb"))
    usd = pega(iO, gk, O.usd.to_numpy(bool), False) | usd_par[gp]
    fin, fw, q = (pega(iE, gk, E[c].to_numpy(float), 0.0) for c in ("fin", "peso", "q"))
    sp_fin, spm = pega(iE, gk, E.sp_fin.to_numpy(float), np.nan), pega(iE, gk, E.spm.to_numpy(bool), True)
    pl_d = plm[gf, gj]
    buy, sell = (pega(pd.Index(cv[t].index), gk, cv[t].to_numpy(float), 0.0) for t in ("C", "V"))
    cap = prev * pl_d
    cap = np.where((buy != 0) & ~np.isnan(cap) & ~(ow_ant < -1e-10), cap + buy, cap)
    reason = np.full(len(gk), "", dtype=object)
    reason[(sell != 0) & ((ow < -1e-10) | (ow_ant < -1e-10))] = m1
    reason[usd] = m2
    ruim = ~np.isfinite(cap) | (cap <= 1)
    reason[ruim & ((np.abs(ph) > 1e-14) | (gw > 1e-10) | (np.abs(fin) > 1)) & (reason == "")] = m3
    cap = np.where(ruim, np.nan, cap)
    fica = ~no_didx[gj] & disp[gf, gj] & ~((np.abs(fin) <= 1) & (gw <= 1e-10) & (np.abs(ph) <= 1e-14) & (np.isnan(prev) | (prev <= 1e-10)))
    with np.errstate(invalid="ignore", divide="ignore"):
        sp = np.where((np.abs(fin) > 1) & ~spm, sp_fin / fin, np.nan)
    R = {"d": di[gj], "f": fin / 1e6, "w": fw * 100, "sp": sp, "q": q, "ph": ph, "pb": pb, "cap": cap / 1e6,
         "og": gw * pl_d / 1e6, "pg": prev * pl_d / 1e6, "reason": reason}
    R = {k: v[fica].tolist() for k, v in R.items()}
    gp = gp[fica]
    series = []
    corte = np.r_[0, np.flatnonzero(gp[1:] != gp[:-1]) + 1, len(gp)]
    for a, b in zip(corte[:-1], corte[1:]):
        (fc, cod), inf = pares[gp[a]], info.iloc[gp[a]]
        series.append({"fi": int(fidx[fc]), "cod": cod, "tk": txt(inf.ticker_bolsa), "g": txt(inf.grupo_economico_iam, "Sem grupo"),
                       "s": txt(inf.setor_iam, "Sem setor"), "c": txt(inf.categoria, "Sem categoria"), "ix": txt(inf.indexador),
                       "m": txt(inf.moeda_ativo).upper(),
                       "n": rotulo(inf.grupo_economico_iam, venc_de(inf.ticker_venc), cod, inf.ticker_bolsa, inf.ativo),
                       **{k: v[a:b] for k, v in R.items()}})
    dias_f = {fc: sorted({didx[d] for d in g.date if d in didx}) for fc, g in pos_pnl.groupby("codigo_IAM_fundo") if fc in fidx}
    return {"dias": dias_f, "series": series, "metodo": "Capital original D-1 + compras liquidadas em D; compras consideradas disponíveis no início do dia. USD não validado fica indisponível."}


def padroniza_grupos(pos, trades, cad, pos_pnl=None):
    """Uma grafia por grupo econômico (sem acento/pontuação), a mais recente nas posições."""
    key = lambda v: norm(txt(v))
    aliases = {"HAPVIDA": "Hapvida", "REDEDOR": "Rede Dor"}
    fontes = [(pos, "grupo_economico_iam"), (trades, "grupo_economico_iam"), (cad, "grupo")]
    if pos_pnl is not None:
        fontes.append((pos_pnl, "grupo_economico_iam"))
    nomes = dict(aliases)
    for df, col in fontes:
        if col not in df:
            continue
        # antes: df.sort_values("date") da tabela INTEIRA (copiava ~1 mi de linhas x 31 colunas) e um laço por linha.
        # Agora: só as 2 colunas e só os valores distintos, na ordem da primeira aparição (o setdefault só usa a primeira).
        x = df[[col, "date"]].sort_values("date", ascending=False)[col] if "date" in df else df[col]
        for v in pd.unique(x):
            k = key(v)
            if k:
                nomes.setdefault(k, txt(v))
        del x
    for df, col in fontes:
        if col in df:
            df[col] = mapeia_unicos(df[col], lambda v: nomes.get(key(v), txt(v)))


def deb_sql(q):
    df = sql(q, DATABASE_TRADES)
    if not isinstance(df, pd.DataFrame):
        raise RuntimeError("Consulta DEB não devolveu DataFrame")
    df.columns = df.columns.str.strip().str.lower()
    return df


def deb_periodo(col, ini, fim):
    fim = pd.Timestamp(fim) + pd.Timedelta(days=1)
    return f"{col} >= '{sql_data(ini)}' AND {col} < '{sql_data(fim)}'"


# ===================== TIR de debêntures por fundo que compra direto (aba Trades) =====================
# UMA TIR por fundo x papel, desde o 1º trade, sem quebra quando a posição zera. Fluxos em R$: compras/vendas reais
# (VIEW_FUNDOS_OPERACOES; US$ x PTAX), proventos (provento unitário x quantidade), vencimento/resgate sem operação
# (quantidade x último PU), diferença de quantidade sem operação (PU do dia, com aviso) e MTM de D-1 (posição aberta).
CLASSES_DEB = ("DEB", "DEBIN", "DEBIT", "Bonds")      # coluna `ativo` (comparação sem maiúsculas/minúsculas)
CLASSES_DEB_UP = {c.upper() for c in CLASSES_DEB} | {"BOND"}
FUNDOS_EXTRA_DEB = ("ALTFIM59055", "ITALTITUDEPM")    # entram SÓ nesta caixa (não mudam holders, trades nem a atribuição)
OPS_DESDE_DEB = "2020-01-01"                          # primeira data buscada em VIEW_FUNDOS_OPERACOES ("desde o 1º trade")
TOL_QTD_DEB = 1e-4
LIMITE_GAP_DEB = 0.03                                 # aviso: preço executado x PU marcado no dia da liquidação
QUEDA_PU_AMORT = 0.25                                 # queda de PU em 1 dia sem provento que explique: >= isto = amortização inferida (entra como caixa)
QUEDA_PU_FLAG = 0.10                                  # entre isto e QUEDA_PU_AMORT: só aviso
FLUXO_DATA_DEB = "operacao"                           # "operacao" ou "liquidacao": data do fluxo de cada operação
BURACO_MAX_DEB = 2                                    # dias de carteira sem o papel (mesma qtd antes e depois) que não contam como saída
JANELA_LONGA_DEB = 180                                # a cada RECARGA_DIAS_DEB dias, os últimos 180 dias voltam ao SQL (correções retroativas)
RECARGA_DIAS_DEB = 7
PASTA_TIR = V5 / "tir"                                # operações, dados dos ativos e índices (--recarregar-tir refaz)
CLASSES_BASE_DEB = ("DEB", "DEBIN")                   # classes que o cache antigo deb2_pos_v1_* já tem


def deb2_hash(hs):
    return hashlib.sha256("|".join(hs).encode()).hexdigest()[:12]


def deb2_pos(hs_base, ini, fim, extras=()):
    """Posição diária (oficial) das debêntures/bonds + marcador '__DIA__' dos dias com carteira, em três caches:
    DEB/DEBIN dos holders (com '__DIA__'), as classes novas (DEBIT, Bonds) dos holders e cada fundo extra (tudo)."""
    hs_base = sorted(hs_base)
    novas = tuple(c for c in CLASSES_DEB if c not in CLASSES_BASE_DEB)
    extras = sorted(f for f in extras if f not in set(hs_base))
    dias = pd.date_range(ini, fim)

    def consulta(hs, classes, com_dia, com_moeda):
        lh, cl = lista(hs), lista(classes)

        def busca(a, b):
            per = deb_periodo("[date]", a, b)
            extra_sel = (",\n                    MAX(moeda_ativo) AS moeda,\n"
                         "                    SUM(CASE WHEN preco_limpo IS NOT NULL THEN ISNULL(total_nav_moeda_fundo, 0) ELSE 0 END) AS vb") if com_moeda else ""
            dia = f"""
            UNION ALL
            SELECT CAST([date] AS date), codigo_IAM_fundo, '__DIA__', NULL, NULL, NULL, NULL, NULL, 0, 0, NULL, NULL, NULL{", NULL, 0" if com_moeda else ""}
            FROM VIEW_FUNDOS_POSICAO
            WHERE codigo_IAM_fundo IN ({lh}) AND ISNULL(tipo_dado, 'oficial') <> 'gerencial' AND {per}
            GROUP BY CAST([date] AS date), codigo_IAM_fundo""" if com_dia else ""
            return deb_sql(f"""
            SELECT CAST([date] AS date) AS d, codigo_IAM_fundo AS h, codigo_IAM_ativo AS cod,
                   MAX(ticker_bolsa) AS tk, MAX(ativo) AS cls, MAX(indexador) AS idx,
                   MAX(CAST(vencimento AS varchar(10))) AS venc, MAX(taxa_emissao) AS tx_emissao,
                   SUM(CASE WHEN preco_limpo IS NOT NULL THEN ISNULL(quantidade, 0) ELSE 0 END) AS q,
                   SUM(CASE WHEN preco_limpo IS NOT NULL THEN ISNULL(quantidade, 0) * preco_limpo ELSE 0 END) AS v,
                   MAX(taxa) AS taxa, MAX(spread_cdi) AS sp, MAX(modified_duration) AS md{extra_sel}
            FROM VIEW_FUNDOS_POSICAO
            WHERE codigo_IAM_fundo IN ({lh}) AND ativo IN ({cl})
              AND ISNULL(tipo_dado, 'oficial') <> 'gerencial' AND {per}
            GROUP BY CAST([date] AS date), codigo_IAM_fundo, codigo_IAM_ativo{dia}
        """)
        return busca

    partes = [mensal(f"deb2_pos_v1_{deb2_hash(hs_base)}", dias, "d", consulta(hs_base, CLASSES_BASE_DEB, True, False), "posição DEB/DEBIN")]
    if novas:
        partes.append(mensal(f"deb2_pos_x1_{deb2_hash(hs_base + ['#'] + list(novas))}", dias, "d",
                             consulta(hs_base, novas, False, True), f"posição {'/'.join(novas)}"))
    for f_ in extras:
        partes.append(mensal(f"deb2_pos_f1_{deb2_hash([f_] + ['#'] + list(CLASSES_DEB))}", dias, "d",
                             consulta([f_], CLASSES_DEB, True, True), f"posição {f_}"))
    partes = [p for p in partes if p is not None and len(p)]
    if not partes:
        return pd.DataFrame(columns=["d", "h", "cod"])
    import warnings
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)         # moeda/vb não existem no cache DEB/DEBIN (ficam vazias = BRL)
        return pd.concat(partes, ignore_index=True)


class SerieChaves:
    """Cache de uma consulta por CHAVE (fundo, ativo ou índice): um parquet (tudo texto) + manifesto json.
    Chave nova -> carga completa (blocos por ano); chaves guardadas -> 1 consulta só dos últimos CACHE_DIAS dias úteis,
    e a cada RECARGA_DIAS_DEB dias dos últimos JANELA_LONGA_DEB dias. --recarregar-tir refaz tudo."""

    def __init__(self, nome, col_chave, col_data, consulta, num=(), lote=300, bloco_anos=1):
        self.nome, self.ck, self.cd, self.consulta, self.num, self.lote, self.bloco = nome, col_chave, col_data, consulta, tuple(num), lote, bloco_anos
        self.arq, self.arq_man = PASTA_TIR / nome, PASTA_TIR / f"{nome}.json"
        self.h = deb2_hash([re.sub(r"\s+", " ", consulta("@K", "@A", "@B"))])

    def _ler(self):
        if "--recarregar-tir" in sys.argv or not self.arq_man.exists():
            return None, None
        try:
            man = json.loads(self.arq_man.read_text(encoding="utf-8"))
        except Exception:
            return None, None
        df = le(self.arq)
        if man.get("hash") != self.h or df is None:
            log(f"   {self.nome}: consulta mudou ou cache ilegível -> carga completa")
            return None, None
        return man, df

    def _gravar(self, man, df):
        grava(df, self.arq)
        man["hash"], man["linhas"] = self.h, int(len(df))
        tmp = self.arq_man.with_name(self.arq_man.name + f".{os.getpid()}.tmp")
        tmp.write_text(json.dumps(man, indent=1, ensure_ascii=False), encoding="utf-8")
        _troca(tmp, self.arq_man)

    def _sql(self, chaves, a, b):
        df = deb_sql(self.consulta(lista(sorted(chaves)), sql_data(a), sql_data(b)))
        df = df.astype(object).where(df.notna(), "").astype(str)
        if self.cd in df.columns:
            df[self.cd] = pd.to_datetime(df[self.cd], errors="coerce").dt.strftime("%Y-%m-%d").fillna("")
        return df

    def carregar(self, pedidos, fim):
        """pedidos = {chave: primeira data necessária}. Devolve DataFrame (datas como Timestamp, num como float)."""
        fim, t0 = pd.Timestamp(fim).normalize(), perf_counter()
        man, df = self._ler()
        man = man or {"chaves": {}, "recarga_longa": None}
        df = df if df is not None else pd.DataFrame()
        junta = lambda a, b: pd.concat([x for x in (a, b) if len(x)], ignore_index=True) if (len(a) or len(b)) else a
        guard = man["chaves"]
        completas = sorted(k for k, ini in pedidos.items() if k not in guard or pd.Timestamp(guard[k]) > pd.Timestamp(ini))
        janela = sorted(k for k in pedidos if k not in set(completas))
        if janela:
            longa = (not man.get("recarga_longa")) or (pd.Timestamp.now() - pd.Timestamp(man["recarga_longa"])).days >= RECARGA_DIAS_DEB
            desde = (fim - pd.Timedelta(days=JANELA_LONGA_DEB)) if longa else limite_cache(fim) + pd.Timedelta(days=1)
            novos = [self._sql(janela[i:i + self.lote], desde, fim + pd.Timedelta(days=1)) for i in range(0, len(janela), self.lote)]
            if len(df):
                df = df[~(df[self.ck].isin(janela) & (pd.to_datetime(df[self.cd], errors="coerce") >= desde))]
            df = junta(df, pd.concat(novos, ignore_index=True))
            if longa:
                man["recarga_longa"] = pd.Timestamp.now().isoformat()
            self._gravar(man, df)
        if completas:
            ini = min(pd.Timestamp(pedidos[k]) for k in completas)
            anos = list(range(ini.year, fim.year + 1, self.bloco))
            lotes = [completas[i:i + self.lote] for i in range(0, len(completas), self.lote)]
            pg = Prog(f"{self.nome} (carga completa de {len(completas)} chave(s) desde {ini:%d/%m/%Y})", len(lotes) * len(anos))
            for lote in lotes:
                partes = []
                for ano in anos:
                    a = max(ini, pd.Timestamp(year=ano, month=1, day=1))
                    b = min(fim + pd.Timedelta(days=1), pd.Timestamp(year=ano + self.bloco, month=1, day=1))
                    if a < b:
                        partes.append(self._sql(lote, a, b))
                    pg.ok()
                novo = pd.concat([p for p in partes if len(p)], ignore_index=True) if any(len(p) for p in partes) else pd.DataFrame()
                df = junta(df[~df[self.ck].isin(lote)] if len(df) else df, novo)
                man["chaves"].update({k: sql_data(pedidos[k]) for k in lote})
                self._gravar(man, df)                       # a cada lote: se interromper, o que veio fica
        out = df[df[self.ck].isin(set(pedidos))].copy() if len(df) else pd.DataFrame(columns=[self.ck, self.cd])
        out[self.cd] = pd.to_datetime(out[self.cd], errors="coerce")
        for c in self.num:
            if c in out.columns:
                out[c] = pd.to_numeric(out[c].replace("", np.nan), errors="coerce")
        log(f"   {self.nome}: {len(out):,} linhas ({len(janela)} chave(s) do cache + janela, {len(completas)} do zero) "
            f"em {_fmt_t(perf_counter() - t0)}")
        return out


def deb3_ops(fundos, fim):
    def q(chaves, a, b):
        return f"""
            SELECT date_operacao AS d, date_liquidacao AS dl, codigo_IAM_fundo AS h, codigo_IAM_ativo AS cod, tipo, ativo,
                   indexador, moeda_ativo AS moeda, ticker_bolsa AS tk, CAST(vencimento AS varchar(10)) AS venc,
                   exec_qt, exec_preco, exec_taxa, exec_financeiro, fees, gerencial, entre_fundos, primario, resgate_total,
                   codigo_sistema_origem
            FROM VIEW_FUNDOS_OPERACOES
            WHERE codigo_IAM_fundo IN ({chaves}) AND tipo IN ('C', 'V') AND ISNULL(tipo_ativo, '') NOT IN ('Fund', 'Future')
              AND date_operacao >= '{a}' AND date_operacao < '{b}'"""
    s = SerieChaves("operacoes", "h", "d", q, num=("exec_qt", "exec_preco", "exec_taxa", "exec_financeiro", "fees", "gerencial",
                                                   "resgate_total"), lote=60)
    return s.carregar({f: OPS_DESDE_DEB for f in fundos}, fim)


def deb3_ativos(pedidos, fim):
    def q(chaves, a, b):
        return f"""
            SELECT [date] AS d, codigo_IAM_ativo AS cod, preco_limpo AS pu, proventos AS pv, spread_cdi AS sp
            FROM VIEW_FUNDOS_DADOS_ATIVOS
            WHERE codigo_IAM_ativo IN ({chaves}) AND [date] >= '{a}' AND [date] < '{b}'"""
    s = SerieChaves("dados_ativos", "cod", "d", q, num=("pu", "pv", "sp"), lote=150)
    return s.carregar(pedidos, fim)


def deb3_indices(ini, fim):
    def q(chaves, a, b):
        return f"""
            SELECT [date] AS d, codigo_IAM_indice AS k, pnl_perc, preco_limpo, tipo_dado
            FROM FUNDOS_DADOS_INDICES
            WHERE codigo_IAM_indice IN ({chaves}) AND [date] >= '{a}' AND [date] < '{b}'"""
    s = SerieChaves("indices", "k", "d", q, num=("pnl_perc", "preco_limpo"), bloco_anos=3)
    df = s.carregar({"CDI": ini, "BRL_PTAXV_1": ini}, fim)
    df["of"] = df["tipo_dado"].astype(str).str.lower().ne("gerencial")
    df = df.sort_values(["k", "d", "of"]).drop_duplicates(["k", "d"], keep="last")
    cdi = df[df.k.eq("CDI") & df.d.le(fim)].set_index("d")["pnl_perc"].dropna().sort_index()
    ptax = df[df.k.eq("BRL_PTAXV_1") & df.d.le(fim)].set_index("d")["preco_limpo"].dropna().sort_index()
    return cdi, ptax


def deb2_moeda_fundos(hs, base):
    """{fundo: 'USD' | 'BRL' | ''} pela coluna moeda_fundo de VIEW_FUNDOS_POSICAO (últimos 10 dias até a data-base)."""
    out = {}
    if not hs:
        return out
    try:
        df = deb_sql(f"""
            SELECT codigo_IAM_fundo AS h, MAX(moeda_fundo) AS mf
            FROM VIEW_FUNDOS_POSICAO
            WHERE codigo_IAM_fundo IN ({lista(hs)}) AND {deb_periodo('[date]', pd.Timestamp(base) - pd.Timedelta(days=10), base)}
            GROUP BY codigo_IAM_fundo
        """)
    except Exception as e:
        log(f"   moeda dos fundos: falhou ({type(e).__name__}: {' '.join(str(e).split())[:100]})")
        return out
    for h, mf in zip(df["h"], df["mf"]):
        m = txt(mf).upper()
        out[txt(h)] = "USD" if "USD" in m else ("BRL" if "BRL" in m else "")
    return out


def deb2_nomes(hs):
    """Nome do fundo = VIEW_FUNDOS_CADASTRO_FUNDOS_LAST_VALUES, campo 'Nome', coluna valor_str."""
    out = {}
    for i in range(0, len(hs), 400):
        try:
            df = deb_sql("SELECT codigo_IAM_fundo, valor_str FROM VIEW_FUNDOS_CADASTRO_FUNDOS_LAST_VALUES "
                         f"WHERE campo = 'Nome' AND codigo_IAM_fundo IN ({lista(hs[i:i + 400])})")
        except Exception as e:
            log(f"   nomes dos fundos: falhou ({type(e).__name__}: {e}); usando o código")
            continue
        for c, v in zip(df.codigo_iam_fundo, df.valor_str):
            if txt(v):
                out[txt(c)] = txt(v)
    return out


def _f(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def _idsis(x):
    s = txt(x)
    if s in ("", "-"):
        return ""
    if s.isdigit():
        return s
    try:
        return str(int(float(s)))
    except (TypeError, ValueError, OverflowError):
        return s[:40]


def deb2_grupos(cods):
    """Grupo econômico = FUNDOS_CADASTRO_ATIVOS (formato longo), última linha de `grupo_economico`; se faltar,
    `grupo_economico_iam`, `grupo_economico_ce` e `issuer`. Devolve {código: texto}."""
    campos = ("grupo_economico", "grupo_economico_iam", "grupo_economico_ce", "issuer")
    ult = {}
    for i in range(0, len(cods), 300):
        try:
            df = deb_sql("SELECT codigo_IAM_ativo AS cod, campo, valor_str, date_change FROM FUNDOS_CADASTRO_ATIVOS "
                         f"WHERE codigo_IAM_ativo IN ({lista(cods[i:i + 300])}) AND campo IN ({lista(campos)}) "
                         "AND valor_str IS NOT NULL")
        except Exception as e:
            log(f"   grupo econômico: falhou ({type(e).__name__}: {e}); cada papel vira grupo próprio")
            return {}
        df["date_change"] = pd.to_datetime(df["date_change"], errors="coerce")
        for cod, campo, v, d in zip(df.cod, df.campo, df.valor_str, df.date_change):
            if not txt(v):
                continue
            k = (txt(cod).upper(), txt(campo))
            if k not in ult or (not pd.isna(d) and (pd.isna(ult[k][0]) or d >= ult[k][0])):
                ult[k] = (d, txt(v))
    out = {}
    for cod in cods:
        for campo in campos:
            if (cod, campo) in ult:
                out[cod] = ult[(cod, campo)][1]
                break
    return out


# ---------------- taxa ANBIMA de hoje em CDI+ / IPCA+ (mesma lógica do calculadora.py) ----------------
def _interp_ff(x, r, du):
    """Curva (du, taxa decimal) interpolada flat forward em du (igual ao calculadora.py)."""
    if du <= x[0]:
        return r[0]
    if du >= x[-1]:
        return r[-1]
    i = int(np.searchsorted(x, du, side="right")) - 1
    if x[i] == du:
        return r[i]
    a, b = math.log1p(r[i]) * x[i] / 252, math.log1p(r[i + 1]) * x[i + 1] / 252
    l_ = a + (b - a) * (du - x[i]) / (x[i + 1] - x[i])
    return math.expm1(l_ * 252 / du)


def _cdimais_do_pu(fl, pu):
    """CDI+ (decimal) que faz Σ vf / ((1+di)(1+t))^(du/252) = PU. fl = [(du, vf, di)]."""
    f = lambda t: sum(vf / ((1 + di) * (1 + t)) ** (du / 252) for du, vf, di in fl) - pu
    lo, hi = -0.9, 5.0
    if not (f(lo) >= 0 >= f(hi)):
        return None
    for _ in range(200):
        m = (lo + hi) / 2
        if f(m) > 0:
            lo = m
        else:
            hi = m
        if hi - lo < 1e-12:
            break
    return (lo + hi) / 2


def deb3_anbima(codigos, base):
    """{código: {"v": taxa (% a.a.), "idx": "CDI+"|"IPCA+", "fonte": ...}} na última data ANBIMA <= base.
    DI SPREAD -> CDI+ e IPCA SPREAD -> IPCA+ direto; DI PERCENTUAL e PREFIXADO -> CDI+ pelo PU ANBIMA, fluxos B3 e curva PRE."""
    out, info = {}, {"data": None, "n": 0, "conv": 0, "falha_conv": 0}
    cods = sorted({txt(c).upper() for c in codigos} - {""})
    if not cods:
        return out, info
    try:
        d = deb_sql("SELECT MAX(data_referencia) AS d FROM tbhh3003_anbima_debenture_mercado_secundario "
                    f"WHERE data_referencia <= '{sql_data(base)}' AND data_referencia >= '{sql_data(pd.Timestamp(base) - pd.Timedelta(days=15))}'")
        data = pd.Timestamp(d.iloc[0, 0]).strftime("%Y-%m-%d")
        info["data"] = data
        partes = [deb_sql("SELECT codigo_ativo AS cod, grupo, taxa_indicativa AS taxa, pu FROM tbhh3003_anbima_debenture_mercado_secundario "
                          f"WHERE data_referencia = '{data}' AND codigo_ativo IN ({lista(cods[i:i + 400])})") for i in range(0, len(cods), 400)]
        an = pd.concat(partes, ignore_index=True)
    except Exception as e:
        log(f"   ANBIMA: falhou ({type(e).__name__}: {' '.join(str(e).split())[:120]}); taxa de hoje só pelo spread_cdi")
        return out, info
    an["cod"] = an["cod"].map(txt).str.upper()
    an["grupo"] = an["grupo"].map(txt).str.upper()
    an["taxa"] = pd.to_numeric(an["taxa"], errors="coerce")
    an["pu"] = pd.to_numeric(an["pu"], errors="coerce")
    an = an.drop_duplicates("cod")
    conv = an[an.grupo.isin(["DI PERCENTUAL", "PREFIXADO"]) & an.pu.gt(0)]
    fl_por, curva = {}, None
    if len(conv):
        try:
            cl = conv.cod.tolist()
            fx = pd.concat([deb_sql("SELECT codigo_IAM_ativo AS cod, du, valor_futuro_fluxo AS vf FROM FUNDOS_DADOS_ATIVOS_FIXED_INCOME_FLUXO "
                                    f"WHERE date = '{data}' AND fonte_preco = 'B3' AND tipo_evento = 'AGRUP' AND codigo_IAM_ativo IN ({lista(cl[i:i + 400])})")
                            for i in range(0, len(cl), 400)], ignore_index=True)
            cv = deb_sql(f"SELECT dias_uteis_ate_vencimento AS du, taxa FROM FUNDOS_DADOS_CURVAS WHERE codigo_IAM_curva = 'PRE' AND date = '{data}'")
            cv = cv.apply(pd.to_numeric, errors="coerce").dropna().sort_values("du").drop_duplicates("du")
            curva = (cv["du"].to_numpy(float), (cv["taxa"] / 100).to_numpy(float)) if len(cv) else None
            fx["cod"] = fx["cod"].map(txt).str.upper()
            fx[["du", "vf"]] = fx[["du", "vf"]].apply(pd.to_numeric, errors="coerce")
            fx = fx[fx.du.gt(0)].dropna()
            fl_por = {c: g.sort_values("du") for c, g in fx.groupby("cod")}
        except Exception as e:
            log(f"   ANBIMA: fluxos/curva para converter %CDI e PRÉ falharam ({type(e).__name__}); esses ficam no spread_cdi")
    for r in an.itertuples(index=False):
        if r.grupo == "DI SPREAD" and pd.notna(r.taxa):
            out[r.cod] = {"v": float(r.taxa), "idx": "CDI+", "fonte": "ANBIMA"}
        elif r.grupo == "IPCA SPREAD" and pd.notna(r.taxa):
            out[r.cod] = {"v": float(r.taxa), "idx": "IPCA+", "fonte": "ANBIMA"}
        elif r.grupo in ("DI PERCENTUAL", "PREFIXADO") and curva is not None and r.cod in fl_por:
            g = fl_por[r.cod]
            fl = [(du, vf, _interp_ff(curva[0], curva[1], du)) for du, vf in zip(g["du"], g["vf"])]
            t = _cdimais_do_pu(fl, float(r.pu))
            if t is not None:
                out[r.cod] = {"v": t * 100, "idx": "CDI+", "fonte": "ANBIMA " + ("%CDI" if r.grupo == "DI PERCENTUAL" else "PRÉ") + " → CDI+"}
                info["conv"] += 1
            else:
                info["falha_conv"] += 1
    info["n"] = len(out)
    return out, info


def deb3_par(h, cod, ops, pos, dias_h, precos, prov, venc, fx, usd, fundo_usd, cal, base):
    """Eventos de fluxo (R$) de um fundo x papel, do 1º evento até a data-base, sem quebra. Devolve dict ou None.
    Evento = [data, t, valor R$, tipo, qtd, PU R$, inferido (0/1)].
    Quantidade: as operações entram pela DATA DA OPERAÇÃO e a posição diária (VIEW_FUNDOS_POSICAO) é conferida contra duas
    expectativas, a negociada (operações até o dia) e a liquidada (descontando o que ainda não liquidou). Conforme a view, a
    posição muda na negociação ou na liquidação; só vira 'sem operação' o que não bate com nenhuma das duas."""
    base = pd.Timestamp(base)
    cal64 = cal
    t_de = lambda d: max(int(np.searchsorted(cal64, np.datetime64(pd.Timestamp(d).date(), "D"), side="right")) - 1, 0)
    k_fx = (lambda d: fx(d)) if usd else (lambda d: 1.0)
    av, ev, excl = [], [], []
    # ---- posição observada (dias de carteira do fundo); papel ausente num dia de carteira = 0
    qobs, puobs = {}, {}
    if pos is not None and len(pos):
        for d, q, v, vb in zip(pos["d"], pos["q"], pos["v"], pos["vb"]):
            if q > TOL_QTD_DEB:
                qobs[d] = float(q)
                if usd:
                    p = (vb / q) * (fx(d) if fundo_usd else 1.0) if pd.notna(vb) and vb else np.nan
                else:
                    p = v / q if pd.notna(v) and v else np.nan
                if np.isfinite(p) and p > 0:
                    puobs[d] = float(p)
    dias_h = [d for d in dias_h if d <= base]
    dset = set(dias_h)
    serie = [qobs.get(d, 0.0) for d in dias_h]
    for i in range(1, len(serie) - 1):                       # buracos curtos com a mesma quantidade antes e depois
        if serie[i] == 0.0 and serie[i - 1] > 0:
            j = i
            while j < len(serie) and serie[j] == 0.0 and j - i < BURACO_MAX_DEB:
                j += 1
            if j < len(serie) and abs(serie[j] - serie[i - 1]) <= TOL_QTD_DEB and j - i <= BURACO_MAX_DEB:
                for k in range(i, j):
                    serie[k] = serie[i - 1]
                    qobs[dias_h[k]] = serie[i - 1]
    cob0 = dias_h[0] if dias_h else None
    pos_hoje = base in dset
    # ---- operações por data da operação
    por_op, pu_ops = {}, []
    for r in ops.itertuples(index=False):
        por_op.setdefault(r.dop, []).append(r)
        if r.qt > 0 and r.fin > 0:
            pu_ops.append((r.dop, r.fin * k_fx(r.dop) / r.qt))
    pu_ops.sort(key=lambda x: x[0])
    cands = [r.dop for r in ops.itertuples(index=False)] + [d for d, x in qobs.items() if x > TOL_QTD_DEB]
    if not cands:
        return None
    primeiro = min(cands)
    # ---- PU de referência (sempre em R$)
    pre = precos.dropna() if precos is not None else pd.Series(dtype=float)
    pre = pre[pre > 0]
    p_idx = pre.index.values.astype("datetime64[ns]") if len(pre) else np.array([], dtype="datetime64[ns]")

    def pu_dados(d, antes=False):
        if usd or not len(pre):
            return None
        i = int(np.searchsorted(p_idx, np.datetime64(pd.Timestamp(d)), side="left" if antes else "right")) - 1
        return float(pre.iloc[i]) if i >= 0 else None

    pos_dias = sorted(puobs)
    pos64 = np.array(pos_dias, dtype="datetime64[ns]")

    def pu_pos(d, antes=False):
        if not len(pos_dias):
            return None
        i = int(np.searchsorted(pos64, np.datetime64(pd.Timestamp(d)), side="left" if antes else "right")) - 1
        return puobs[pos_dias[i]] if i >= 0 else None

    def pu_em(d, antes=False):
        if not antes and d in puobs:
            return puobs[d]
        p = pu_pos(d, antes) if (cob0 is not None and d >= cob0) else None
        if p is None:
            p = pu_dados(d, antes)
        if p is None:
            p = pu_pos(d, antes)
        return p

    def pu_ultima_op(d):
        v = None
        for dd, p in pu_ops:
            if dd <= d:
                v = p
            else:
                break
        return v

    # ---- datas de saída sem operação fora da cobertura da posição (vencimento / fim do PU)
    saidas = set()
    if venc is not None and pd.notna(venc) and venc <= base and (cob0 is None or venc < cob0):
        saidas.add(pd.Timestamp(venc))
    if len(pre) and not usd:
        fim_pu = pre.index.max()
        lim = min(base, cob0) if cob0 is not None else base
        if fim_pu < lim - pd.Timedelta(days=5):
            saidas.add(fim_pu + pd.offsets.BDay(1))
    # ---- queda de PU sem provento: amortização não registrada em VIEW_FUNDOS_DADOS_ATIVOS (ex.: resgate antecipado)
    serie_pu = {}
    if not usd:
        serie_pu.update({d: float(v) for d, v in pre.items()})
    for d, v in puobs.items():
        serie_pu.setdefault(d, v)
    sp_dias = sorted(serie_pu)
    amort, quedas = {}, []
    for i in range(1, len(sp_dias)):
        a_, b_ = sp_dias[i - 1], sp_dias[i]
        if b_ <= primeiro or b_ > base or (b_ - a_).days > 7:
            continue
        pa, pb = serie_pu[a_], serie_pu[b_]
        pvb = (prov.get(b_) or 0.0) * k_fx(b_)
        unit = pa - pb - pvb
        qd = unit / pa if pa > 0 else 0.0
        if qd < QUEDA_PU_FLAG:
            continue
        if i + 1 < len(sp_dias) and (pa - serie_pu[sp_dias[i + 1]] - pvb) / pa < 0.8 * qd:      # não persistiu: ruído de marcação
            continue
        if qd >= QUEDA_PU_AMORT:
            amort[b_] = unit
        else:
            quedas.append((b_, qd))
    datas = (set(d for d in dias_h if d >= primeiro) | set(por_op) | {d for d in prov if primeiro < d <= base}
             | {d for d in saidas if d >= primeiro} | {d for d in amort if primeiro < d <= base})
    datas = sorted(d for d in datas if d <= base)
    q_t, teve_op, pend, pend_ops = 0.0, False, None, []
    n_aj = n_ini = n_saida = n_unc = n_am = n_fin0 = 0
    gap_n = gap_d = 0.0
    for d in datas:
        pv_i = None
        pvu = prov.get(d)
        if pvu and q_t > TOL_QTD_DEB:
            ev.append([d, t_de(d), q_t * pvu * k_fx(d), "Provento", q_t, pvu * k_fx(d), 0])
            pv_i = len(ev) - 1
        if d in amort and q_t > TOL_QTD_DEB:
            ev.append([d, t_de(d), q_t * amort[d], "Amortização (inferida: queda de PU sem provento)", q_t, amort[d], 1])
            n_am += 1
        for r in por_op.get(d, []):
            dflux = r.dop if FLUXO_DATA_DEB == "operacao" else r.dliq
            fin = r.fin * k_fx(dflux)
            if not (fin > 0):                                    # financeiro zerado/ausente na origem: valoriza ao PU
                p_f = pu_em(d, antes=True) or pu_ultima_op(d)
                fin = r.qt * p_f if p_f else 0.0
                n_fin0 += 1
            p_un = fin / r.qt if r.qt else None
            obs = ", ".join(x for x in ("entre fundos" if r.entre_fundos else "", ("primário " + r.primario) if r.primario else "") if x)
            rotulo_ = f" ({obs})" if obs else ""
            if r.tipo == "C":
                ev.append([dflux, t_de(dflux), -fin, "Compra" + rotulo_, r.qt, p_un, 0])
                q_t += r.qt
                pend_ops.append((r.dliq, r.qt))
                if fin > 0:
                    mk = puobs.get(d) or pu_em(d)
                    if mk:
                        gap_n += r.qt * mk
                        gap_d += fin
            else:
                cov = min(max(q_t, 0.0), r.qt)
                unc = r.qt - cov
                if unc > TOL_QTD_DEB:                           # venda de posição sem compra no histórico: custo desconhecido
                    ev.append([dflux, t_de(dflux), 0.0, "Venda de posição anterior ao 1º registro (custo desconhecido; fora da TIR)",
                               -unc, p_un, 0])
                    n_unc += 1
                if cov > TOL_QTD_DEB:
                    ev.append([dflux, t_de(dflux), fin * cov / r.qt, "Venda" + rotulo_, -cov, p_un, 0])
                    q_t -= cov
                    pend_ops.append((r.dliq, -cov))
            teve_op, pend = True, None
        if d in dset:
            pend_ops = [x for x in pend_ops if x[0] > d]
            qs = q_t - sum(s for _, s in pend_ops)               # quantidade liquidada
            qo = qobs.get(d, 0.0)
            if abs(qo - q_t) > TOL_QTD_DEB and abs(qo - qs) > TOL_QTD_DEB:
                base_q = q_t if abs(qo - q_t) <= abs(qo - qs) else qs
                diff = qo - base_q
                if qo <= TOL_QTD_DEB and base_q > TOL_QTD_DEB:   # saiu sem operação: vencimento / resgate
                    pu_p = pu_em(d, antes=True)
                    if pvu and pu_p and pvu * k_fx(d) >= 0.5 * pu_p:
                        val = 0.0
                    elif pu_p:
                        val = base_q * pu_p
                        if pv_i is not None:
                            ev[pv_i][2] = 0.0
                            ev[pv_i][3] = "Provento (já no PU da saída)"
                    else:
                        val = 0.0
                        excl.append("saída sem operação (vencimento/resgate) e sem PU de referência: valor desconhecido")
                    ev.append([d, t_de(d), val, "Vencimento/resgate (sem operação)", -base_q, pu_p, 0])
                    pend, n_saida = (len(ev) - 1, base_q), n_saida + 1
                elif q_t <= TOL_QTD_DEB and qo > TOL_QTD_DEB and pend is not None:  # voltou sem operação: une as duas pontas
                    ie, qe = pend
                    ev[ie][2], ev[ie][3] = 0.0, "Saída sem operação desfeita (voltou à carteira)"
                    if abs(qo - qe) > TOL_QTD_DEB:
                        p = pu_em(d)
                        if not p:
                            excl.append("ajuste de quantidade sem PU de referência")
                        ev.append([d, t_de(d), -(qo - qe) * (p or 0.0), "Ajuste s/ operação", qo - qe, p, 0])
                        n_aj += 1
                    pend = None
                else:
                    p = pu_em(d)
                    ini = q_t <= TOL_QTD_DEB and not teve_op and not ev
                    if not p:
                        excl.append("posição sem operação e sem PU de referência")
                    ev.append([d, t_de(d), -diff * (p or 0.0), "Posição inicial (sem operação)" if ini else "Ajuste s/ operação", diff, p, 0])
                    n_ini += ini
                    n_aj += (not ini)
                q_t += diff
        elif d in saidas and q_t > TOL_QTD_DEB:
            pu_p = pu_em(d, antes=True)
            if pvu and pu_p and pvu >= 0.5 * pu_p:
                val = 0.0
            elif pu_p:
                val = q_t * pu_p
                if pv_i is not None:
                    ev[pv_i][2] = 0.0
                    ev[pv_i][3] = "Provento (já no PU da saída)"
            else:
                val = 0.0
                excl.append("vencimento sem PU de referência: valor desconhecido")
            ev.append([d, t_de(d), val, "Vencimento/resgate (sem operação)", -q_t, pu_p, 0])
            n_saida += 1
            q_t = 0.0
    mtm = 0.0
    aberto = q_t > TOL_QTD_DEB
    if aberto:
        p = puobs.get(base) if pos_hoje else None
        fonte = "posição"
        if p is None:
            p = pu_em(base)
            fonte = "PU da VIEW_FUNDOS_DADOS_ATIVOS" if not usd else "último PU da posição"
            av.append(f"Sem posição em {base:%d/%m/%Y} na VIEW_FUNDOS_POSICAO: MTM = quantidade pelas operações x {fonte}.")
        if not p:
            excl.append("posição aberta sem PU de D-1: MTM indisponível")
        mtm = q_t * (p or 0.0)
        ev.append([base, t_de(base), mtm, "MTM D-1 (venda hipotética)", -q_t, p, 0])
    if n_ini:
        av.append("Posição já existia sem operação de compra no histórico: entrou ao PU marcado do 1º dia com posição.")
    if n_aj:
        av.append(f"{n_aj} variação(ões) de quantidade sem operação correspondente: entraram ao PU do dia.")
    if n_saida:
        av.append(f"{n_saida} saída(s) sem operação (vencimento/resgate): valor = quantidade x último PU antes da saída.")
    if n_unc:
        av.append(f"{n_unc} venda(s) de posição anterior ao 1º registro de operações (custo de aquisição desconhecido): "
                  "ficam fora da TIR, só aparecem no fluxo com valor zero.")
    if n_am:
        av.append(f"{n_am} amortização(ões) inferida(s): o PU caiu {QUEDA_PU_AMORT * 100:.0f}% ou mais em um dia sem provento "
                  "que explique (amortização/resgate antecipado). O caixa recebido foi estimado pela queda do PU; "
                  "pode ser desligado no botão acima.")
    if quedas:
        av.append("PU caiu 10-25% em um dia sem provento que explique (possível amortização ou marcação a mercado; não incluído): "
                  + ", ".join(f"{dq:%d/%m/%Y} (-{qd * 100:.0f}%)" for dq, qd in quedas[:4]) + ".")
    if n_fin0:
        av.append(f"{n_fin0} operação(ões) com financeiro zerado ou ausente na origem: valorizadas ao PU marcado.")
    gap = (gap_n / gap_d - 1) if gap_d > 0 else None
    if gap is not None and abs(gap) > LIMITE_GAP_DEB:
        av.append(f"Compras executadas {abs(gap) * 100:.1f}% {'abaixo' if gap > 0 else 'acima'} do PU marcado: a TIR inclui esse "
                  + ("ganho" if gap > 0 else "custo") + " de entrada; confirme o preço na origem.")
    ev.sort(key=lambda e: (e[1], e[0]))
    ev = [[sql_data(e[0]), int(e[1]), float(e[2]), e[3], _f(e[4]), _f(e[5]), int(e[6])] for e in ev]
    return {"ev": ev, "aberto": bool(aberto), "q": float(q_t) if aberto else 0.0, "mtm": float(mtm), "gap": gap, "av": av,
            "excl": "; ".join(dict.fromkeys(excl)), "n_ini": n_ini, "n_aj": n_aj, "n_saida": n_saida, "n_unc": n_unc,
            "n_am": n_am, "n_fin0": n_fin0, "n_queda": len(quedas)}


def monta_deb2(holders, datas, base, cdi):
    """Dados da caixa 'TIR de debêntures' da aba Trades. Falha aqui não derruba o painel: o HTML mostra o erro."""
    vazio = {"base": pd.Timestamp(base).strftime("%Y-%m-%d"), "F": [], "fundos": {}, "papeis": [], "falhas": [], "erro": "", "anbima": None}
    try:
        t_ini = perf_counter()
        ini_pos, fim = pd.Timestamp(datas[0]).normalize(), pd.Timestamp(base).normalize()
        hs_base = sorted({txt(h) for h in holders} - {""})
        extras = [f for f in FUNDOS_EXTRA_DEB if f not in hs_base]
        hs = sorted(set(hs_base) | set(extras))
        log(f"   fundos: {len(hs_base)} holders + {', '.join(extras) or 'nenhum extra'} · classes {', '.join(CLASSES_DEB)} · "
            f"operações desde {OPS_DESDE_DEB} · cache em {PASTA_TIR}")
        # 1) operações (todas as classes do fundo; o filtro de classe é feito aqui)
        ops_raw = deb3_ops(hs, fim)
        o = ops_raw.copy()
        o["cls"] = o["ativo"].map(txt).str.upper()
        o = o[o["cls"].isin(CLASSES_DEB_UP)].copy()
        o["dop"] = pd.to_datetime(o["d"]).dt.normalize()
        o["dliq"] = pd.to_datetime(o["dl"].replace("", np.nan), errors="coerce").dt.normalize().fillna(o["dop"])
        o = o[o["dop"].le(fim)]
        o["cod"] = o["cod"].map(txt).str.upper()
        o["h"] = o["h"].map(txt)
        o["tipo"] = o["tipo"].map(txt).str.upper()
        o = o[o["gerencial"].fillna(0) != 1]
        o["so"] = o["codigo_sistema_origem"].map(_idsis)
        o = o[~o.duplicated(subset=["so", "h", "cod", "tipo", "dop", "exec_qt", "exec_preco"])]
        o["qt"] = o["exec_qt"].abs()
        o["fin"] = o["exec_financeiro"].abs().where(o["exec_financeiro"].notna() & o["exec_financeiro"].abs().gt(0), o["qt"] * o["exec_preco"].abs())
        o["fin"] = o["fin"] + o["fees"].fillna(0.0) * np.where(o["tipo"].eq("C"), 1.0, -1.0)
        o = o[o["qt"].gt(0) & o["fin"].notna()]
        ef = pd.to_numeric(o["entre_fundos"], errors="coerce")
        o["entre_fundos"] = ~(o["entre_fundos"].map(txt).str.lower().isin(["", "-", "0", "0.0", "false", "n", "nao", "não"]) | (ef == 0))
        pr = o["primario"].map(txt)
        o["primario"] = pr.where(~pr.str.lower().isin(["", "nan", "none", "null", "0", "0.0"]), "")
        o["moeda"] = o["moeda"].map(txt).str.upper()
        log(f"   operações em {', '.join(CLASSES_DEB)}: {len(o):,} (de {len(ops_raw):,} do fundo) · 1º trade "
            + (f"{o['dop'].min():%d/%m/%Y}" if len(o) else "–"))
        # 2) posição diária (caches deb2_pos_* já existentes)
        pos = deb2_pos(hs_base, ini_pos, fim, extras)
        p = pos.copy()
        p["d"] = pd.to_datetime(p["d"]).dt.normalize()
        p["h"] = p["h"].map(txt)
        p["cod"] = p["cod"].map(txt).str.upper()
        for c in ("q", "v", "vb", "sp", "taxa", "md", "tx_emissao"):
            p[c] = pd.to_numeric(p[c], errors="coerce") if c in p.columns else np.nan
        if "moeda" not in p.columns:
            p["moeda"] = None
        p["q"] = p["q"].fillna(0.0)
        dias_f = {h: sorted(g["d"].unique()) for h, g in p[p.cod.eq("__DIA__")].groupby("h")}
        dias_f = {h: [pd.Timestamp(x) for x in v] for h, v in dias_f.items()}
        pp = p[p.cod.ne("__DIA__") & p.q.gt(TOL_QTD_DEB)].drop_duplicates(["h", "cod", "d"], keep="last")
        sem_base = sorted(h for h, v in dias_f.items() if v and v[-1] < fim - pd.Timedelta(days=10))
        # 3) universo de pares: operações + posição; fundo que tinha posição e parou antes da data-base fica de fora
        fora_ = set(sem_base)
        pares = sorted(k for k in (set(zip(o["h"], o["cod"])) | set(zip(pp["h"], pp["cod"]))) if k[0] not in fora_)
        set_pares = set(pares)
        prim = {}
        for (h, c), g in o.groupby(["h", "cod"]):
            prim[(h, c)] = g["dop"].min()
        for (h, c), g in pp.groupby(["h", "cod"]):
            prim[(h, c)] = min(prim.get((h, c), g["d"].min()), g["d"].min())
        d_ini = min(prim.values()) if prim else fim
        # 4) CDI, PTAX e dados dos ativos (PU, provento, spread_cdi) desde o 1º trade de cada papel
        cdi_l, ptax = deb3_indices(min(d_ini, ini_pos) - pd.Timedelta(days=10), fim)
        if cdi_l.empty:
            raise RuntimeError("sem CDI no período")
        cal = cdi_l.index.values.astype("datetime64[D]")
        vals = cdi_l.to_numpy(float)
        F = np.concatenate([[1.0], np.cumprod(1.0 + vals[1:])])
        p_idx, p_val = ptax.index.values.astype("datetime64[ns]"), ptax.to_numpy(float)
        fx = (lambda d: float(p_val[max(int(np.searchsorted(p_idx, np.datetime64(pd.Timestamp(d)), side="right")) - 1, 0)])) if len(ptax) else None
        ped_at = {}
        for (h, c), d0 in prim.items():
            if (h, c) in set_pares:
                ped_at[c] = min(ped_at.get(c, d0), d0) - pd.Timedelta(days=10)
        da = deb3_ativos({c: sql_data(d) for c, d in ped_at.items()}, fim)
        da["cod"] = da["cod"].map(txt).str.upper()
        precos = {c: g.set_index("d")["pu"].sort_index() for c, g in da.groupby("cod")}
        prov = {c: dict(zip(g["d"], g["pv"])) for c, g in da[da["pv"].gt(0)].groupby("cod")}
        sp_dados = {c: float(g.sort_values("d")["sp"].iloc[-1]) for c, g in da[da["sp"].notna() & da["sp"].ne(0)].groupby("cod")}
        # 5) atributos: grupo, nomes, moeda dos fundos, ANBIMA
        cods = sorted({c for _, c in pares})
        grupos = deb2_grupos(cods)
        usd_h = sorted(set(o.loc[o["moeda"].eq("USD"), "h"]) | set(pp.loc[pp["moeda"].map(txt).str.upper().eq("USD"), "h"]))
        mfundo = deb2_moeda_fundos(usd_h, fim) if usd_h else {}
        anb, anb_info = deb3_anbima(cods, fim)
        # 6) pares
        o_g = {k: g for k, g in o.groupby(["h", "cod"])}
        p_g = {k: g for k, g in pp.groupby(["h", "cod"])}
        papeis, falhas = [], []
        pg = Prog("TIR por fundo x papel", len(pares), "pares para calcular")
        for (h, c) in pares:
            try:
                og = o_g.get((h, c), o.iloc[:0])
                pg_ = p_g.get((h, c))
                ult_o = og.sort_values("dop").iloc[-1] if len(og) else None
                ult_p = pg_.sort_values("d").iloc[-1] if pg_ is not None and len(pg_) else None
                moeda = txt(ult_p["moeda"]).upper() if ult_p is not None and txt(ult_p["moeda"]) else (txt(ult_o["moeda"]) if ult_o is not None else "")
                usd = moeda == "USD"
                if usd and fx is None:
                    raise RuntimeError("PTAX indisponível para papel em US$")
                venc = pd.to_datetime(txt(ult_p["venc"]) if ult_p is not None and txt(ult_p["venc"]) else (txt(ult_o["venc"]) if ult_o is not None else ""), errors="coerce")
                r = deb3_par(h, c, og, pg_, dias_f.get(h, []), precos.get(c), prov.get(c, {}), venc, fx, usd,
                             mfundo.get(h, "") == "USD", cal, fim)
                if r is None:
                    continue
                if moeda not in ("", "BRL", "USD"):                      # só há PTAX: outra moeda não pode ser convertida em R$
                    r["excl"] = (r["excl"] + "; " if r["excl"] else "") + f"moeda {moeda} sem conversão para R$ (só BRL e USD)"
                n_dup = int(og.duplicated(subset=["dop", "tipo", "qt", "fin"]).sum()) if len(og) else 0
                if n_dup:
                    r["av"].append(f"{n_dup} operação(ões) idêntica(s) (mesma data, tipo, quantidade e financeiro) com códigos de origem "
                                   "diferentes: entraram todas; confira na origem se não é duplicidade.")
                r["n_dup"] = n_dup
                tk = txt(ult_p["tk"]) if ult_p is not None else ""
                tk = tk if tk and tk != "0" else (txt(ult_o["tk"]) if ult_o is not None and txt(ult_o["tk"]) not in ("", "0") else c)
                idx = txt(ult_p["idx"]) if ult_p is not None and txt(ult_p["idx"]) else (txt(ult_o["indexador"]) if ult_o is not None else "")
                cls = txt(ult_p["cls"]).upper() if ult_p is not None and txt(ult_p["cls"]) else (txt(ult_o["cls"]) if ult_o is not None else "")
                # taxas das operações (todas, compra e venda), ponderadas pelo financeiro em R$ (US$ x PTAX do dia da operação)
                fxo = (lambda d_: fx(d_)) if (usd and fx is not None) else (lambda d_: 1.0)
                fb = (og["fin"].to_numpy(float) * np.array([fxo(d_) for d_ in og["dop"]], dtype=float)) if len(og) else np.array([])
                tx_all = og["exec_taxa"].to_numpy(float) if len(og) else np.array([])
                eh_c = og["tipo"].eq("C").to_numpy() if len(og) else np.array([], dtype=bool)
                ok_tx = np.isfinite(tx_all) & (fb > 0)

                def _wavg(m_):
                    if not m_.any():
                        return None, 0.0
                    w_ = fb[m_]
                    return float((tx_all[m_] * w_).sum() / w_.sum()), float(w_.sum())
                txop, txd = _wavg(ok_tx)
                txc, fc = _wavg(ok_tx & eh_c)
                txv, fv = _wavg(ok_tx & ~eh_c)
                txop_idx = txt(og.loc[ok_tx, "indexador"].mode().iloc[0]) if ok_tx.any() and len(og.loc[ok_tx, "indexador"].mode()) else idx
                a = anb.get(c) or anb.get(txt(tk).upper())
                if a is None:
                    sp = _f(ult_p["sp"]) if ult_p is not None and _f(ult_p["sp"]) else sp_dados.get(c)
                    a = {"v": sp, "idx": "CDI+", "fonte": "spread_cdi"} if sp else None
                r.update({"key": f"{h}|{c}", "h": h, "cod": c, "tk": tk, "idx": idx, "cls": cls, "moeda": moeda or "BRL",
                          "venc": sql_data(venc) if pd.notna(venc) else "", "txop": txop, "txop_idx": txop_idx, "anb": a,
                          "txd": txd, "txc": txc, "txv": txv, "fc": fc, "fv": fv, "grupo_raw": grupos.get(c)})
                papeis.append(r)
            except Exception as e:
                falhas.append(f"{h} {c}: {type(e).__name__}: {' '.join(str(e).split())[:100]}")
            pg.ok()
        # grupo econômico: uma grafia por chave
        cont = {}
        for p_ in papeis:
            if p_["grupo_raw"]:
                cont.setdefault(norm(p_["grupo_raw"]), {}).setdefault(p_["grupo_raw"], 0)
                cont[norm(p_["grupo_raw"])][p_["grupo_raw"]] += 1
        canon = {k: sorted(v.items(), key=lambda kv: (-kv[1], kv[0]))[0][0] for k, v in cont.items()}
        for p_ in papeis:
            raw = p_.pop("grupo_raw")
            p_["grupo"] = canon[norm(raw)] if raw else p_["tk"]
            p_["ini"] = p_["ev"][0][0] if p_["ev"] else ""
        nomes = deb2_nomes(sorted({p_["h"] for p_ in papeis}))
        n_ab = sum(p_["aberto"] for p_ in papeis)
        log(f"   pares fundo x papel: {len(papeis)} ({n_ab} abertos) em {len({p_['h'] for p_ in papeis})} fundos"
            + (f" · fora (sem posição desde antes da data-base): {', '.join(sem_base)}" if sem_base else "")
            + f" · fora da TIR: {sum(1 for x in papeis if x['excl'])} · ANBIMA {anb_info['data'] or '–'}"
            + (f" · ⚠ {len(falhas)} par(es) com erro; ex.: {falhas[0]}" if falhas else ""))
        log(f"   TIR de debêntures pronta em {_fmt_t(perf_counter() - t_ini)}")
        for x in papeis:
            for k in ("n_ini", "n_aj", "n_saida", "n_unc", "n_am", "n_fin0", "n_queda", "n_dup"):
                x.pop(k, None)
        vazio.update({"F": [float(x) for x in F], "fundos": {h: nomes.get(h, h) for h in {x["h"] for x in papeis}},
                      "papeis": papeis, "falhas": falhas, "anbima": anb_info["data"]})
    except Exception as e:
        import traceback
        log(f"   ⚠ TIR DEB falhou: {type(e).__name__}: {e}")
        log("".join(traceback.format_exc().splitlines(True)[-4:]))
        vazio["erro"] = f"{type(e).__name__}: {e}"
    return vazio


def build(base):
    """dict `dados` do painel na data-base (dia útil do CDI)."""
    E = ETAPAS
    E.inicio("CDI e lista de fundos")
    cdi = carrega_cdi(base - pd.DateOffset(months=MESES_HIST + 1), base)
    datas = cdi.index[cdi.index > base - pd.DateOffset(months=MESES_HIST)]
    try:
        co = cotas_origem(datas[0], base)
        holders = sorted(({txt(h) for h in co.holder} - {""}) | set(FUNDOS))
    except Exception as e:
        log(f"   holders: falhou ({type(e).__name__}: {e}); usando só os comerciais")
        co, holders = None, sorted(FUNDOS)
    E.fim(f"data base {base:%d/%m/%Y} · {len(datas)} dias úteis ({MESES_HIST} meses) · {len(FUNDOS)} comerciais + {len(holders) - len(FUNDOS)} holders")
    E.inicio("Posições (explodida)")
    anteriores = cdi.index[cdi.index < datas[0]]
    pos = carrega_posicoes(list(FUNDOS), ([anteriores[-1]] if len(anteriores) else []) + list(datas))
    pos_pnl = pos                                   # com o dia anterior (PnL e explorador); pos = só os dias do painel
    pl = pl_fundos(pos)
    pos = pos.take(np.flatnonzero(pos.date.isin(datas).to_numpy()))
    E.fim(f"{len(pos):,} linhas")
    E.inicio("Cadastro de ativos")
    cad = cadastro(base)
    E.fim()
    E.inicio("Termos")
    deltas = termos(pos, datas, base, holders, pl, cad, co)
    if len(deltas):
        pos = pd.concat([pos, deltas], ignore_index=True)
    E.fim()
    E.inicio("Cotas oficiais")
    ret = retorno_fundo(pos, carrega_cotas(list(FUNDOS), datas[0], base), cdi, datas)
    E.fim()
    E.inicio("Trades")
    trades = carrega_trades(datas[0], base, holders)
    trades = trades[~trades.codigo_iam_ativo.astype(str).str.upper().str.match(r"COT(?:SE|MZ)_")].copy()
    trades["setor"] = trades.codigo_iam_ativo.map(pos[["date", "codigo_IAM_ativo", "setor_iam"]].sort_values("date")
                                                  .groupby("codigo_IAM_ativo").setor_iam.last())
    padroniza_grupos(pos, trades, cad, pos_pnl)
    E.fim(f"{len(trades):,} operações")
    E.inicio("Ativos por fundo")
    didx = {d: i for i, d in enumerate(datas)}
    ratings = sorted({txt(r) for r in pos.rating_itau.unique()} - {""}, key=ordem_rating)
    ridx = {r: i for i, r in enumerate(ratings)}
    try:
        prov = carrega_proventos(datas)
    except Exception as e:
        log(f"   proventos: falhou ({type(e).__name__}); pv = 0")
        prov = None
    F, FO, RC = [], {}, {}
    for cod, nome in FUNDOS.items():
        pf = pos[pos.codigo_IAM_fundo == cod]
        if pf.empty:
            log(f"   ⚠ {nome}: sem posições, fora do painel")
            continue
        at = ativos_fundo(pf[~pf.categoria.isin(FORA)], didx, ridx, prov)
        fo = pf[pf.categoria.isin(FORA)]
        FO[cod] = rnd(fo.groupby("date")["PnL Hedgeado"].sum().reindex(datas, fill_value=0).to_numpy(float) * 1e4, 4)   # despesas, CPR, hedge órfão
        RC[cod] = rnd(ret[ret.codigo_IAM_fundo == cod].set_index("date")["pnl_calc"].reindex(datas).to_numpy(float) * 1e4, 4)
        tot = pf.groupby("date").perc_nav.sum()
        d0 = tot[tot.abs() > 1e-9].index.min()
        rts = sorted({r for a in at for r in ([a["rt"]] if isinstance(a["rt"], int) else a["rt"])})
        F.append({"cod": cod, "nome": nome, "ativos": at, "ratings": rts,
                  "ini": didx.get(d0, 0) if pd.notna(d0) else 0,
                  "ret": rnd(ret[ret.codigo_IAM_fundo == cod].set_index("date")["pnl_usado"].reindex(datas).values * 1e4, 4)})
    fidx = {f["cod"]: i for i, f in enumerate(F)}
    E.fim(" · ".join(f"{f['nome']} {len(f['ativos'])}" for f in F))
    E.inicio("TIR de debêntures")
    deb2 = monta_deb2(holders, datas, base, cdi)
    E.fim(f"{len(deb2['papeis'])} pares fundo x papel" + (" · ERRO: " + deb2["erro"] if deb2["erro"] else ""))
    E.inicio("Explorador de trades")
    tf = trades[trades.fundo_comercial.isin(fidx) & trades.date_operacao.isin(didx)]
    num = lambda v: float(v) if pd.notna(v) and np.isfinite(v) else None
    # operacoes: uma linha por trade (look-through); sp/antes/depois ficam nulos (spread do trade não é calculado)
    O = [{"id": i, "d": int(didx[r.date_operacao]), "liq": sql_data(r.date_liquidacao) if pd.notna(r.date_liquidacao) else None,
          "fi": int(fidx[r.fundo_comercial]), "holder": txt(r.holder), "cod": txt(r.codigo_iam_ativo).upper(),
          "tk": txt(r.ticker_vencimento).split(" - ")[0], "n": txt(r.ticker_vencimento),
          "g": txt(r.grupo_economico_iam, "Sem grupo"), "s": txt(r.setor, "Sem setor"), "c": txt(r.categoria, "Sem categoria"),
          "side": txt(r.tipo), "ix": txt(r.indexador), "tx": num(r.exec_taxa),
          "fin": num(r.financeiro / 1e6) if pd.notna(r.financeiro) else None, "sp": None, "antes": None, "depois": None,
          "mercado": txt(r.mercado), "par": txt(r.par_interno), "moeda": txt(r.moeda_ativo).upper(),
          "qt_origem": num(r.exec_qt), "qt_atr": num(r.quantidade_atr), "fin_origem": num(r.financeiro_origem),
          "fracao_interna": num(r.fracao_interna)}
         for i, r in enumerate(tf.itertuples(index=False))]
    # T: trades somados por fundo, dia, papel e lado
    T = []
    if len(tf):
        tf = tf.assign(aw=tf.financeiro.abs().fillna(0))
        v = pd.to_numeric(tf.exec_taxa, errors="coerce")
        tf = tf.assign(txw=v * tf.aw, txw_n=np.where(v.notna(), tf.aw, 0))
        k = ["fundo_comercial", "date_operacao", "ticker_vencimento", "tipo"]
        g = (tf.groupby(k, as_index=False, dropna=False)
               .agg(cod=("codigo_iam_ativo", "first"), cat=("categoria", "first"), gr=("grupo_economico_iam", "first"),
                    se=("setor", "first"), ss=("subsetor_iam", "first"), ix=("indexador", "first"),
                    pr=("primario", "first"), pl=("percentual_pl", "sum"), txw=("txw", "sum"), txn=("txw_n", "sum")))
        g["fin"] = soma1(tf, k, "financeiro", dropna=False).to_numpy()
        g = g[g.pl.notna() & g.pl.ne(0)]
        r4 = lambda v: None if v is None or not np.isfinite(v) else round(float(v), 4)
        for r in g.itertuples(index=False):
            T.append([didx[r.date_operacao], fidx[r.fundo_comercial], txt(r.ticker_vencimento), txt(r.cod), txt(r.tipo),
                      txt(r.cat, "-"), txt(r.gr, "-"), txt(r.se, "Sem setor"), txt(r.ss, "-"), txt(r.ix, "-"),
                      r4(r.txw / r.txn if r.txn else np.nan), txt(r.pr, "-"), round(float(r.pl) * 100, 4),
                      round(float(r.fin) / 1e6, 4) if pd.notna(r.fin) else 0.0, None, None, None,
                      rotulo(r.gr, venc_de(r.ticker_vencimento), r.cod, txt(r.ticker_vencimento).split(" - ")[0], r.cat)])
    plw = pl[pl.codigo_IAM_fundo.isin(fidx)].pivot(index="date", columns="codigo_IAM_fundo", values="pl_fundo").reindex(datas)
    PL = {c: rnd(plw[c].values / 1e6, 9) if c in plw else [None] * len(datas) for c in fidx}
    det = detalhe_posicao(pos, datas, didx, fidx, ridx)
    expl = explorador(pos, didx, fidx, pos_pnl, trades, pl)
    E.fim(f"{len(expl['series']):,} séries · {len(T):,} linhas de trades")
    E.inicio("Marcação ANBIMA e eventos")
    cods = {norm(s["cod"]): s["cod"].upper() for s in expl["series"]} | {norm(o["cod"]): o["cod"] for o in O}
    ANB = {}
    try:
        an = carrega_anbima(datas)
        an = an[an.cod.map(norm).isin(cods)]
        an = an.assign(i=an.data_referencia.map(didx)).dropna(subset=["i"]).drop_duplicates(["cod", "i"], keep="last").sort_values(["cod", "i"])
        r = lambda v, n: None if pd.isna(v) else round(float(v), n)
        ANB = {c: [[int(x.i), r(x.taxa, 4), r(x.pu, 6), r(x.pp, 4)] for x in g.itertuples(index=False)] for c, g in an.groupby("cod")}
    except Exception as e:
        log(f"   ANBIMA diária: falhou ({type(e).__name__}: {' '.join(str(e).split())[:100]})")
    FL = {c: v for c, v in carrega_fluxo(base).items() if norm(c) in cods}
    E.fim(f"{len(ANB)} papéis com marca · {len(FL)} com eventos em 3 meses")
    CAD = [[r.cod, txt(r.tk), txt(r.grupo, "Sem grupo"), txt(r.setor, "Sem setor"), txt(r.cat, "-"), txt(r.idx),
            None if pd.isna(r.sp) else round(float(r.sp), 3), None if pd.isna(r.du) else round(float(r.du), 3), txt(r.venc),
            rotulo(r.grupo, r.venc, r.cod, r.tk, "COLLATERAL" if getattr(r, "col", False) is True else r.cat)]
           for r in cad.itertuples(index=False)] if len(cad) else []
    return {"gerado": pd.Timestamp.now().strftime("%d/%m/%Y %H:%M"), "base": base.strftime("%Y-%m-%d"),
            "datas": [d.strftime("%Y-%m-%d") for d in datas], "cdi": rnd(cdi.reindex(datas).values * 1e4, 4),
            "ratings": ratings, "ordem": ORDEM, "fundos": F, "fator": FATOR_LIQUIDO,
            "gd": {c: [pl_ / 1e6, tx] for c, (pl_, tx) in PARAM_GD.items()},
            "T": T, "pl": PL, "det": det, "cad": CAD, "explorador": expl, "operacoes": O, "deb2": deb2,
            "referencia_trades": {}, "cdi_referencia": rnd(cdi.reindex(datas).values, 12),
            "anb": ANB, "fluxo": FL, "fora": FO, "ret_calc": RC, "limites": LIMITES}


# ----------------------------- HTML -----------------------------
def plotly_js():
    try:
        from plotly.offline import get_plotlyjs
        return get_plotlyjs()
    except Exception:
        f = DADOS / "attribution" / "plotly.min.js"
        if f.exists():
            return f.read_text(encoding="utf-8")
        log("ATENÇÃO: instale o plotly (pip install plotly); sem ele os gráficos ficam vazios.")
        return ""


def escreve_pagina(arq, dados):
    """HTML único. Dados em JSON gzip + base64 (o navegador descompacta: arquivo ~3x menor, mesmos números).
    As séries diárias do explorador de trades vão num bloco à parte, lido só quando a aba Trades ou a gaveta precisam."""
    D = limpo(dados)
    ex = D.get("explorador") or {}
    ser = ex.get("series") or []
    arrays = [{k: v for k, v in x.items() if isinstance(v, list)} for x in ser]
    if ser:
        D["explorador"] = {**ex, "series": [{k: v for k, v in x.items() if not isinstance(v, list)} for x in ser]}
    z = lambda o: base64.b64encode(gzip.compress(json.dumps(o, ensure_ascii=False, separators=(",", ":")).encode("utf-8"), 6, mtime=0)).decode("ascii")
    a, resto = HTML.split("/*PLOTLY*/", 1)
    b, resto = resto.split("/*DADOS*/", 1)
    c, d = resto.split("/*EXPL*/", 1)
    with open(arq, "w", encoding="utf-8") as f:
        for parte in (a, plotly_js().replace("</script", "<\\/script"), b, z(D), c, z(arrays), d):
            f.write(parte)


# ----------------------------- cache antigo -> v5 -----------------------------
def converte_cache():
    """Uma vez, sem SQL: pastas antigas (.pkl por mês com {dia: df} ou {"dias", "df"}, cadastro, tir_v3 csv.gz) -> v5.
    O cache antigo não é alterado. Posições só se o SQL_POSICAO for o mesmo que gerou o cache antigo."""
    ren = {"cdi_v1_mensal": "cdi", "ptax_v1_mensal": "ptax", "trades_v8_mensal": "trades", "cadastro_mensal": "cadastro",
           "pos_v4_mensal": f"pos_{H_POS_V4}" if H_POS == H_POS_V4 else None}
    for sub in sorted(p for p in CACHE.iterdir() if p.is_dir() and p != V5 and "_backup_" not in p.name):
        nome = ren.get(sub.name, re.sub(r"^cotas_oficiais_v1_(\w+)_mensal$", r"cotas_\1", sub.name))
        if sub.name == "tir_v3":
            for f in sub.glob("*.csv.gz"):
                grava(pd.read_csv(f, dtype=str, keep_default_na=False), PASTA_TIR / f.name[:-7])
                (PASTA_TIR / f"{f.name[:-7]}.json").write_bytes(f.with_name(f.name[:-7] + ".json").read_bytes())
            log(f"tir_v3 -> {PASTA_TIR}")
            continue
        if not nome or not (nome.startswith(("cdi", "ptax", "trades", "cadastro", "pos_", "cotas_", "deb2_pos_"))):
            log(f"{sub.name}: ignorada" + (" (SQL_POSICAO mudou: as posições voltam do SQL)" if sub.name == "pos_v4_mensal" else ""))
            continue
        n = 0
        for f in sorted(sub.glob("????-??.pkl")):
            x = pd.read_pickle(f)
            if isinstance(x, dict) and "df" in x:             # cache_mensal: {"dias", "df"}
                df, dias = (x["df"] if x["df"] is not None else pd.DataFrame(columns=["d"])), x["dias"]
            elif isinstance(x, dict):                           # cache diário: {dia: df}
                dias = sorted(x)
                cheios = [x[d] for d in dias if len(x[d])]
                df = pd.concat(cheios, ignore_index=True) if cheios else (x[dias[0]] if dias else pd.DataFrame())
            else:
                df, dias = x, None
            if dias is not None:
                df.attrs = {"dias": sorted(pd.Timestamp(d).strftime("%Y-%m-%d") for d in dias)}
            grava(df, V5 / nome / f.stem)
            n += 1
        log(f"{sub.name}: {n} mês(es) -> v5/{nome}")
    log("Conversão concluída (nada foi apagado).")



# ----------------------------- página (HTML/CSS/JS; /*PLOTLY*/ e /*DADOS*/ preenchidos em escreve_pagina) -----------------------------
HTML = r"""<!doctype html><html lang="pt-BR"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Painel de Attribution — nossos fundos</title>
<style>
:root{--navy:#1F2A4D;--navyl:#1F2A4D;--lar:#EC7000;--lars:#FDF0E3;--bg:#F6F7FA;--card:#FFFFFF;--line:#E3E6EE;--tx:#16191F;--mu:#5F6779;--pos:#1F7A4D;--neg:#B42318;--warn:#A86400;--cdi:#8A93A6;--blue:#0072B2;--bar:#1F2A4D;--hov:#F1F3F8;--gry:#C3C8D4;--fz:1}
[data-theme=dark]{color-scheme:dark;--navy:#C9D3EE;--navyl:#8FA3D9;--lar:#FF8A1F;--lars:#3A2612;--bg:#0E1424;--card:#161E33;--line:#26304A;--tx:#E7EBF3;--mu:#98A2B8;--pos:#4CCB8F;--neg:#F0807C;--warn:#E0A94A;--cdi:#7F89A0;--blue:#56B4E9;--bar:#0B1020;--hov:#1C2640;--gry:#3E4966}
*{box-sizing:border-box}
html{scroll-padding-top:120px}
body{margin:0;font:12.5px/1.45 "Segoe UI",system-ui,-apple-system,Roboto,Arial,sans-serif;color:var(--tx);background:var(--bg);font-variant-numeric:tabular-nums}
button,input,select{font:inherit;color:inherit}
#top{position:sticky;top:0;z-index:30;background:var(--bar);color:#fff;border-bottom:3px solid var(--lar)}
#top .in{max-width:1440px;margin:0 auto;padding:8px 20px 6px;display:flex;flex-wrap:wrap;gap:8px 12px;align-items:center}
#top h1{font-size:16px;font-weight:600;margin:0;white-space:nowrap}
#top h1 b{color:var(--lar);font-weight:600}
.tbtn,#top select,#top input{background:rgba(255,255,255,.08);border:1px solid rgba(255,255,255,.22);color:#fff;border-radius:6px;padding:4px 9px;cursor:pointer}
#top select option{color:#16191F}
#top input::placeholder{color:#c8cde0}
.tl{font-size:11px;color:#c8cde0;display:flex;align-items:center;gap:6px}
.seg{display:inline-flex;border:1px solid rgba(255,255,255,.22);border-radius:6px;overflow:hidden}
.seg span{padding:4px 7px;cursor:pointer;font-size:11.5px;color:#dfe3ee;user-select:none}
.seg span.on{background:var(--lar);color:#fff;font-weight:600}
.seg span+span{border-left:1px solid rgba(255,255,255,.12)}
#fnome{color:var(--lar);font-weight:600}
.pop{position:relative}
.pp{position:absolute;top:calc(100% + 6px);left:0;background:var(--card);color:var(--tx);border:1px solid var(--line);border-radius:10px;box-shadow:0 12px 30px rgba(0,0,0,.25);padding:10px;min-width:300px;display:none;z-index:50}
.pp.on{display:block}
.pp input[type=text]{width:100%;padding:5px 8px;border:1px solid var(--line);border-radius:6px;background:var(--bg);color:var(--tx)}
.pp .fl{max-height:320px;overflow:auto;margin-top:6px}
.pp .fr{display:flex;align-items:center;gap:8px;padding:4px 6px;border-radius:6px}
.pp .fr:hover{background:var(--hov)}
.pp .fr .nm{flex:1;cursor:pointer}
.pp .fr.pri .nm{color:var(--lar);font-weight:600}
.pp .ft{display:flex;gap:6px;margin-top:8px;border-top:1px solid var(--line);padding-top:8px}
.srch{position:relative;margin-left:auto}
#q{width:170px}
#qres{position:absolute;right:0;top:calc(100% + 6px);width:380px;background:var(--card);color:var(--tx);border:1px solid var(--line);border-radius:10px;box-shadow:0 12px 30px rgba(0,0,0,.25);display:none;z-index:50;max-height:420px;overflow:auto}
#qres.on{display:block}
#qres div{padding:7px 12px;cursor:pointer;display:flex;justify-content:space-between;gap:10px}
#qres div.sel,#qres div:hover{background:var(--hov)}
#qres small{color:var(--mu)}
#tabs{max-width:1440px;margin:0 auto;padding:0 20px;display:flex;gap:4px}
#tabs a{padding:7px 12px 6px;color:#c8cde0;cursor:pointer;font-weight:600;border-bottom:3px solid transparent;margin-bottom:-3px}
#tabs a.on{color:#fff;border-color:var(--lar)}
main{max-width:1440px;margin:0 auto;padding:20px 20px 60px}
section.sl{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:20px 24px;margin-bottom:32px}
.eb{font-size:11px;letter-spacing:.08em;text-transform:uppercase;color:var(--lar);font-weight:600;display:flex;align-items:center;gap:8px;cursor:pointer;user-select:none}
.eb .rng{color:var(--mu);font-weight:400;letter-spacing:.02em;text-transform:none}
.eb .tg{color:var(--mu);width:10px}
.take{font-size:15px;margin:6px 0 18px;color:var(--tx);max-width:110ch}
.take b{color:var(--navy)}
section.closed .sb,section.closed .take{display:none}
.g2{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:16px}
.g3{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:16px}
@media(max-width:1150px){.g2,.g3{grid-template-columns:1fr}}
.card{border:1px solid var(--line);border-radius:10px;padding:12px 14px;min-width:0;margin-bottom:16px;background:var(--card)}
.g2>.card,.g3>.card{margin-bottom:0}
.g2+.card,.g2+.g2,.card+.g2,.g3+.card{margin-top:16px}
.card h3{font-size:13px;font-weight:600;margin:0 0 8px;display:flex;align-items:center;gap:8px;min-height:24px}
.card h3 .tools{margin-left:auto;display:flex;gap:6px;align-items:center;font-weight:400;font-size:11.5px;flex-wrap:wrap}
.info{color:var(--mu);cursor:help;font-weight:400}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(165px,1fr));gap:16px;margin-bottom:16px}
.kpi{border:1px solid var(--line);border-left:3px solid var(--line);border-radius:10px;padding:10px 14px;min-width:0}
.kpi.p{border-left-color:var(--lar)}
.kpi .l{font-size:11px;text-transform:uppercase;letter-spacing:.04em;color:var(--mu)}
.kpi .v{font-size:24px;font-weight:600;line-height:1.25;white-space:nowrap}
.kpi .s{font-size:11.5px;color:var(--mu)}
.tw{overflow:auto;max-height:72vh}
table.t{width:100%;border-collapse:collapse;font-size:calc(12.5px*var(--fz))}
table.t th{background:var(--bg);color:var(--mu);font-size:.88em;font-weight:600;text-transform:uppercase;letter-spacing:.04em;text-align:right;padding:6px 8px;border-bottom:2px solid var(--navyl);position:sticky;top:0;z-index:4;cursor:pointer;white-space:normal;user-select:none;vertical-align:bottom}
table.t th .un{text-transform:none;letter-spacing:0;font-weight:400;white-space:nowrap}
table.t.ns th{cursor:default}
table.t td{padding:0 8px;height:2.4em;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap}
table.t .l{text-align:left}
table.t td.l{max-width:280px;overflow:hidden;text-overflow:ellipsis}
table.t tbody tr:hover td{background:var(--hov)}
table.t tr.tot td{font-weight:600;border-top:1.5px solid var(--navyl)}
table.t tr.grp td{font-weight:600;color:var(--navy);background:var(--bg)}
table.t tr.res td{color:var(--mu)}
table.t tr.cl{cursor:pointer}
table.t tr.mut td{color:var(--mu)}
table.t tr.det>td{white-space:normal;text-align:left;padding:10px;background:var(--bg)}
table.t td input{width:90px;text-align:right;padding:1px 4px;border:1px solid var(--line);border-radius:4px;background:var(--card)}
.pbar{background:linear-gradient(90deg,color-mix(in srgb,var(--lar) 25%,transparent) var(--p),transparent var(--p));}
.pos{color:var(--pos)}.neg{color:var(--neg)}.mu{color:var(--mu)}.warn{color:var(--warn)}
.est{border-bottom:1px dotted var(--warn);color:var(--warn);cursor:help}
a.lk{color:var(--navy);text-decoration:none;border-bottom:1px dotted var(--mu);cursor:pointer}
a.lk:hover{color:var(--lar);border-color:var(--lar)}
.btn{border:1px solid var(--line);background:var(--card);border-radius:6px;padding:3px 9px;cursor:pointer;color:var(--mu);font-weight:600;font-size:11.5px}
.btn:hover{border-color:var(--navyl);color:var(--navy)}
.btn.on{background:var(--navyl);border-color:var(--navyl);color:var(--card)}
.btn.sm{padding:2px 7px;font-size:10.5px}
select.sel,input.sel{border:1px solid var(--line);background:var(--card);border-radius:6px;padding:2px 6px;font-size:11.5px}
.ctl{display:flex;flex-wrap:wrap;gap:6px;align-items:center;margin-bottom:10px;font-size:11.5px;color:var(--mu)}
.foot{color:var(--mu);font-size:11px;margin:6px 0 0}
.chip{display:inline-flex;align-items:center;gap:5px;border:1px solid var(--line);border-radius:12px;padding:2px 9px;font-size:11.5px;color:var(--mu);margin:0 4px 4px 0;white-space:nowrap}
.chip.on{border-color:var(--lar);color:var(--lar);font-weight:600}
.chip.cl{cursor:pointer}
.dot{width:8px;height:8px;border-radius:50%;display:inline-block;background:var(--lar)}
details.ms{position:relative;display:inline-block}
details.ms summary{list-style:none;cursor:pointer;border:1px solid var(--line);border-radius:6px;padding:2px 8px;background:var(--card);font-size:11.5px}
details.ms .op{position:absolute;right:0;z-index:9;background:var(--card);border:1px solid var(--line);border-radius:8px;padding:8px 12px;max-height:300px;overflow:auto;min-width:190px;box-shadow:0 6px 18px rgba(0,0,0,.15)}
details.ms label{display:block;padding:2px 0;white-space:nowrap;color:var(--tx)}
details.more>summary{cursor:pointer;color:var(--navy);font-weight:600;margin:8px 0}
.ch{width:100%}
.empty{color:var(--mu);font-size:12px;padding:20px 0;text-align:center}
.lst{margin:0;padding:0;list-style:none}
.lst li{padding:6px 0;border-bottom:1px solid var(--line);display:flex;gap:10px;align-items:baseline}
.lst li .n{min-width:46px;text-align:right;font-weight:600}
.flag{display:inline-block;min-width:16px;text-align:center;color:var(--warn);cursor:help}
.form{font-family:Consolas,"Cascadia Mono",monospace;font-size:12px;background:var(--bg);border-radius:6px;padding:2px 6px}
.kp{display:flex;flex-wrap:wrap;gap:16px;margin:2px 0 8px;font-size:12px}.kp b{font-size:14px}
.mini{font-size:10px;color:var(--mu);display:block;font-weight:400}
#dim{position:fixed;inset:0;background:rgba(10,15,30,.35);z-index:39;display:none}
#dim.on{display:block}
#drw{position:fixed;top:0;right:0;height:100vh;width:min(780px,100%);background:var(--card);box-shadow:-10px 0 30px rgba(0,0,0,.28);transform:translateX(105%);transition:transform .16s ease-out;z-index:40;overflow-y:auto;padding:18px 24px 40px}
#drw.on{transform:none}
.dh{display:flex;gap:12px;align-items:flex-start}
.dh h2{margin:2px 0 2px;font-size:20px;font-weight:600;color:var(--navy)}
.dh .nav{margin-left:auto;display:flex;gap:6px}
.ds{margin-top:22px}
.ds>h4{font-size:11px;letter-spacing:.08em;text-transform:uppercase;color:var(--lar);margin:0 0 8px;font-weight:600}
.back{color:var(--navy);cursor:pointer;font-size:11.5px}
#hsub{margin-left:auto;align-self:center;font-size:11px;color:#c8cde0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;padding-left:16px}
.sep{display:inline-block;width:1px;height:18px;background:var(--line);margin:0 6px}
input.num{width:62px}
.lst.tx li{display:block}
.chip .dot{width:9px;height:9px}
h4.sub4{font-size:11px;letter-spacing:.06em;text-transform:uppercase;color:var(--mu);margin:14px 0 4px;font-weight:600}
.dwide{position:sticky;left:0;z-index:0;width:calc(min(1400px,100vw) - 120px)}
@media print{#top,#drw,#dim,.tools,.ctl{display:none!important}section.sl{break-inside:avoid;page-break-after:always;border:0}section.closed .sb{display:block}body{background:#fff}}
#top .in{padding:9px 20px 4px}
.ttl{display:flex;flex-direction:column;min-width:0;gap:1px}
#hsub{margin:0;padding:0;font-size:11px;color:#c8cde0;white-space:normal}
#hsub .nb{color:#FFC680;cursor:pointer;border-bottom:1px dotted #FFC680;text-decoration:none}
#nav{max-width:1440px;margin:0 auto;padding:0 20px;display:flex;align-items:flex-end;gap:6px 16px;flex-wrap:wrap}
#nav #tabs{margin:0;padding:0;max-width:none}
#per{margin-left:auto;display:flex;align-items:center;gap:6px;padding:0 0 7px;font-size:11px;color:#c8cde0;flex-wrap:wrap}
#per input[type=date]{padding:2px 6px;color-scheme:dark;cursor:text}
#fsel{display:flex;flex-wrap:wrap;gap:6px;align-items:center;margin:0 0 16px;font-size:11.5px}
.fchip{border:1px solid var(--line);background:var(--card);border-radius:14px;padding:3px 12px;cursor:pointer;font-weight:600;color:var(--mu);user-select:none}
.fchip:hover{border-color:var(--navyl);color:var(--navy)}
.fchip.on{background:var(--navyl);border-color:var(--navyl);color:var(--card)}
.fund{margin-bottom:28px}
.fund>h2{font-size:21px;font-weight:600;color:var(--navy);margin:2px 0 0;padding-bottom:6px;border-bottom:2px solid var(--lar);display:flex;align-items:baseline;gap:12px}
.fund>h2 .rng,.rng{font-size:12px;color:var(--mu);font-weight:400}
.take{font-size:14px;margin:10px 0 12px}
.kpis.sm{grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:12px;margin-bottom:16px}
.kpis.sm .kpi{padding:8px 12px}.kpis.sm .kpi .v{font-size:19px}
.cxb>h3{cursor:pointer;user-select:none}
.tgl::before{content:"▾";color:var(--mu);font-size:10px}
.cxb.fechado .tgl::before,details.lz:not([open]) .tgl::before{content:"▸"}
.cxb.fechado>.cb{display:none}
.cxb.fechado>h3{margin:0}
details.lz>summary{list-style:none;cursor:pointer}
details.lz>summary::-webkit-details-marker{display:none}
details.lz>summary h3{margin:0}
details.lz[open]>summary h3{margin-bottom:8px}
details.lz:not([open]){padding:9px 14px}
details.lz:not([open]) h3{color:var(--mu)}
.card .card{border-style:dashed;margin:12px 0 0}
details.grpd{margin:6px 0 10px}
details.grpd>summary{cursor:pointer;padding:6px 0;display:flex;gap:8px;align-items:center;color:var(--tx)}
details.nt{border-bottom:1px solid var(--line);padding:6px 0}
details.nt>summary{cursor:pointer}
details.nt .lst{margin:6px 0 0 16px}
#ld{padding:60px 0}
.g2.eq>.cxb:not(.fechado),.g2.eq>[data-est]>.cxb:not(.fechado){height:var(--h,420px);display:flex;flex-direction:column}
.g2.eq>[data-est]{min-width:0}
.g2.eq .cxb:not(.fechado)>.cb{flex:1 1 0;min-height:0;overflow:auto;display:flex;flex-direction:column}
.g2.eq .cb>*{flex-shrink:0}
.g2.eq .cb .tw{max-height:none;overflow:visible}
.g2.eq table.t tr.tot td{position:sticky;bottom:0;z-index:3;background:var(--card)}
.ch.fill{flex:1 1 0;min-height:180px}
.fzb{display:inline-flex;gap:2px}.fzb .tbtn{padding:3px 7px;font-weight:600}
.chip.cl.on{background:var(--hov)}
.hint{font-size:11px;color:var(--mu)}
@media print{#per,#fsel{display:none!important}.cxb.fechado>.cb{display:block}.g2.eq .cxb{height:auto!important}.g2.eq .cb{overflow:visible!important}}
</style><script>/*PLOTLY*/</script></head><body>
<header id="top"><div class="in">
<div class="ttl"><h1>Painel de Attribution <b>—</b> nossos fundos</h1><div id="hsub"></div></div>
<div class="srch"><input id="q" placeholder="Buscar ativo, grupo ou fundo  ( / )" autocomplete="off" spellcheck="false"><div id="qres"></div></div>
<button class="tbtn" id="codt" title="Nomes dos ativos: ticker ou código IAM"></button>
<span class="fzb"><button class="tbtn" id="fzm" title="Diminuir a letra das tabelas e gráficos">A−</button><button class="tbtn" id="fzp" title="Aumentar a letra das tabelas e gráficos">A+</button></span>
<button class="tbtn" id="tema" title="Tema claro / escuro / automático">◐</button>
</div><nav id="nav"><div id="tabs"></div><div id="per">Período <input type="date" id="pde"> até <input type="date" id="pate"><div class="seg" id="qb"></div></div></nav></header>
<main><div id="fsel"></div><div id="main"><p class="empty" id="ld">Abrindo os dados…</p></div></main>
<div id="dim"></div><aside id="drw" aria-label="Detalhe"></aside>
<script type="application/octet-stream" id="dz">/*DADOS*/</script>
<script type="application/octet-stream" id="dx">/*EXPL*/</script>
<script type="module">
// dados: JSON gzip + base64 (o navegador descompacta). As séries diárias do explorador de trades ficam num bloco à parte, lido só quando a aba Trades ou a gaveta precisam.
const unz=async id=>{const s=atob(document.getElementById(id).textContent.trim()),u=new Uint8Array(s.length);for(let i=0;i<s.length;i++)u[i]=s.charCodeAt(i);
  return new Response(new Blob([u]).stream().pipeThrough(new DecompressionStream("gzip"))).text()};
let D,EXT;
try{[D,EXT]=await Promise.all([unz("dz").then(JSON.parse),unz("dx")])}catch(err){document.getElementById("main").innerHTML='<p class="empty">Não foi possível abrir os dados ('+String(err.message||err)+'). Abra no Edge ou no Chrome atualizado.</p>';throw err}
let EXOK=false;
function EXP(){if(EXOK)return;EXOK=true;const A=JSON.parse(EXT||"[]");EXT=null;(D.explorador?.series||[]).forEach((s,i)=>{Object.assign(s,A[i]);s._dias=new Map((s.d||[]).map((d,j)=>[d,j]))})}
const $=(s,r=document)=>r.querySelector(s),$$=(s,r=document)=>[...r.querySelectorAll(s)];
const esc=s=>String(s??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const ok=v=>v!=null&&Number.isFinite(v);
const NF={},nf=c=>NF[c]||(NF[c]=new Intl.NumberFormat("pt-BR",{minimumFractionDigits:c,maximumFractionDigits:c}));
const br=(v,c=2)=>{if(!ok(v))return"—";const s=nf(c).format(v);return /^-0(,0+)?$/.test(s)?s.slice(1):s.replace("-","−")};
const sg=(v,c=1)=>{if(!ok(v))return"—";const s=br(v,c);return v>0&&s!=br(0,c)?"+"+s:s};
const pc=(v,c=2)=>ok(v)?br(v*100,c)+"%":"—";
const heat=(v,m)=>!ok(v)||!m||!v?"":`color-mix(in srgb,var(${v>0?"--pos":"--neg"}) ${Math.round(Math.min(1,Math.abs(v)/m)*24)}%,transparent)`;
const cls=v=>!ok(v)||v==0?"":v>0?"pos":"neg";
const rd=(v,c)=>ok(v)?+v.toFixed(c):v;
const cs=(v,c=1)=>`<span class="${cls(rd(v,c))}">${sg(v,c)}</span>`;
const csi=(v,c=0)=>`<span class="${cls(-rd(v,c))}">${sg(v,c)}</span>`;            // Δspread/Δtaxa: subir = vermelho
const pcd=(v,c=0)=>ok(v)?`<span class="${v>=1?"pos":"neg"}">${br(v*100,c)}%</span>`:"—"; // % CDI colorido em torno de 100
const dBR=d=>d?d.slice(8,10)+"/"+d.slice(5,7)+"/"+d.slice(2,4):"—",dM=d=>d?d.slice(8,10)+"/"+d.slice(5,7):"";
const norm=s=>String(s??"").normalize("NFD").replace(/[\u0300-\u036f]/g,"").toUpperCase().replace(/\s+/g," ").trim();
const sum=(a,f=x=>x)=>a.reduce((s,x)=>s+(f(x)||0),0);
const LS=(k,v)=>{try{if(v===undefined)return JSON.parse(localStorage.getItem("pattr_"+k));localStorage.setItem("pattr_"+k,JSON.stringify(v))}catch(e){return null}};
const DT=D.datas||[],N=DT.length,CDI=D.cdi||[];
D.fundos.forEach((f,i)=>{f.i=i;f.r0=f.ret.findIndex(v=>v!=null)});
const FU=Object.fromEntries(D.fundos.map(f=>[f.cod,f]));
const EST=new Set([N-2,N-1].filter(i=>i>=0));        // últimos 2 dias: Σ PnL Hedgeado, não a cota oficial
const idxDe=d=>{const i=DT.findIndex(x=>x>=d);return i<0?N-1:i};
const idxGt=d=>DT.findIndex(x=>x>d);
const idxAte=d=>{let i=N-1;while(i>0&&DT[i]>d)i--;return i};
// soma meses a uma data AAAA-MM-DD sem estourar o fim do mês (31/03 − 1M = 28/02)
const addM=(s,k)=>{let y=+s.slice(0,4),m=+s.slice(5,7)-1+k;const dd=+s.slice(8,10);y+=Math.floor(m/12);m=((m%12)+12)%12;
  const last=new Date(Date.UTC(y,m+1,0)).getUTCDate();return `${y}-${String(m+1).padStart(2,"0")}-${String(Math.min(dd,last)).padStart(2,"0")}`};
const vencOf=s=>{const m=String(s||"").match(/(\d{4}-\d{2}-\d{2})\s*$/);return m?m[1]:""};
const rtOf=(a,d)=>{const r=Array.isArray(a.rt)?a.rt[Math.max(0,Math.min(a.rt.length-1,d-a.i0))]:a.rt;return r==null||r<0?"Sem rating":D.ratings[r]};
const held=(a,d)=>{const j=d-a.i0;return j>=0&&j<a.w.length&&a.w[j]!=null};
const nm1=(f)=>f?f.nome:"—";
// cores
const CATC={DEB:"#2a78d6",DEBIN:"#7ba7d9",LF:"#4a3aa7",LFSN:"#a61e4d",LFSC:"#8a5a00",CDB:"#9775fa",DPGE:"#5f3dc4",CRA:"#0b7285",CRI:"#e34948",NC:"#1baf7a",CCB:"#74b816",FIDC:"#e87ba4",FIAGRO:"#a9e34b",Bonds:"#eda100","Títulos Públicos":"#343a40",Cash:"#adb5bd",Caixa:"#adb5bd","Ações":"#f76707",Outros:"#ced4da"};
const FALLB=["#0b7285","#5f3dc4","#74b816","#a61e4d","#7ba7d9","#8a5a00","#1baf7a","#e87ba4"];
const OKI=["#1F2A4D","#0072B2","#009E73","#CC79A7","#56B4E9","#882255","#999999"];
const cfb={};let cfi=0;const corCat=c=>CATC[c]||cfb[c]||(cfb[c]=FALLB[(cfi++)%FALLB.length]);
const css=n=>getComputedStyle(document.documentElement).getPropertyValue(n).trim();
const corSer=(i,ours)=>ours?css("--lar"):i==0?css("--navyl"):OKI[i%OKI.length];

// ================= índice de ativos e grupos =================
const AX={},GX={},CADX={};
const ax=cod=>AX[cod]||(AX[cod]={cod,tk:"",n:"",c:"",s:"",g:"",ss:"",ix:"",venc:"",fa:[],es:[],ops:[],deb:[]});
const fill=(x,o)=>{for(const k of ["tk","n","c","s","g","ss","ix","venc"])if(!x[k]&&o[k])x[k]=o[k]};
(D.cad||[]).forEach(r=>{const c=norm(r[0]);CADX[c]={cod:r[0],tk:r[1],g:r[2],s:r[3],c:r[4],ix:r[5],sp:r[6],du:r[7],venc:r[8],n:r[9]}});
D.fundos.forEach(f=>f.ativos.forEach(a=>{a.key=norm(a.cod)||norm(a.k);const x=ax(a.key);x.fa.push({f,a});fill(x,{...a,venc:vencOf(a.k)});x.k=x.k||a.k}));
(D.explorador?.series||[]).forEach(s=>{const x=AX[norm(s.cod)];if(x){x.es.push(s);fill(x,s)}});
(D.operacoes||[]).forEach(o=>{const x=ax(norm(o.cod));x.ops.push(o);fill(x,{tk:o.tk,c:o.c,s:o.s,g:o.g,ix:o.ix,venc:vencOf(o.n)})});
(D.deb2?.papeis||[]).forEach(p=>{const x=AX[norm(p.cod)];if(x)x.deb.push(p)});
Object.values(AX).forEach(x=>{const c=CADX[x.cod];if(c)fill(x,{tk:c.tk,n:c.n,c:c.c,s:c.s,g:c.g,ix:c.ix,venc:c.venc});if(!x.n)x.n=x.k||x.cod;
  const g=x.g||"Sem grupo";if(x.c=="Cash")return;(GX[g]||(GX[g]={g,s:x.s,cods:new Set()})).cods.add(x.cod)});
Object.values(CADX).forEach(c=>{const g=c.g||"Sem grupo";if(GX[g])GX[g].cods.add(norm(c.cod))});
const lab=x=>x?(S.cod&&x.cod&&x.c!="Cash"?x.cod:x.c=="Cash"?x.n||x.cod:`${x.tk||x.cod}${x.venc?" – "+x.venc.slice(5,7)+"/"+x.venc.slice(2,4):""}`):"—";
const aL=(cod,t)=>{const x=AX[cod]||CADX[cod];return `<a class="lk" data-a="${esc(cod)}" title="${esc((x?.n||"")+" · "+cod)}">${esc(t??lab(AX[cod]||{cod,tk:x?.tk,venc:x?.venc,c:x?.c}))}</a>`};
const gL=g=>g&&GX[g]?`<a class="lk" data-g="${esc(g)}">${esc(g)}</a>`:esc(g||"—");
// ================= estado (abas e período do painel original) =================
const TABS=[["attr","Attribution"],["tb","Top / Bottom"],["tr","Trades"],["pos","Posição"],["conc","Concentração"]];
const QB=[["1D","1D"],["WTD","Semana"],["MTD","MTD"],["1M","1M"],["3M","3M"],["6M","6M"],["YTD","YTD"],["12M","12M"],["ALL","Desde o início"]];
const ALLF=D.fundos.map(f=>f.cod);
const S={tab:"attr",f:ALLF[0],fs:new Set(ALLF),fsAll:true,a:0,b:N-1,q:"MTD",cod:!!LS("cod"),m34:"cdi",d4:"set",t2x:"cat",t2d:{},
  tbn:15,tbg:"ativo",tbm:"bps",trM:new Set(["Primário","Secundário","Entre fundos"]),trG:"grp",tq:""};
const segunda=s=>{const d=new Date(s+"T12:00Z");d.setUTCDate(d.getUTCDate()-(d.getUTCDay()+6)%7);return d.toISOString().slice(0,10)};
const fP=()=>FU[S.f]||D.fundos[0];
const fSel=()=>D.fundos.filter(f=>S.fs.has(f.cod));
const multi=()=>S.tab=="tr"||S.tab=="pos"||S.tab=="conc";
const f0=()=>multi()?0:(fP()?.ini||0);
const pLab=()=>S.q?QB.find(x=>x[0]==S.q)[1]:"Período";
// botões do período: contados a partir da última data (como no original); meses sem estourar o fim do mês
function iniQ(q){const b=N-1,s=DT[b];if(q=="1D")return b;if(q=="ALL")return 0;if(q=="WTD")return idxDe(segunda(s));if(q=="MTD")return idxDe(s.slice(0,7)+"-01");
  if(q=="YTD")return idxDe(s.slice(0,4)+"-01-01");const i=idxGt(addM(s,-parseInt(q)));return i<0?b:i}
function win(f){let a=S.a,b=S.b;if(f&&f.r0>=0)a=Math.max(a,f.r0);if(a>b)a=b;return{a,b,t:pLab()}}
function quick(q){S.q=q;S.a=Math.max(iniQ(q),f0());S.b=N-1;go()}
// memória por chave (fundo, período, modo): troca de aba e volta não recalcula
const MEMO=new Map();const memo=(k,fn)=>{if(!MEMO.has(k)){if(MEMO.size>400)MEMO.clear();MEMO.set(k,fn())}return MEMO.get(k)};

// ================= barra superior =================
let NOTAS=null;
function initTop(){$("#tabs").innerHTML=TABS.map(([k,t])=>`<a data-tab="${k}">${t}</a>`).join("");
  $("#qb").innerHTML=QB.map(([k,t])=>`<span data-q="${k}">${t}</span>`).join("");
  ["#pde","#pate"].forEach(q=>{$(q).min=DT[0];$(q).max=DT[N-1];$(q).onchange=()=>{let a=Math.max(f0(),idxDe($("#pde").value)),b=idxAte($("#pate").value);if(a>b)[a,b]=[b,a];S.a=a;S.b=b;S.q=null;go()}});
  $("#qb").onclick=e=>{const s=e.target.closest("[data-q]");if(s)quick(s.dataset.q)};
  $("#tabs").onclick=e=>{const s=e.target.closest("[data-tab]");if(!s||s.dataset.tab==S.tab)return;S.tab=s.dataset.tab;show(true)};
  $("#fsel").onclick=e=>{const c=e.target.closest("[data-fc]");if(c){const k=c.dataset.fc;if(multi()){const r=clica(S.fsAll?null:S.fs,k,ALLF);S.fsAll=!r;S.fs=r||new Set(ALLF);go()}else if(k!=S.f){S.f=k;quick("MTD")}return}
    if(e.target.closest("[data-fall]")){S.fsAll=true;S.fs=new Set(ALLF);go()}};
  $("#codt").onclick=()=>{S.cod=!S.cod;LS("cod",S.cod);QI=null;go();if(DR.on)drawer()};
  $("#fzm").onclick=()=>fzSet(-1);$("#fzp").onclick=()=>fzSet(1);
  $("#tema").onclick=()=>{const o=["auto","light","dark"],c=LS("tema")||"auto",n=o[(o.indexOf(c)+1)%3];LS("tema",n);tema();go();if(DR.on)drawer()};
  document.addEventListener("click",()=>$("#qres").classList.remove("on"))}
// tamanho da letra (A− / A+): tabelas e gráficos; fica salvo no navegador
const FZS=[.8,.85,.9,.95,1,1.08,1.16,1.25];let FZ=FZS.includes(+LS("fz"))?+LS("fz"):1;
function fzAp(){document.documentElement.style.setProperty("--fz",FZ);$("#fzm").disabled=FZ<=FZS[0];$("#fzp").disabled=FZ>=FZS.at(-1)}
function fzSet(k){FZ=FZS[Math.max(0,Math.min(FZS.length-1,FZS.indexOf(FZ)+k))];LS("fz",FZ);fzAp();
  if(window.Plotly)$$(".js-plotly-plot").forEach(p=>{try{Plotly.relayout(p,{"font.size":11*FZ,"legend.font.size":10.5*FZ,"xaxis.tickfont.size":10.5*FZ,"hoverlabel.font.size":12*FZ})}catch(e){}});fit()}
// caixas lado a lado com altura fixa: se a tabela não couber, a letra dela desce até 2 passos (0,75 px cada; nunca abaixo de 10 px); o resto rola dentro da caixa
function fit(r=document){$$(".g2.eq .cxb:not(.fechado)>.cb",r).forEach(cb=>{const ts=$$("table.t",cb);if(!ts.length||!cb.clientHeight)return;ts.forEach(t=>t.style.fontSize="");
  for(let k=1;k<=2&&cb.scrollHeight>cb.clientHeight+2;k++){const px=Math.max(10,12.5*FZ-k*.75);ts.forEach(t=>t.style.fontSize=px+"px");if(px<=10)break}})}
let FT=0;addEventListener("resize",()=>{clearTimeout(FT);FT=setTimeout(()=>fit(),150)});
function tema(){const t=LS("tema")||"auto",d=t=="dark"||(t=="auto"&&matchMedia("(prefers-color-scheme: dark)").matches);document.documentElement.dataset.theme=d?"dark":"light";$("#tema").title="Tema: "+({auto:"automático",light:"claro",dark:"escuro"}[t])}
function topbar(){const m=multi(),i=f0();
  $("#hsub").innerHTML=`Data base ${dBR(DT[S.b])} · posições de ${dBR(DT[0])} a ${dBR(DT[N-1])} (ajustadas por termos) · gerado ${esc(D.gerado)}${NOTAS?` · <a class="nb" data-notas title="Checagens de dados: clique para ver a lista">⚠ ${NOTAS} notas</a>`:""}`;
  $$("#tabs [data-tab]").forEach(a=>a.classList.toggle("on",a.dataset.tab==S.tab));
  $("#per").style.visibility=S.tab=="pos"||S.tab=="conc"?"hidden":"visible";
  $$("#qb [data-q]").forEach(b=>{const q=b.dataset.q;b.style.display=q=="ALL"||q=="1D"||iniQ(q)>=i?"":"none";b.classList.toggle("on",S.q==q)});
  $("#pde").value=DT[S.a];$("#pate").value=DT[S.b];$("#pde").min=$("#pate").min=DT[i];
  $("#codt").textContent=S.cod?"Código IAM":"Ticker";
  const on=c=>m?S.fs.has(c):c==S.f;
  $("#fsel").innerHTML=`<span class="mu">Fundo${m?"s":""}:</span>`+D.fundos.map(f=>`<span class="fchip ${on(f.cod)?"on":""}" data-fc="${f.cod}">${esc(f.nome)}</span>`).join("")+(m?`<span class="fchip ${S.fsAll?"on":""}" data-fall>todos</span>`:"")}

// ================= busca global =================
let QI=null,QS=[],QK=0;
function qIndex(){if(QI)return QI;QI=[];Object.values(AX).forEach(x=>{if(x.c=="Cash"&&!x.tk)return;QI.push({t:"a",k:x.cod,l:lab(x),s:" "+[x.cod,x.tk,x.n,x.g,x.c].map(norm).join(" "),sub:[x.c,x.g].filter(Boolean).join(" · ")})});
  Object.values(CADX).forEach(c=>{const k=norm(c.cod);if(!AX[k])QI.push({t:"a",k,l:`${c.tk||c.cod}${c.venc?" – "+c.venc.slice(5,7)+"/"+c.venc.slice(2,4):""}`,s:" "+[c.cod,c.tk,c.n,c.g].map(norm).join(" "),sub:"cadastro · "+(c.g||"")})});
  Object.keys(GX).forEach(g=>QI.push({t:"g",k:g,l:g,s:" "+norm(g),sub:`Grupo econômico · ${GX[g].cods.size} papel(is)`}));
  D.fundos.forEach(f=>QI.push({t:"f",k:f.cod,l:f.nome,s:" "+norm(f.nome+" "+f.cod),sub:"Fundo"}));return QI}
const subseq=(s,w)=>{let i=0;for(const c of s){if(c==w[i])i++;if(i==w.length)return true}return false};
function qFind(q){q=norm(q);if(!q)return[];const ws=q.split(" ");
  return qIndex().map(it=>{let sc=0;for(const w of ws){const i=it.s.indexOf(w);if(i<0){if(w.length<3||!subseq(it.s,w))return null;sc+=1}else sc+=it.s[i-1]==" "?10:5}return{it,sc:sc+(it.t=="f"?3:it.t=="g"?1:0)}})
    .filter(Boolean).sort((a,b)=>b.sc-a.sc||a.it.l.localeCompare(b.it.l)).slice(0,14).map(x=>x.it)}
function qOpen(it){$("#qres").classList.remove("on");$("#q").blur();if(it.t=="a")openA(it.k,null);else if(it.t=="g")openG(it.k);else{S.f=it.k;S.tab="attr";quick("MTD")}}
function initBusca(){const q=$("#q"),r=$("#qres");
  const sh=()=>{QS=qFind(q.value);QK=0;r.innerHTML=QS.map((it,i)=>`<div data-qi="${i}" class="${i==QK?"sel":""}"><span>${esc(it.l)}</span><small>${esc(it.sub)}</small></div>`).join("")||(q.value?'<div><small>Nada encontrado</small></div>':"");r.classList.toggle("on",!!q.value)};
  q.oninput=sh;q.onclick=e=>e.stopPropagation();
  q.onkeydown=e=>{if(e.key=="ArrowDown"||e.key=="ArrowUp"){e.preventDefault();QK=Math.max(0,Math.min(QS.length-1,QK+(e.key=="ArrowDown"?1:-1)));$$("#qres [data-qi]").forEach((d,i)=>d.classList.toggle("sel",i==QK))}
    else if(e.key=="Enter"&&QS[QK])qOpen(QS[QK]);else if(e.key=="Escape"){q.value="";r.classList.remove("on");q.blur()}};
  r.onclick=e=>{e.stopPropagation();const d=e.target.closest("[data-qi]");if(d)qOpen(QS[+d.dataset.qi])}}

// ================= roteamento: uma área por aba; só redesenha a aba que está na tela e só se algo mudou =================
let VER=0;const PANE={};
function hashSet(){const h=new URLSearchParams({t:S.tab,f:S.f,de:DT[S.a]||"",ate:DT[S.b]||""});if(S.q)h.set("q",S.q);if(DR.on&&DR.type!="n")h.set(DR.type,DR.key);history.replaceState(null,"","#"+h.toString())}
function hashGet(){const h=new URLSearchParams(location.hash.slice(1)),t=h.get("t");
  S.tab=({geral:"attr",fundo:"attr",dados:"attr",carteira:"pos",emissores:"pos",ops:"tr",mesa:"tr"})[t]||(TABS.some(x=>x[0]==t)?t:"attr");
  if(h.get("f")&&FU[h.get("f")])S.f=h.get("f");const q=h.get("q")||h.get("j");
  if(QB.some(x=>x[0]==q)){S.q=q;S.a=Math.max(iniQ(q),f0());S.b=N-1}else if(h.get("de")){S.q=null;S.b=h.get("ate")?idxAte(h.get("ate")):N-1;S.a=Math.min(S.b,Math.max(f0(),idxDe(h.get("de"))))}
  else{S.a=Math.max(iniQ("MTD"),f0())}return{a:h.get("a"),g:h.get("g")}}
function go(top){VER++;show(top)}
function show(top){topbar();$("#ld")?.remove();const y=window.scrollY;TABS.forEach(([k])=>{if(!PANE[k]){PANE[k]=document.createElement("div");PANE[k].dataset.pane=k;$("#main").appendChild(PANE[k])}PANE[k].hidden=k!=S.tab});
  const m=PANE[S.tab];if(m.ver!==VER){purge(m);CH=[];const fn={attr:tabAttr,tb:tabTB,tr:tabTrades,pos:tabPos,conc:tabConc}[S.tab];
    try{m.innerHTML=fn()}catch(err){console.error(err);m.innerHTML=`<div class="card"><p class="neg">Erro ao montar a aba: ${esc(err.message)}</p></div>`}
    m.ver=VER;arm();gcTB();m.querySelectorAll("[data-gbox]").forEach(el=>{el._draw=gbox;IO.observe(el)});m.querySelectorAll("details.lz[open]").forEach(lzFill);if(S.tab=="tr"){const db=$("#db3");if(db)renderDebTir(db)}}
  hashSet();window.scrollTo(0,top?0:y);requestAnimationFrame(()=>fit(m));idle(notas)}
const idle=fn=>(window.requestIdleCallback||setTimeout)(fn);
let NV=-1;function notas(){if(NV==VER)return;NV=VER;const n=sum(checks(),c=>c.itens.length);if(n!==NOTAS){NOTAS=n;topbar()}}
const dI=(a,b)=>DT[a].slice(0,4)==DT[b].slice(0,4)?dM(DT[a]):dBR(DT[a]),rng=w=>w.a==w.b?dBR(DT[w.b]):`${dI(w.a,w.b)}–${dBR(DT[w.b])}`;
const estIn=(a,b)=>[...EST].some(i=>i>=a&&i<=b);
const estTag=(a,b,t)=>estIn(a,b)?`<span class="est" title="estimado — os 2 últimos dias usam Σ PnL Hedgeado; cota oficial ainda não disponível">${t}</span>`:t;
// ================= gráficos =================
const FONT='"Segoe UI",system-ui,-apple-system,Roboto,Arial,sans-serif';
const mg=(a,b)=>{const o={...a};for(const k in b){o[k]=b[k]&&typeof b[k]=="object"&&!Array.isArray(b[k])&&a[k]&&typeof a[k]=="object"?mg(a[k],b[k]):b[k]}return o};
function LAY(x={}){const mu=css("--mu"),ln=css("--line");
  return mg({font:{family:FONT,size:11*FZ,color:mu},separators:",.",paper_bgcolor:"rgba(0,0,0,0)",plot_bgcolor:"rgba(0,0,0,0)",
    margin:{l:56,r:x.yaxis2?60:16,t:8,b:44},hovermode:"x unified",showlegend:true,legend:{orientation:"h",y:-0.16,x:0,yanchor:"top",font:{size:10.5*FZ}},
    hoverlabel:{bgcolor:css("--card"),bordercolor:ln,font:{color:css("--tx"),family:FONT,size:12*FZ}},
    xaxis:{showgrid:false,linecolor:ln,tickfont:{size:10.5*FZ},automargin:true},yaxis:{gridcolor:ln,zeroline:false,automargin:true}},x)}
// eixos: arrastar o meio do eixo desloca, arrastar a ponta estica; arrastar dentro do gráfico dá zoom numa área; duplo clique volta (e, de novo, mostra tudo)
const CFG={displaylogo:false,responsive:true,doubleClick:"reset+autosize",modeBarButtonsToRemove:["zoom2d","pan2d","select2d","lasso2d","zoomIn2d","zoomOut2d","hoverClosestCartesian","hoverCompareCartesian","toggleSpikelines"]};
const MES="jan fev mar abr mai jun jul ago set out nov dez".split(" ");
if(window.Plotly)Plotly.register({moduleType:"locale",name:"pt-BR",dictionary:{},format:{shortMonths:MES,months:MES,days:"dom seg ter qua qui sex sáb".split(" "),shortDays:"dom seg ter qua qui sex sáb".split(" "),date:"%d/%m/%Y"}});CFG.locale="pt-BR";
let HOL=null;const hol=()=>HOL||(HOL=(()=>{const s=new Set(DT),o=[];if(N)for(let d=new Date(DT[0]+"T12:00Z");;d.setUTCDate(d.getUTCDate()+1)){const k=d.toISOString().slice(0,10);if(k>DT[N-1])break;if(d.getUTCDay()%6&&!s.has(k))o.push(k)}return o})());
const XD={rangebreaks:[{bounds:["sat","mon"]},{values:[]}],hoverformat:"%d/%m/%y",tickformatstops:[{dtickrange:[null,"M1"],value:"%d/%m"},{dtickrange:["M1",null],value:"%b/%y"}]};
function plot(el,tr,l={}){if(!el)return;if(!window.Plotly){el.innerHTML='<p class="empty">Plotly não carregou (pip install plotly).</p>';return}
  if(!tr.length){el.innerHTML='<p class="empty">Sem dados no período.</p>';return}
  if(l.xaxis?.type!="category"&&tr.some(t=>/^\d{4}-\d\d-\d\d$/.test(t.x?.[0]))){XD.rangebreaks[1].values=hol();l=mg({xaxis:JSON.parse(JSON.stringify(XD))},l)}
  Plotly.react(el,tr,LAY(clipY(tr,l)),CFG)}
// escala inicial robusta nos gráficos de linha: se poucos pontos extremos achatariam o resto, o eixo vertical abre em p2–p98
// e um aviso diz quantos pontos ficaram fora; arrastar o eixo (ou duplo clique) mostra tudo
function clipY(tr,l){if(l.noclip||l.yaxis?.type=="category"||tr.some(t=>t.type&&t.type!="scatter"||t.stackgroup))return l;
  const v=[];tr.forEach(t=>{if(t.yaxis=="y2"||t.visible===false)return;(t.y||[]).forEach(y=>{if(ok(y))v.push(+y)})});
  let r=l.yaxis?.range;
  if(!r){if(v.length<20)return l;const s=v.slice().sort((a,b)=>a-b),q=p=>s[Math.floor(p*(s.length-1))],lo=q(.02),hi=q(.98),sp=hi-lo||Math.abs(hi)||1,mn=s[0],mx=s.at(-1);
    if(mx-hi<=.5*sp&&lo-mn<=.5*sp)return l;
    r=[lo-mn>.5*sp?lo-.08*sp:mn-.04*sp,mx-hi>.5*sp?hi+.08*sp:mx+.04*sp];
    (l.shapes||[]).forEach(z=>{if(z.yref!="paper"&&ok(z.y0)){r[0]=Math.min(r[0],z.y0-.04*sp);r[1]=Math.max(r[1],z.y0+.04*sp)}});
    if(tr.some(t=>t.fill=="tozeroy")){r[0]=Math.min(r[0],0);r[1]=Math.max(r[1],0)}
    l=mg(l,{yaxis:{range:r}})}
  const ac=v.filter(y=>y>r[1]).length,ab=v.filter(y=>y<r[0]).length;if(!ac&&!ab)return l;
  return mg(l,{margin:{t:Math.max(22,l.margin?.t||0)},annotations:[...(l.annotations||[]),{xref:"paper",yref:"paper",x:1,y:1,xanchor:"right",yanchor:"bottom",xshift:-92,showarrow:false,
    text:[ac?`▲ ${ac} acima`:"",ab?`▼ ${ab} abaixo`:""].filter(Boolean).join(" · ")+" da escala · arraste o eixo ou duplo clique",font:{size:10*FZ,color:css("--warn")}}]})}
// séries em cinza fino; as destacadas (clique no chip, na linha ou na legenda) ganham a cor, engrossam e ficam por cima
const cinza=c=>{const m=/^#([0-9a-f]{6})$/i.exec(c||"");if(!m)return false;const v=[0,2,4].map(i=>parseInt(m[1].slice(i,i+2),16));return Math.max(...v)-Math.min(...v)<40&&Math.max(...v)>120};
function hiTr(tr,hs){const g=css("--gry");return tr.map(t=>({t,on:hs.has(t.name)})).sort((a,b)=>a.on-b.on).map(({t,on})=>{const{_c:c0,...o}=t,_c=cinza(c0)?css("--tx"):c0;
  return{...o,line:{...o.line,color:on?_c:g,width:on?2.6:1.1},...(o.marker?{marker:{...o.marker,color:on?_c:g}}:{})}})}
function hiPlot(el,tr,l,hs,tog){plot(el,hiTr(tr,hs),l);if(!el.on)return;el._hi=()=>Plotly.react(el,hiTr(tr,hs),el.layout,CFG);
  el.on("plotly_click",e=>{const n=e.points?.[0]?.data?.name;if(n!=null)tog(n)});
  el.on("plotly_legendclick",e=>{tog(e.data[e.curveNumber].name);return false});el.on("plotly_legenddoubleclick",()=>false)}
const hline=(y,c)=>({type:"line",xref:"paper",x0:0,x1:1,y0:y,y1:y,line:{dash:"dash",color:c||css("--cdi"),width:1.2}});
const IO=new IntersectionObserver(es=>es.forEach(e=>{if(e.isIntersecting&&e.target._draw){const f=e.target._draw;e.target._draw=null;IO.unobserve(e.target);try{f(e.target)}catch(err){console.error(err);e.target.innerHTML='<p class="empty">Erro ao desenhar: '+esc(err.message)+'</p>'}}}),{rootMargin:"300px"});
let CH=[];
const chart=(fn,h=300)=>{const id="ch"+Math.random().toString(36).slice(2,9);CH.push([id,fn]);return h?`<div id="${id}" class="ch" style="height:${h}px"></div>`:`<div id="${id}" class="ch fill"></div>`};     // h=0: ocupa a altura que sobra na caixa
function arm(){CH.forEach(([id,fn])=>{const el=document.getElementById(id);if(el){el._draw=fn;IO.observe(el)}});CH=[]}
const purge=r=>{if(window.Plotly)$$(".js-plotly-plot",r).forEach(p=>Plotly.purge(p))};
// ================= tabelas =================
const TB={};let tbN=0;
function tabela(cols,rows,o={}){const id="tb"+(++tbN);TB[id]={cols,rows:rows.slice(),o,sc:null,dir:1,R:[]};return{id,html:`<div class="tw" data-tw="${id}" ${o.h?`style="max-height:${o.h}"`:""}>${tabHTML(id)}</div>`}}
function tabHTML(id){const t=TB[id],{rows,o}=t,cols=t.cols,isT=r=>o.tot&&o.tot(r),fx=rows.filter(isT),mv=rows.filter(r=>!isT(r)),cut=o.max&&mv.length>o.max;
  const M=cut?mv.slice(0,o.max):mv;t.R=o.totTop?fx.concat(M):M.concat(fx);
  return `<table class="t${o.ns?" ns":""}" id="${id}"><thead><tr>${cols.map(c=>{const i=t.cols.indexOf(c);return `<th class="${c.l?"l":""}" ${o.ns?"":`data-sc="${i}"`} ${c.tip?`title="${esc(c.tip)}"`:""}>${c.t}${c.u?` <span class="un">${c.u}</span>`:""}${t.sc===i?(t.dir>0?" ▾":" ▴"):""}</th>`}).join("")}</tr></thead><tbody>`+
   t.R.map((r,i)=>`<tr class="${isT(r)?"tot ":""}${o.rc?o.rc(r)||"":""}${o.onrow&&!isT(r)?" cl":""}" data-i="${i}">${cols.map(c=>{const v=r[c.k];
     const pb=c.pb&&ok(v)&&!isT(r),bg=c.hm&&!isT(r)?c.hm(v,r):"";return `<td class="${c.l?"l":""}${pb?" pbar":""}"${pb?` style="--p:${Math.min(100,Math.abs(v)/c.pb*100).toFixed(1)}%"`:bg?` style="background:${bg}"`:""}>${c.f?c.f(v,r):esc(v??(isT(r)?"":"—"))}</td>`}).join("")}</tr>`).join("")+
   `</tbody></table>`+(cut?`<p class="foot">Mostrando ${o.max} de ${mv.length} linhas · o CSV tem todas.</p>`:"")}
function ordena(id,i){const t=TB[id],c=t.cols[i],k=c.sk||c.k;t.dir=t.sc===i?-t.dir:1;t.sc=i;
  const isT=r=>t.o.tot&&t.o.tot(r),fx=t.rows.filter(isT),mv=t.rows.filter(r=>!isT(r));
  const v0=mv.map(r=>r[k]).find(v=>v!=null&&v!=="");const tp=typeof v0=="number"?"n":typeof v0=="string"&&/^\d{4}-\d{2}-\d{2}$/.test(v0)?"d":"s";
  const nul=x=>x==null||x===""||(typeof x=="number"&&!isFinite(x));
  mv.sort((a,b)=>{const x=a[k],y=b[k],nx=nul(x),ny=nul(y);if(nx||ny)return nx-ny;const r=tp=="s"?String(x).localeCompare(String(y),"pt-BR",{numeric:true}):tp=="d"?(x<y?1:x>y?-1:0):(y-x);return r*t.dir});
  t.rows=t.o.totTop?fx.concat(mv):mv.concat(fx);redrawTB(id)}
const redrawTB=id=>{const w=document.querySelector(`[data-tw="${id}"]`);if(w){w.innerHTML=tabHTML(id);fit(w.closest(".g2")||document)}};
function csv(id){const t=TB[id];if(!t)return;const val=v=>v==null?"":typeof v=="number"?String(v).replace(".",","):'"'+String(v).replace(/<[^>]+>/g,"").replace(/"/g,'""')+'"';
  const hd=t.cols.map(c=>(c.t+(c.u?" "+c.u:"")).replace(/<[^>]+>/g,"").trim());
  const s=[hd.join(";")].concat(t.rows.map(r=>t.cols.map(c=>val(c.csv?c.csv(r[c.k],r):r[c.k])).join(";"))).join("\n");
  const w=win(fP()),nome=(t.o.name||id)+"_"+(t.o.fundo??fP()?.nome??"")+"_"+DT[w.a]+"_"+DT[w.b];
  const a=document.createElement("a");a.href=URL.createObjectURL(new Blob(["\ufeff"+s],{type:"text/csv;charset=utf-8"}));a.download=nome.replace(/[^\w.\-]+/g,"_")+".csv";a.click();setTimeout(()=>URL.revokeObjectURL(a.href),2000)}
const gcTB=()=>Object.keys(TB).forEach(k=>{if(!document.getElementById(k)&&!TB[k].o.keep)delete TB[k]});
const topN=(id,cur)=>`<select class="sel" data-topn="${id}" title="Linhas">${[5,10,15,20,30,50,0].map(n=>`<option value="${n}" ${n==(cur||0)?"selected":""}>${n?n:"Todos"}</option>`).join("")}</select>`;
const card=(t,body,o={})=>`<div class="card${o.cls?" "+o.cls:""}"><h3>${t}${o.info?` <span class="info" title="${esc(o.info)}">ⓘ</span>`:""}<span class="tools">${o.tools||""}${o.tb&&o.n!==undefined?topN(o.tb,o.n):""}${o.tb?`<button class="btn sm csv" data-tb="${o.tb}" title="Exportar CSV (; e vírgula decimal)">CSV</button>`:""}</span></h3>${body}</div>`;
const secOpen=id=>(LS("sec")||{})[id]??true;
const sec=(id,num,name,take,body,o={})=>`<section class="sl${secOpen(id)?"":" closed"}" data-sec="${id}"><div class="eb"><span class="tg">${secOpen(id)?"▾":"▸"}</span>${num} · ${name}<span class="rng">${o.rng||""}</span></div>${take?`<p class="take">${take}</p>`:""}<div class="sb">${body}</div></section>`;
const tg=(attr,cur,ops)=>ops.map(([v,t])=>`<span class="btn ${cur==v?"on":""}" ${attr}="${v}">${t}</span>`).join("");
let MSO=null;
const ms=(id,titulo,vals,sel)=>`<details class="ms" data-ms="${id}" ${MSO==id?"open":""}><summary>${titulo} ${sel?`(${sel.size})`:"(todos)"} ▾</summary><div class="op"><label><b><input type="checkbox" data-msall="${id}" ${!sel?"checked":""}> todos</b></label>${vals.map(v=>`<label><input type="checkbox" data-msv="${id}" value="${esc(v)}" ${!sel||sel.has(v)?"checked":""}> ${esc(v)}</label>`).join("")}</div></details>`;
function clica(sel,v,todos){if(!sel)return new Set([v]);const s=new Set(sel);s.has(v)?s.delete(v):s.add(v);return !s.size||(s.size>=todos.length&&todos.every(x=>s.has(x)))?null:s}
// ================= cálculos herdados (mesmos números do painel antigo, salvo as correções documentadas) =================
function retW(f,a,b){let fp=1,cp=1,n=0;for(let i=a;i<=b;i++){const v=f.ret[i];if(v==null)continue;fp*=1+v/1e4;cp*=1+(CDI[i]||0)/1e4;n++}
  const fr=fp-1,c=cp-1;return{fr:n?fr:null,c:n?c:null,pc:n&&c?fr/c:null,aa:n?Math.pow(1+fr,252/n)-Math.pow(1+c,252/n):null,ex:n?(fr-c)*1e4:null,n}}
function janelas(f,b=S.b){const r0=f.r0,out=[];if(r0<0||r0>b)return out;const lim=new Date(DT[0]+"T12:00");lim.setDate(lim.getDate()-7);const limS=lim.toISOString().slice(0,10);
  const ini=j=>{if(j=="SD")return Math.max(0,b-4);if(j=="MTD")return idxDe(DT[b].slice(0,7)+"-01");if(j=="YTD")return idxDe(DT[b].slice(0,4)+"-01-01");
    const s=addM(DT[b],-parseInt(j));return s<limS?-1:idxGt(s)};
  let fim=false;for(const j of ["SD","MTD","YTD","12M","24M","36M"]){const i0=ini(j);if(i0<0)continue;if(i0<r0){out.push({t:"Início",i0:r0,i1:b});fim=true;break}out.push({t:j,i0,i1:b})}
  if(!fim)out.push({t:"Início",i0:r0,i1:b});return out}
function t2De(f,d,x){const G={};f.ativos.forEach(a=>{const j=d-a.i0;if(j<0||j>=a.w.length||a.w[j]==null)return;
    const kc=x=="ix"&&a.c!="Cash"?(a.ix||"—"):a.c,g=G[kc]||(G[kc]={w:0,fin:0,ws:0,sw:0,wd:0,dw:0,dv:0,dts:0,comp:false}),w=a.w[j];g.w+=w;g.fin+=a.fin[j]||0;
    if(a.c!="Passivo FIDC"){const cx=a.c=="Cash",sp=cx?(a.sp[j]??0):a.sp[j],du=cx?(a.du[j]??0):a.du[j];
      if(sp!=null){g.ws+=w;g.sw+=sp*w}if(du!=null){g.wd+=w;g.dw+=du*w;g.dv+=w/100*du;if(sp!=null)g.dts+=w/100*du*sp}}
    if(a.c=="Cash"&&a.s=="Compromissada")g.comp=true});
  const lin=(nome,gs,tot)=>{const s=k=>sum(gs,g=>g[k]),ws=s("ws"),wd=s("wd");return{cat:nome,tot,w:s("w"),fin:s("fin"),sp:ws?s("sw")/ws:null,du:wd?s("dw")/wd:null,dv:s("dv"),dts:s("dts")}};
  const nc=Object.keys(G).filter(c=>c!="Cash").sort((a,b)=>G[b].w-G[a].w),rot=G.Cash&&G.Cash.comp?"Cash + Compromissada":"Cash",R=nc.map(c=>lin(c,[G[c]]));
  R.push(lin("Total Ativos",nc.map(c=>G[c]),1));if(G.Cash)R.push(lin(rot,[G.Cash]));R.push(lin("Total",Object.values(G),1));return R}
const spLiq=(cod,sp)=>{const g=D.gd?.[cod];return g&&sp!=null?(sp-g[1])*D.fator:null};
const liqGD=(f,d)=>{if(!D.gd?.[f.cod])return null;const sp=i=>{if(i<0)return null;const r=t2De(f,i).find(x=>x.cat=="Total");return r&&r.w?spLiq(f.cod,r.sp):null};return[sp(d),sp(d-1),sp(d-5)]};
const DIMS={cat:["Categoria",a=>a.c],set:["Setor",a=>a.s],grp:["Grupo econômico",a=>a.g||"Sem grupo"],ix:["Indexador",a=>a.ix||"—"],rt:["Rating",(a,d)=>rtOf(a,d)]};
// séries diárias por grupo: P = Σ PnL Hedgeado, B = Σ|benchmark|, E = Σ peso×CDI (todos em bps do PL); T = Σ de todos os ativos (encadeamento)
function serie(f,dim,i0,i1){const L=i1-i0+1,T=new Float64Array(L),G={},fn=DIMS[dim][1];
  f.ativos.forEach(a=>{const s=Math.max(i0,a.i0),e=Math.min(i1,a.i0+a.w.length-1);
    for(let d=s;d<=e;d++){const j=d-a.i0;if(a.w[j]==null)continue;const ph=a.ph[j]||0,k=fn(a,d),i=d-i0;T[i]+=ph;
      const g=G[k]||(G[k]={P:new Float64Array(L),B:new Float64Array(L),E:new Float64Array(L),tem:new Uint8Array(L)});
      g.P[i]+=ph;g.B[i]+=Math.abs(a.b[j]||0);g.E[i]+=a.w[j]/100*(CDI[d]||0);g.tem[i]=1}});
  return{T,G,i0,L}}
// bps: c = Σ P_t × Π_{s<t}(1+T_s) (soma das linhas = retorno dos ativos) · exc: o mesmo com P−E · cdi: Π(1+P)−1 / Π(1+|B|)−1
function valW(sr,g,w,modo){const o=w.i0-sr.i0,L=w.i1-w.i0+1;let tem=false;for(let i=0;i<L;i++)if(g.tem[o+i]){tem=true;break}if(!tem)return null;
  if(modo=="cdi"){let p=1,b=1;for(let i=0;i<L;i++){p*=1+g.P[o+i]/1e4;b*=1+g.B[o+i]/1e4}return Math.abs(b-1)>1e-12?(p-1)/(b-1):null}
  let c=0,cum=1;for(let i=0;i<L;i++){c+=(modo=="exc"?g.P[o+i]-g.E[o+i]:g.P[o+i])/1e4*cum;cum*=1+sr.T[o+i]/1e4}return c*1e4}
// um conjunto de linhas de ativo (mesmo fundo) numa janela — base do Top/Bottom e do detalhe do ativo
function uCalc(as,a0,b0){let lb=0,lh=0,pp=1,bb=1,le=0,cr=0,sp0=null,sp1=null,wsum=0,nd=0;
  for(let d=a0;d<=b0;d++){let pb=0,ph=0,bm=0,w=0,sw=0,ws=0,e=0,c=0,tem=false;
    for(const a of as){const j=d-a.i0;if(j<0||j>=a.w.length||a.w[j]==null)continue;tem=true;const wj=a.w[j],sp=a.sp[j];
      pb+=a.pb[j]||0;ph+=a.ph[j]||0;bm+=Math.abs(a.b[j]||0);w+=wj;if(sp!=null){sw+=sp*wj;ws+=wj}e+=wj/100*(CDI[d]||0);c+=wj*(sp||0)/252}
    if(!tem)continue;nd++;wsum+=w;lb+=Math.log1p(pb/1e4);lh+=Math.log1p(ph/1e4);pp*=1+ph/1e4;bb*=1+bm/1e4;le+=Math.log1p(e/1e4);cr+=c;
    if(Math.abs(ws)>1e-9){const s=sw/ws;if(sp0==null)sp0=s;sp1=s}}
  if(!nd)return null;let fin=0,pl=0;as.forEach(a=>{const j=b0-a.i0;if(j>=0&&j<a.w.length&&a.w[j]!=null){fin+=a.fin[j]||0;pl+=a.w[j]}});
  const bruto=Math.expm1(lb)*1e4,total=Math.expm1(lh)*1e4,cdi=Math.expm1(le)*1e4;
  return{bruto,total,hedge:total-bruto,pcdi:Math.abs(bb-1)>1e-12?(pp-1)/(bb-1):null,fin,pl,sp0,sp1,dsp:ok(sp0)&&ok(sp1)?(sp1-sp0)*100:null,cdi,exc:total-cdi,carry:cr,marc:bruto-cdi-cr,wm:wsum/nd,nd}}
function unidades(f,grp,a0,b0){const kf=grp=="ativo"?(a=>a.k):grp=="grupo"?(a=>a.g||"Sem grupo"):(a=>a.s),U={};
  f.ativos.forEach(a=>{if(!a.fi||a.c=="Cash")return;if(Math.max(a0,a.i0)>Math.min(b0,a.i0+a.w.length-1))return;let tem=false;
    for(let d=Math.max(a0,a.i0);d<=Math.min(b0,a.i0+a.w.length-1);d++)if(a.w[d-a.i0]!=null){tem=true;break}if(tem)(U[kf(a)]||(U[kf(a)]=[])).push(a)});
  return Object.entries(U).map(([k,as])=>{const r=uCalc(as,a0,b0);if(!r)return null;const a=as[0];return{...r,k,as,cod:a.key,nm:grp=="ativo"?lab(AX[a.key]):k,cat:a.c,grupo:a.g||"Sem grupo",setor:a.s,sub:a.ss,n:as.length}}).filter(Boolean)}
// gap de execução: só CDI+ (a taxa executada e a marcação IAM estão na mesma unidade); marca = spread do dia anterior
function markSp(cod,fi,d){const x=AX[cod];if(!x||d<0)return null;let s=0,w=0;const pick=e=>e.forEach(({f,a})=>{const j=d-a.i0;if(j<0||j>=a.w.length||a.w[j]==null||a.sp[j]==null||!a.w[j])return;s+=a.sp[j]*Math.abs(a.w[j]);w+=Math.abs(a.w[j])});
  pick(x.fa.filter(e=>e.f.i==fi));if(!w)pick(x.fa);return w?s/w:null}
function gapOf(o){if(o.ix!="CDI+"||!ok(o.tx))return null;const m=markSp(norm(o.cod),o.fi,o.d-1);return ok(m)?{m,g:(o.tx-m)*100*(o.side=="C"?1:-1)}:null}

// ---- Trades (lógica do painel antigo: classificação Entre fundos, retorno da posição, contrafactual do grupo)
const trNorm=v=>String(v??"").normalize("NFD").replace(/[\u0300-\u036f]/g,"").toUpperCase().replace(/[^A-Z0-9]/g,"").trim();
const trOps=D.operacoes||[],trSeries=D.explorador?.series||[],trFinite=ok;
const trDias=new Map(Object.entries(D.explorador?.dias||{}).map(([fc,ds])=>[fc,{set:new Set(ds),first:ds.length?ds[0]:Infinity}]));
function trClassifica(ops){const orig=new Map();
  ops.forEach(o=>{const key=o.par||String(o.id);if(!orig.has(key))orig.set(key,{key,o,rows:[]});orig.get(key).rows.push(o)});
  const groups=new Map(),markets=new Map(),ambiguous=new Set();
  orig.forEach(x=>{markets.set(x.key,x.o.mercado=="Primário"?"Primário":"Secundário");if(x.o.mercado=="Primário")return;
    const k=[x.o.d,trNorm(x.o.cod),trNorm(x.o.moeda)].join("|");if(!groups.has(k))groups.set(k,[]);groups.get(k).push(x)});
  groups.forEach(xs=>{const edges=[];
    xs.filter(x=>x.o.side=="C").forEach(a=>xs.filter(x=>x.o.side=="V").forEach(b=>{const x=a.o,y=b.o,fx=Math.abs(x.fin_origem),fy=Math.abs(y.fin_origem);
      if(!x.holder||!y.holder||x.holder==y.holder)return;if(!a.rows.some(r=>b.rows.some(t=>r.fi!=t.fi)))return;
      if(!trFinite(x.tx)||!trFinite(y.tx)||Math.abs(x.tx-y.tx)>0.1+1e-10)return;if(!trFinite(x.fin_origem)||!trFinite(y.fin_origem)||fx<=0||fy<=0)return;
      const diff=Math.abs(fx-fy);if(diff>0.02*fx+1e-8||diff>0.02*fy+1e-8)return;edges.push([a,b])}));
    const degree=new Map();edges.forEach(e=>e.forEach(x=>degree.set(x.key,(degree.get(x.key)||0)+1)));
    edges.forEach(([a,b])=>{if(degree.get(a.key)==1&&degree.get(b.key)==1){markets.set(a.key,"Entre fundos");markets.set(b.key,"Entre fundos")}else{ambiguous.add(a.key);ambiguous.add(b.key)}})});
  return ops.map(o=>({...o,mercado:markets.get(o.par||String(o.id)),ambiguo:ambiguous.has(o.par||String(o.id))}))}
function trBook(series,fis){const out=Array.from({length:N},()=>({f:0,exposure:0,gross:0,p:0,spn:0,spden:0,sp:null,r:null,ok:true,spok:true,reason:"",og:0,pg:0}));
  for(let d=0;d<N;d++)for(const fi of fis){const av=trDias.get(D.fundos[fi].cod);if(av&&d>=av.first&&!av.set.has(d)){out[d].ok=false;out[d].reason="Data do fundo indisponível"}}
  series.forEach(a=>{const pl=D.pl[D.fundos[a.fi].cod]||[];
    a.d.forEach((d,j)=>{const z=out[d],fin=a.f[j],ph=a.ph[j],cap=a.cap?.[j];
      if(!trFinite(fin)){z.ok=false;z.reason="Estoque indisponível";return}
      z.f+=fin;z.gross+=Math.abs(fin);z.og+=Math.abs(a.og?.[j]||0);z.pg+=Math.abs(a.pg?.[j]||0);if(a.reason?.[j])z.reason=z.reason||a.reason[j];
      if(trFinite(cap)&&cap>0)z.exposure+=cap;
      if(trFinite(ph)&&Math.abs(ph)>1e-14){if(!trFinite(pl[d])||pl[d]<=0){z.reason=z.reason||"PL do fundo indisponível"}else z.p+=ph*pl[d];if(!trFinite(cap)||cap<=0)z.reason=z.reason||"Capital original indisponível"}
      if(Math.abs(fin)>1e-6){if(!trFinite(a.sp[j]))z.spok=false;else{z.spn+=fin*a.sp[j];z.spden+=fin}}})});
  out.forEach(z=>{z.sp=z.ok&&z.spok&&Math.abs(z.spden)>1e-6?z.spn/z.spden:null;z.r=z.ok&&!z.reason&&z.exposure>1e-6?z.p/z.exposure:null});return out}
function trEpisodes(book,end){const es=[];let e=null;
  for(let d=0;d<=end;d++){const z=book[d];if(!z.ok){if(e){e.gap=true;e.end=d}continue}const stock=z.og>1e-6,active=stock||Math.abs(z.p)>1e-12;
    if(active){if(!e){e={start:d,end:d,closed:false,gap:false,truncated:d==0||!book[d-1].ok||z.pg>1e-6};es.push(e)}e.end=d;if(!stock){e.exit=d;e.closed=true;e=null}}
    else if(e){e.exit=d;e.closed=true;e=null}}return es}
function trPerformance(book,start,end){let la=0,lc=0,n=0,valid=true,error="";
  for(let d=start;d<=end;d++){const z=book[d],c=D.cdi_referencia?.[d];
    if(!z.ok||!trFinite(z.r)||!trFinite(c)||z.r<=-1||c<=-1){valid=false;if(!error)error=z.reason||`Retorno/exposição indisponível em ${dBR(DT[d])}; não foi estimado.`}
    if(valid){la+=Math.log1p(z.r);lc+=Math.log1p(c);n++}}
  return{n,aa:valid&&n?Math.expm1(la*252/n)-Math.expm1(lc*252/n):null,ret:valid&&n?Math.expm1(la):null,error}}
function trMark(series,o){const same=series.filter(a=>a.fi==o.fi&&trNorm(a.cod)==trNorm(o.cod));for(const a of same){const j=a._dias.get(o.d);if(j!=null&&trFinite(a.sp[j]))return{a,j,sp:a.sp[j],d:o.d}}return null}
function trImpact(series,o,book){const z=book[o.d];if(!z?.ok||z.sp==null||Math.abs(z.f)<1e-10)return null;let mark=trMark(series,o),delta=null;
  if(!mark){const other=series.find(a=>trNorm(a.cod)==trNorm(o.cod)&&a._dias.has(o.d)&&trFinite(a.sp[a._dias.get(o.d)]));if(other)mark={a:other,j:other._dias.get(o.d),sp:other.sp[other._dias.get(o.d)],d:o.d}}
  if(mark&&trFinite(o.qt_atr)&&trFinite(mark.a.q[mark.j])&&Math.abs(mark.a.q[mark.j])>1e-10)delta=(o.side=="C"?1:-1)*Math.abs(o.qt_atr)*mark.a.f[mark.j]/Math.abs(mark.a.q[mark.j]);
  if(!mark||delta==null)return null;const counter=z.f-delta;if(counter<=1e-10)return null;return(z.sp-(z.spn-delta*mark.sp)/counter)*100}
function trConsolida(ops){const G=new Map();
  ops.forEach(o=>{const key=[o.d,o.fi,trNorm(o.cod),o.side,o.mercado,o.ix,o.moeda].join("|");
    if(!G.has(key))G.set(key,{...o,fin:0,qt_atr:0,count:0,txnum:0,txden:0,txmissing:false,qmissing:false,fmissing:false,liqs:new Set(),holders:new Set(),parts:[]});
    const g=G.get(key),w=Math.abs(o.fin||0);g.parts.push(o);g.count++;g.ambiguo=g.ambiguo||o.ambiguo;g.liqs.add(o.liq||"");g.holders.add(o.holder);
    if(trFinite(o.fin))g.fin+=o.fin;else g.fmissing=true;if(trFinite(o.qt_atr))g.qt_atr+=Math.abs(o.qt_atr);else g.qmissing=true;if(trFinite(o.tx)){g.txnum+=w*o.tx;g.txden+=w}else g.txmissing=true});
  return[...G.values()].map(g=>({...g,fin:g.fmissing?null:g.fin,qt_atr:g.qmissing?null:g.qt_atr,tx:!g.txmissing&&g.txden?g.txnum/g.txden:null,liq:g.liqs.size==1?[...g.liqs][0]:null,liq_label:g.liqs.size==1?dBR([...g.liqs][0]):"Múltiplas",holder:[...g.holders].join(", ")}))}
let CLSALL=null;const clsAll=()=>CLSALL||(CLSALL=new Map(trClassifica(trOps).map(o=>[o.id,o])));

// ---- TIR de debêntures (idêntico ao painel antigo)
const DB3=D.deb2||{papeis:[],F:[],fundos:{},erro:"",falhas:[],base:"",anbima:null};
const DB3S={view:"papel",busca:"",fk:"",amort:true};
const db3F=DB3.F||[],db3Pap=DB3.papeis||[],db3Nome=h=>DB3.fundos?.[h]||h;
const DB3_SPREAD=new Set(["CDI+","IPCA+","PRE"]),DB3_SUSP=60;
const DB3_GRADE=[-0.3,-0.2,-0.1,-0.07,-0.05,-0.03,-0.02,-0.01,-0.005,-0.002,-0.001,-0.0005,-0.0002,-0.0001,0,0.0001,0.0002,0.0005,0.001,0.002,0.005,0.01,0.02,0.03,0.05,0.07,0.1,0.15,0.2,0.3,0.5,0.75,1,1.5,2];
function db3Irr(ts,vs){const f=r=>{let s=0;const l=Math.log1p(r);for(let i=0;i<ts.length;i++)s+=vs[i]*Math.exp(-ts[i]*l);return s};
  const bis=(lo,hi,flo)=>{for(let k=0;k<200;k++){const m=(lo+hi)/2,fm=f(m);if(flo*fm<=0)hi=m;else{lo=m;flo=fm}}return(lo+hi)/2};
  const flo=f(-0.05),fhi=f(0.05);if(isFinite(flo)&&isFinite(fhi)&&flo*fhi<=0)return bis(-0.05,0.05,flo);
  const pts=DB3_GRADE.map(r=>[r,f(r)]);let best=null;
  for(let i=0;i<pts.length-1;i++){const[a,fa]=pts[i],[b,fb]=pts[i+1];if(isFinite(fa)&&isFinite(fb)&&fa*fb<=0){const c=Math.abs((a+b)/2);if(!best||c<best.c)best={a,fa,b,c}}}
  return best?bis(best.a,best.b,best.fa):NaN}
const db3aa=r=>Math.pow(1+r,252)-1;
function db3Met(ev){const s=ev.filter(e=>Math.abs(e[2])>1e-9).slice().sort((a,b)=>a[1]-b[1]||(a[0]<b[0]?-1:a[0]>b[0]?1:0));if(s.length<2)return null;
  const t0=s[0][1],tE=s[s.length-1][1];if(!(tE>t0))return null;
  const ts=s.map(e=>e[1]-t0),vs=s.map(e=>e[2]),f0=db3F[t0],rel=s.map(e=>db3F[e[1]]/f0),fE=db3F[tE]/f0,n=s.length-1;
  let vc=0;for(let i=0;i<n;i++)vc-=vs[i]*fE/rel[i];
  const tir=db3aa(db3Irr(ts,vs)),cdi=db3aa(db3Irr(ts,vs.slice(0,n).concat([vc]))),spread=db3aa(db3Irr(ts,vs.map((v,i)=>v/rel[i])));
  if(!isFinite(tir))return{erro:"sem solução (os fluxos não trocam de sinal)",du:tE-t0,d0:s[0][0],dE:s[s.length-1][0]};
  return{tir,cdi,spread,pct:(cdi>0&&tir>0)?tir/cdi:NaN,ret:Math.pow(1+tir,(tE-t0)/252)-1,du:tE-t0,d0:s[0][0],dE:s[s.length-1][0]}}
const db3Evs=p=>p.ev.filter(e=>DB3S.amort||!e[6]);
const DB3M=new Map();const db3MetP=p=>{if(p.excl)return null;const k=p.key+"|"+DB3S.amort;if(!DB3M.has(k))DB3M.set(k,db3Met(db3Evs(p)));return DB3M.get(k)};
function db3PorIdx(ps,getIdx,getV,getW){const G={};ps.forEach(p=>{const v=getV(p),w=getW(p);if(v==null||!isFinite(v)||!(w>0))return;const k=getIdx(p)||"–",g=G[k]||(G[k]={n:0,d:0,c:0});g.n+=v*w;g.d+=w;g.c++});
  return Object.entries(G).map(([idx,g])=>({idx,v:g.n/g.d,n:g.c,w:g.d})).sort((a,b)=>b.w-a.w)}
const db3CV=p=>(p.txc!=null&&p.txv!=null&&p.fc>0&&p.fv>0&&DB3_SPREAD.has(p.txop_idx))?(p.txc-p.txv)*100:null;
function db3CVGrupo(ps){let n=0,d=0,c=0;ps.forEach(p=>{const v=db3CV(p);if(v==null)return;const w=Math.min(p.fc,p.fv);n+=v*w;d+=w;c++});return{v:d>0?n/d:null,n:c,m:ps.length}}
const db3Cod=v=>String(v??"").trim().toUpperCase();
const db3RotP=p=>[p.tk!==p.cod?p.tk:"",p.venc?"venc. "+p.venc:"",p.cod].filter(Boolean).join(" | ");
function db3Entidade(){const vazio={papeis:[],funds:[],fk:"",rot:""},q=trNorm(DB3S.busca);if(!q)return vazio;let m;
  if(DB3S.view==="papel"){const exatos=db3Pap.filter(p=>db3Cod(p.cod)===db3Cod(DB3S.busca)),encontrados=exatos.length?exatos:db3Pap.filter(p=>trNorm(p.tk)===q),porCod=new Map();
    for(const p of encontrados){const cod=db3Cod(p.cod);if(cod&&(!porCod.has(cod)||(!porCod.get(cod).venc&&p.venc)))porCod.set(cod,p)}
    if(porCod.size!==1)return{...vazio,emissoes:[...porCod.values()].sort((a,b)=>db3RotP(a).localeCompare(db3RotP(b),"pt-BR"))};
    const cod=porCod.keys().next().value;m=db3Pap.filter(p=>db3Cod(p.cod)===cod)}
  else{let gs=new Set(db3Pap.filter(p=>trNorm(p.grupo)===q||trNorm(p.tk)===q||trNorm(p.cod)===q).map(p=>p.grupo));
    if(!gs.size){const c=[...new Set(db3Pap.map(p=>p.grupo))].filter(g=>trNorm(g).includes(q));if(c.length===1)gs=new Set(c)}m=db3Pap.filter(p=>gs.has(p.grupo))}
  if(!m.length)return vazio;const hs=[...new Set(m.map(p=>p.h))];
  hs.sort((a,b)=>(m.some(p=>p.h===b&&p.aberto)-m.some(p=>p.h===a&&p.aberto))||db3Nome(a).localeCompare(db3Nome(b),"pt-BR"));
  const fk=hs.includes(DB3S.fk)?DB3S.fk:hs[0];
  const papeis=m.filter(p=>p.h===fk).sort((a,b)=>(b.aberto-a.aberto)||b.mtm-a.mtm||a.tk.localeCompare(b.tk)||a.cod.localeCompare(b.cod));
  return{papeis,funds:hs,fk,rot:DB3S.view==="papel"?db3RotP(papeis[0]):m[0].grupo}}
function fundoResumo(f){const b=S.b,w=win(f),rj=retW(f,w.a,w.b),ytd=retW(f,Math.max(f.r0,idxDe(DT[b].slice(0,4)+"-01-01")),b);
  const i12=idxGt(addM(DT[b],-12)),r12=retW(f,Math.max(f.r0,i12<0?0:i12),b),t=t2De(f,b),tot=t.find(r=>r.cat=="Total"),ta=t.find(r=>r.cat=="Total Ativos"),cx=t.find(r=>/^Cash/.test(r.cat));
  const G={};f.ativos.forEach(a=>{const j=b-a.i0;if(a.c=="Cash"||j<0||j>=a.w.length||a.w[j]==null)return;G[a.g||"Sem grupo"]=(G[a.g||"Sem grupo"]||0)+a.w[j]});
  const gs=Object.entries(G).sort((x,y)=>y[1]-x[1]);
  return{f,cod:f.cod,nome:f.nome,pl:D.pl[f.cod]?.[b]??null,d1:f.ret[b],pj:rj.pc,ytd:ytd.pc,p12:r12.pc,a12:r12.aa,spc:ta?.sp??null,spf:tot?.sp??null,du:tot?.du??null,cx:cx?.w??0,
    mg:gs[0]?.[0]||"—",mgw:gs[0]?.[1]??null,ng:gs.length,w,rj,i12:r12.n<200}}
function attrRows(f,dim,modo,JW){const i0=Math.min(...JW.map(w=>w.i0)),i1=Math.max(...JW.map(w=>w.i1)),sr=serie(f,dim,i0,i1),pos0=Math.min(...f.ativos.map(a=>a.i0)),b=S.b,fn=DIMS[dim][1];
  const W={},SW={},WS={};let comp=false;f.ativos.forEach(a=>{const j=b-a.i0;if(j<0||j>=a.w.length||a.w[j]==null)return;const k=fn(a,b);W[k]=(W[k]||0)+a.w[j];
    if(a.c!="Cash"&&a.sp[j]!=null){SW[k]=(SW[k]||0)+a.sp[j]*a.w[j];WS[k]=(WS[k]||0)+a.w[j]}if(a.c=="Cash"&&a.s=="Compromissada")comp=true});
  const rows=Object.entries(sr.G).map(([k,g])=>{const r={k,nome:dim=="cat"&&k=="Cash"&&comp?"Cash + Compromissada":k,w:W[k]??null,sp:WS[k]?SW[k]/WS[k]:null,cash:k=="Cash"};
    JW.forEach(w=>{r[w.t]=w.i0<pos0-5?null:valW(sr,g,w,modo)});return r}).filter(r=>JW.some(w=>r[w.t]!=null));
  rows.sort((x,y)=>(x.cash-y.cash)||((y.w??-1e9)-(x.w??-1e9)));
  const FO=D.fora?.[f.cod],tot={nome:"Total = fundo",tot:1,w:sum(rows,r=>r.w)},res={nome:FO?"Resíduo (cota − cálculo)":"Taxas, despesas e resíduo",res:1},fo=FO&&{nome:"Despesas, CPR e hedge s/ posição",res:1};
  JW.forEach(w=>{const R=retW(f,w.i0,w.i1);const fundo=modo=="bps"?(ok(R.fr)?R.fr*1e4:null):modo=="exc"?R.ex:R.pc;tot[w.t]=fundo;
    if(modo!="cdi"){let x=0,c=1;if(FO)for(let d=w.i0;d<=w.i1;d++){x+=(FO[d]||0)*c;c*=1+sr.T[d-sr.i0]/1e4}if(fo)fo[w.t]=x;res[w.t]=ok(fundo)?fundo-sum(rows,r=>r[w.t])-x:null}});
  return{rows,res,tot,sr,fo}}
function detCat(f,tr,nc,teste,JW,modo){const nx=tr.nextElementSibling;if(nx&&nx.classList.contains("det")){nx.remove();return}
  const n=document.createElement("tr");n.className="det";tr.after(n);const sel=f.ativos.filter(teste);
  const blocos=JW.map(w=>{const len=w.i1-w.i0+1,T=new Float64Array(len),link=new Float64Array(len);let cum=1;
    if(modo!="cdi"){f.ativos.forEach(a=>{for(let d=Math.max(w.i0,a.i0);d<=Math.min(w.i1,a.i0+a.w.length-1);d++){const j=d-a.i0;if(a.w[j]!=null)T[d-w.i0]+=a.ph[j]||0}});for(let i=0;i<len;i++){link[i]=cum;cum*=1+T[i]/1e4}}
    const L=sel.map(a=>{let p=1,bb=1,c=0,tem=false;for(let d=Math.max(w.i0,a.i0);d<=Math.min(w.i1,a.i0+a.w.length-1);d++){const j=d-a.i0;if(a.w[j]==null)continue;tem=true;
        p*=1+(a.ph[j]||0)/1e4;bb*=1+Math.abs(a.b[j]||0)/1e4;c+=((a.ph[j]||0)-(modo=="exc"?a.w[j]/100*(CDI[d]||0):0))*link[d-w.i0]}
      return{a,v:!tem?null:modo!="cdi"?c:Math.abs(bb-1)>1e-12?(p-1)/(bb-1):null}}).filter(x=>ok(x.v));
    const top=[...L].sort((a,b)=>b.v-a.v).slice(0,5),bot=[...L].sort((a,b)=>a.v-b.v).slice(0,5);
    const li=x=>`<tr><td class="l">${aL(x.a.key)}</td><td>${modo=="cdi"?pc(x.v,0):cs(x.v,1)}</td></tr>`,em=`<tr><td colspan="2">—</td></tr>`,u=modo=="cdi"?"% CDI":"bps";
    return `<div style="flex:1 1 240px;min-width:240px"><b>${esc(w.t)}</b><table class="t ns"><tr><th class="l">Melhores</th><th>${u}</th></tr>${top.map(li).join("")||em}<tr><th class="l">Piores</th><th>${u}</th></tr>${bot.map(li).join("")||em}</table></div>`}).join("");
  n.innerHTML=`<td colspan="${nc}"><div style="display:flex;flex-wrap:wrap;gap:14px">${blocos}</div></td>`}
// ---- evolução e % CDI por grupo: caixas "Evolução diária" e "PnL em % CDI" do painel original (filtros, chips, heatmap)
const GF={cat:a=>a.c,set:a=>a.s,grp:a=>a.g||"Sem grupo"},GN={cat:"Categoria",set:"Setor",grp:"Grupo econômico"},GB={};
const PAL=["#2a78d6","#EC7000","#1baf7a","#e34948","#9775fa","#eda100","#0b7285","#a61e4d","#74b816","#868e96","#e87ba4","#4a3aa7","#8a5a00","#5f3dc4"],corGI={};let cgi=0;
const corG=(g,grp)=>grp=="cat"?corCat(g):corGI[g]||(corGI[g]=PAL[(cgi++)%PAL.length]);
const rtN=r=>r==null||r<0?"Sem rating":D.ratings[r];
function gruposDe(f,grp){const W={},fn=GF[grp],b=S.b;f.ativos.forEach(a=>{const j=b-a.i0;if(j>=0&&j<a.w.length&&a.w[j]!=null&&Math.abs(a.w[j])>1e-9){const k=fn(a);W[k]=(W[k]||0)+Math.abs(a.w[j])}});
  let ks=Object.keys(W);if(grp=="set")ks=ks.filter(k=>k!="Sem setor");return grp=="cat"?ordCat(ks):ks.sort((x,y)=>W[y]-W[x])}
function passa(a,j,st){if(st.rat){const r=Array.isArray(a.rt)?a.rt[j]:a.rt;if(!st.rat.has(r??-1))return false}const du=a.du[j],sp=a.sp[j];
  return!(st.dmin!=null&&!(du>=st.dmin)||st.dmax!=null&&!(du<=st.dmax)||st.smin!=null&&!(sp>=st.smin)||st.smax!=null&&!(sp<=st.smax))}
// faixa robusta do eixo (p5–p95 com folga, sempre mostrando 100%)
const faixa=v=>{const s=v.filter(ok).sort((a,b)=>a-b);if(s.length<5)return null;const q=p=>s[Math.min(s.length-1,Math.max(0,Math.floor(p*(s.length-1))))],lo=q(.05),hi=q(.95),pad=(hi-lo)*.1||10;return[Math.min(lo-pad,100),Math.max(hi+pad,100)]};
function gbox(el){const f=fP(),k=el.dataset.gbox,key=f.cod+"|"+k,st=GB[key]||(GB[key]={grp:"cat",modo:"pl",per:"acum",hl:new Set(),rat:null,dmin:null,dmax:null,smin:null,smax:null,open:false});
  const w=win(f),gs=gruposDe(f,st.grp),gS=new Set(gs),muitos=gs.length>20,fn=GF[st.grp],inp=(c,p)=>`<input class="sel num" type="number" step="0.1" data-gf="${c}" placeholder="${p}" value="${st[c]??""}">`;
  // chips = legenda: cinza até ser clicado; com mais de 20 grupos mostra os 20 maiores (+ os destacados) e a busca
  const chips=()=>(muitos?gs.filter((g,i)=>i<20||st.hl.has(g)):gs).map(g=>{const on=st.hl.has(g),c0=corG(g,st.grp),c=cinza(c0)?"var(--tx)":c0;return `<span class="chip cl ${on?"on":""}" data-gc="${esc(g)}"${on?` style="border-color:${c}"`:""}><span class="dot" style="background:${on?c:"var(--gry)"}"></span>${esc(g)}</span>`}).join("")
    +`<span class="chip cl" data-glimpa title="Volta todas as séries para cinza">limpar</span>`+(muitos?`<input class="sel" list="dlg${k}" data-gq placeholder="buscar (${gs.length} grupos)" style="width:190px"><datalist id="dlg${k}">${gs.map(g=>`<option value="${esc(g)}">`).join("")}</datalist>`:"")
    +(st.hl.size?"":`<span class="hint">clique num grupo (aqui ou na linha) para destacar</span>`);
  purge(el);el.innerHTML=`<div class="ctl">${k=="A"?tg("data-gm",st.modo,[["pl","% PL"],["sp","Spread CDI+"],["du","Duration"]])+'<span class="sep"></span>':""}${tg("data-gg",st.grp,Object.entries(GN))}${k=="B"?'<span class="sep"></span>'+tg("data-gp",st.per,[["acum","Acumulado no período"],["sem","Semanal"],["mes","Mensal"]]):""}</div>
    <div class="ctl"><details class="ms" data-gms ${st.open?"open":""}><summary>Rating ${st.rat?`(${st.rat.size})`:"(todos)"} ▾</summary><div class="op"><label><b><input type="checkbox" data-grall ${!st.rat?"checked":""}> todos</b></label>${f.ratings.map(r=>`<label><input type="checkbox" data-gr="${r}" ${!st.rat||st.rat.has(r)?"checked":""}> ${esc(rtN(r))}</label>`).join("")}</div></details>
    <span class="sep"></span>Duration ${inp("dmin","mín")}–${inp("dmax","máx")}<span class="sep"></span>Spread ${inp("smin","mín")}–${inp("smax","máx")}<span class="btn" data-gclr>Limpar filtros</span></div>
    <div class="ctl" data-gchips>${chips()}</div>
    <div class="ch" data-gch style="height:360px"></div>${k=="B"?`<h4 class="sub4">Heatmap mensal (% CDI) · 12 meses até ${dBR(DT[w.b])}</h4><div class="ch" data-ghm></div>`:""}`;
  // soma por grupo, dia a dia, na janela [a0, b0], com os filtros de rating, duration e spread
  const acc=(a0,b0)=>{const n=b0-a0+1,A={},z=()=>new Float64Array(n);
    f.ativos.forEach(a=>{const g=fn(a);if(!gS.has(g))return;const s0=Math.max(a0,a.i0),e0=Math.min(b0,a.i0+a.w.length-1);
      for(let d=s0;d<=e0;d++){const j=d-a.i0,wj=a.w[j];if(wj==null||!passa(a,j,st))continue;const x=A[g]||(A[g]={w:z(),sw:z(),ws:z(),dw:z(),wd:z(),ph:z(),bb:z()}),i=d-a0;
        x.w[i]+=wj;if(a.sp[j]!=null){x.sw[i]+=a.sp[j]*wj;x.ws[i]+=wj}if(a.du[j]!=null){x.dw[i]+=a.du[j]*wj;x.wd[i]+=wj}x.ph[i]+=a.ph[j]||0;x.bb[i]+=Math.abs(a.b[j]||0)}});return{A,n,X:DT.slice(a0,b0+1)}};
  const{A,n,X}=acc(w.a,w.b),G=gs.filter(g=>A[g]),ch=el.querySelector("[data-gch]");
  const per=fk=>{const ks=[],ix={};X.forEach(d=>{const q=fk(d);if(!(q in ix)){ix[q]=ks.length;ks.push(q)}});return[ks,X.map(d=>ix[fk(d)])]};
  const agrega=(A,n,g,ks,mp)=>{const p=new Float64Array(ks.length).fill(1),q=new Float64Array(ks.length).fill(1);for(let i=0;i<n;i++){p[mp[i]]*=1+A[g].ph[i]/1e4;q[mp[i]]*=1+A[g].bb[i]/1e4}return Array.from(p,(v,m)=>Math.abs(q[m]-1)>1e-9?(v-1)/(q[m]-1)*100:null)};
  const mLab=m=>m.slice(5,7)+"/"+m.slice(2,4);
  const chUp=()=>{ch._hi?.();el.querySelector("[data-gchips]").innerHTML=chips()},tog=g=>{st.hl.has(g)?st.hl.delete(g):st.hl.add(g);chUp()};
  if(k=="A"){const u=st.modo=="du"?" anos":"%";
    hiPlot(ch,G.map(g=>{const x=A[g];return{x:X,y:Array.from(x.w,(v,i)=>st.modo=="pl"?v:st.modo=="sp"?(Math.abs(x.ws[i])>1e-9?x.sw[i]/x.ws[i]:null):(Math.abs(x.wd[i])>1e-9?x.dw[i]/x.wd[i]:null)),name:g,_c:corG(g,st.grp),mode:"lines",line:{},hovertemplate:`${esc(g)}: %{y:.2f}${u}<extra></extra>`}}),
      {hovermode:"closest",showlegend:false,yaxis:{title:{text:st.modo=="pl"?"% do PL":st.modo=="sp"?"Spread (CDI+ % a.a.)":"Duration (anos)"}}},st.hl,tog)}
  else{let xs,ys;if(st.per=="acum"){xs=X;ys=G.map(g=>{let p=1,q=1;return Array.from(A[g].ph,(v,i)=>{p*=1+v/1e4;q*=1+A[g].bb[i]/1e4;return Math.abs(q-1)>1e-9?(p-1)/(q-1)*100:null})})}
    else{const[ks,mp]=per(st.per=="sem"?segunda:d=>d.slice(0,7));xs=st.per=="mes"?ks.map(mLab):ks;ys=G.map(g=>agrega(A,n,g,ks,mp))}
    const yr=faixa(ys.flat());
    hiPlot(ch,G.map((g,i)=>({x:xs,y:ys[i],name:g,_c:corG(g,st.grp),mode:st.per=="acum"?"lines":"lines+markers",marker:{size:5},line:{},hovertemplate:`${esc(g)}: %{y:.0f}% CDI<extra></extra>`})),
      {hovermode:"closest",showlegend:false,xaxis:st.per=="mes"?{type:"category"}:{},yaxis:{ticksuffix:"%",title:{text:"% do CDI"},...(yr?{range:yr}:{})},shapes:[hline(100)]},st.hl,tog);
    // heatmap: sempre 12 colunas (os 12 meses até a data base), com a mesma conta do "Mensal"; não depende do período escolhido
    const m12=Array.from({length:12},(_,i)=>addM(DT[w.b].slice(0,7)+"-01",i-11).slice(0,7)),mi=new Map(m12.map((m,i)=>[m,i])),H=acc(Math.max(f.r0,idxDe(m12[0]+"-01")),w.b),hmp=H.X.map(d=>mi.get(d.slice(0,7)));
    const G12=gs.filter(g=>H.A[g]),zz=G12.map(g=>agrega(H.A,H.n,g,m12,hmp)),zr=faixa(zz.flat())||[0,200],dz=Math.max(100-zr[0],zr[1]-100),hm=el.querySelector("[data-ghm]");hm.style.height=Math.max(300,G12.length*22+70)+"px";
    plot(hm,G12.length?[{type:"heatmap",x:m12.map(mLab),y:G12,z:zz,zmin:100-dz,zmax:100+dz,colorscale:[[0,css("--neg")],[.5,css("--card")],[1,css("--pos")]],showscale:false,xgap:1,ygap:1,
      text:zz.map(r=>r.map(v=>v==null?"":br(v,0))),texttemplate:"%{text}",hovertemplate:"%{y} %{x}: %{z:.0f}% CDI<extra></extra>"}]:[],{margin:{l:190,r:16,t:8,b:30},xaxis:{type:"category",fixedrange:true},yaxis:{autorange:"reversed",gridcolor:"rgba(0,0,0,0)",fixedrange:true},hovermode:"closest",showlegend:false})}
  const re=()=>gbox(el),d=el.querySelector("[data-gms]");d.ontoggle=()=>{st.open=d.open};
  el.onclick=e=>{const t=e.target,b=x=>t.closest(x);let c;
    if(c=b("[data-gm]")){st.modo=c.dataset.gm;re()}else if(c=b("[data-gg]")){Object.assign(st,{grp:c.dataset.gg,hl:new Set()});re()}else if(c=b("[data-gp]")){st.per=c.dataset.gp;re()}
    else if(c=b("[data-gc]"))tog(c.dataset.gc);else if(b("[data-glimpa]")){st.hl.clear();chUp()}else if(b("[data-gclr]")){Object.assign(st,{rat:null,dmin:null,dmax:null,smin:null,smax:null});re()}};
  el.onchange=e=>{const t=e.target;if(t.dataset.gr!=null)st.rat=clica(st.rat,+t.dataset.gr,f.ratings);else if(t.dataset.grall!=null)st.rat=null;else if(t.dataset.gf)st[t.dataset.gf]=t.value===""?null:+t.value;
    else if(t.dataset.gq!=null){const g=t.value;if(gs.includes(g)&&!st.hl.has(g))tog(g);return}else return;re()}}
// curva da linha do Melhores e piores (ativo, grupo ou setor): % CDI hedgeado × bruto com trades; % PL × spread
function curvaRow(f,r,tr,nc){const nx=tr.nextElementSibling;if(nx&&nx.classList.contains("det")){purge(nx);nx.remove();return}
  const w=win(f),as=r.as,X=[],ya=[],yb=[],wl=[],sl=[];let ca=1,cb=1,cc=1,ini=false;
  for(let d=w.a;d<=w.b;d++){let wt=0,pb=0,ph=0,bm=0,sw=0,ws=0,tem=false;as.forEach(a=>{const j=d-a.i0;if(j<0||j>=a.w.length||a.w[j]==null)return;tem=true;wt+=a.w[j];pb+=a.pb[j]||0;ph+=a.ph[j]||0;bm+=Math.abs(a.b[j]||0);if(a.sp[j]!=null){sw+=a.sp[j]*a.w[j];ws+=a.w[j]}});
    if(!ini){if(!tem)continue;ini=true}cb*=1+pb/1e4;ca*=1+ph/1e4;cc*=1+bm/1e4;X.push(DT[d]);ya.push(cc>1+1e-12?(ca-1)/(cc-1)*100:null);yb.push(cc>1+1e-12?(cb-1)/(cc-1)*100:null);wl.push(tem?wt:null);sl.push(Math.abs(ws)>1e-4?sw/ws:null)}
  const ks=new Set(as.map(a=>a.k)),xi=new Map(X.map((x,i)=>[x,i])),T=(D.T||[]).filter(t=>t[1]==f.i&&ks.has(t[2])&&xi.has(DT[t[0]])).map(t=>({t,i:xi.get(DT[t[0]])}));
  const n=document.createElement("tr");n.className="det";tr.after(n);
  if(!X.length){n.innerHTML=`<td colspan="${nc}"><p class="empty">Sem posição na janela.</p></td>`;return}
  n.innerHTML=`<td colspan="${nc}"><div class="dwide"><div class="kp"><span>Início da curva <b>${dBR(X[0])}</b></span><span>Retorno hedgeado <b>${pc(ca-1)}</b></span><span>Retorno bruto <b>${pc(cb-1)}</b></span><span>Benchmark da posição <b>${pc(cc-1)}</b></span>
    <span>Hedgeado <b>${ok(ya.at(-1))?br(ya.at(-1),1)+"% CDI":"—"}</b></span><span>Efeito do hedge <b>${cs(r.hedge,1)}</b> bps do PL</span><span><b>${T.length}</b> trade(s)</span></div>${crh().map(h=>`<div class="ch" style="height:${h}px"></div>`).join("")}</div></td>`;
  const[e1,e2,e3]=n.querySelectorAll(".ch"),m3={l:64,r:16,t:22,b:26},rot=t=>[{xref:"paper",yref:"paper",x:0,y:1,xanchor:"left",yanchor:"bottom",showarrow:false,text:t,font:{size:10.5*FZ,color:css("--mu")}}],cor=p=>p.t[4]=="C"?css("--pos"):css("--neg"),yr=faixa([...ya,...yb]);
  plot(e1,[{x:X,y:yb,name:"Bruto (% CDI)",mode:"lines",line:{color:css("--cdi"),width:2}},{x:X,y:ya,name:"Hedgeado (% CDI)",mode:"lines",line:{color:css("--navyl"),width:2.5}},
    ...(T.length?[{x:T.map(p=>X[p.i]),y:T.map(p=>ya[p.i]),mode:"markers",name:"Trades",marker:{size:T.map(p=>7+Math.min(16,Math.abs(p.t[12]||0)*12)),color:T.map(cor),line:{color:css("--card"),width:1}},
      text:T.map(p=>`${esc(p.t[17]||p.t[2])}<br>${p.t[4]=="C"?"Compra":"Venda"}: ${br(p.t[12],2)}% PL (R$ ${br(p.t[13],2)} mm)`),hovertemplate:"%{text}<extra></extra>"}]:[])],
    {margin:{...m3,t:28},legend:{y:1.01,yanchor:"bottom",x:0},yaxis:{ticksuffix:"%",automargin:false,nticks:5,...(yr?{range:yr}:{})},shapes:[hline(100)]});
  const tk=Y=>T.length?[{x:T.map(p=>X[p.i]),y:T.map(p=>Y[p.i]),mode:"markers",marker:{size:8,color:T.map(cor)},hoverinfo:"skip"}]:[];
  plot(e2,[{x:X,y:wl,name:"% do PL",mode:"lines",fill:"tozeroy",line:{color:css("--blue"),width:1.5},hovertemplate:"%{y:.2f}% PL<extra></extra>"},...tk(wl)],{showlegend:false,margin:{...m3,b:6},xaxis:{showticklabels:false},yaxis:{automargin:false,nticks:3},annotations:rot("% do PL")});
  plot(e3,[{x:X,y:sl,name:"Spread CDI+",mode:"lines",line:{color:css("--lar"),width:2},hovertemplate:"CDI+ %{y:.2f}%<extra></extra>"},...tk(sl)],{showlegend:false,margin:m3,yaxis:{automargin:false,nticks:3},annotations:rot("Spread (CDI+ % a.a.)")});
  // os três gráficos andam juntos no eixo do tempo (zoom ou arraste num vale para os outros)
  const es=[e1,e2,e3];let sy=0;es.forEach(e=>e.on?.("plotly_relayout",ev=>{if(sy)return;const k=ev["xaxis.range[0]"]!=null?{"xaxis.range":[ev["xaxis.range[0]"],ev["xaxis.range[1]"]]}:ev["xaxis.range"]?{"xaxis.range":ev["xaxis.range"]}:ev["xaxis.autorange"]?{"xaxis.autorange":true}:null;
    if(!k)return;sy=1;Promise.all(es.filter(o=>o!=e&&o.layout).map(o=>Plotly.relayout(o,k))).finally(()=>{sy=0})}))}
// alturas da curva do Top / Bottom (% CDI, % PL, spread): somam 400–560 px conforme a altura da tela, para caber a linha seguinte
const crh=()=>{const t=Math.max(300,Math.min(560,innerHeight-360));return[Math.round(t*.44),Math.round(t*.25),Math.round(t*.31)]};
function linhasCart(fs,b){const di=(D.det?.dias||[]).indexOf(b),P=D.det,out=[];
  if(di>=0){for(let i=P.off[di];i<P.off[di+1];i++){const R=P.R[P.r[i]],f=D.fundos[R[0]];if(!fs.includes(f))continue;const k=norm(R[1]),x=AX[k];
      out.push({fundo:f.nome,fcod:f.cod,cod:k,n:R[7]||R[1],cat:R[3],g:R[4],s:R[5],rt:R[6]<0?"Sem rating":D.ratings[R[6]],ix:x?.ix||"",venc:x?.venc||"",w:P.w[i],f:P.f[i],sp:P.s[i],du:P.u[i]})}}
  else fs.forEach(f=>f.ativos.forEach(a=>{const j=b-a.i0;if(j<0||j>=a.w.length||a.w[j]==null)return;
      out.push({fundo:f.nome,fcod:f.cod,cod:a.key,n:a.n,cat:a.c=="Cash"?"Caixa":a.c,g:a.g||"Sem grupo",s:a.s,rt:rtOf(a,b),ix:a.ix,venc:vencOf(a.k),w:a.w[j],f:a.fin[j],sp:a.sp[j],du:a.du[j]})}));
  return{rows:out,det:di>=0}}
function hojeRows(f,d){const R=[],cx={nome:"Caixa",cod:"",w:0,ph:0,pb:0,carry:0,ef:0,res:0,cx:1};
  f.ativos.forEach(a=>{const j=d-a.i0;if(j<0||j>=a.w.length||a.w[j]==null)return;const w=a.w[j],ph=a.ph[j]||0,pb=a.pb[j]||0,sp=a.sp[j],du=a.du[j],sp1=j>0&&a.w[j-1]!=null?a.sp[j-1]:null;
    const carry=w/100*((CDI[d]||0)+(sp||0)*100/252),ef=ok(sp)&&ok(sp1)&&ok(du)?-w/100*du*(sp-sp1)*100:null,res=ph-carry-(ef||0);
    if(a.c=="Cash"){cx.w+=w;cx.ph+=ph;cx.pb+=pb;cx.carry+=carry;cx.res+=res;return}
    const rpos=Math.abs(w)>0.05?ph/w*100:null,esp=(du||0)*Math.abs(ok(sp)&&ok(sp1)?(sp-sp1)*100:0)+Math.abs(sp||0)*100/252+Math.abs(CDI[d]||0)+5;
    R.push({nome:a.n,cod:a.key,g:a.g,c:a.c,w,ph,pb,hg:ph-pb,carry,ef,res,sp,sp1,dsp:ok(sp)&&ok(sp1)?(sp-sp1)*100:null,du,flag:(Math.abs(res)>2?"resíduo > 2 bps":"")||(ok(rpos)&&Math.abs(rpos)>3*esp?"retorno do dia > 3× o explicado por carry + Δtaxa — provável evento/marcação":"")})});
  cx.hg=cx.ph-cx.pb;if(cx.w)R.push(cx);return R}
function renderDebTir(el){const corpo=el.querySelector("#db3Corpo");if(!corpo)return;
  const sgp=(v,c=2)=>v==null||!isFinite(v)?"—":`<span class="${v>=0?"pos":"neg"}">${pc(v,c)}</span>`,bp=v=>v==null||!isFinite(v)?"—":`<span class="${v>=0?"pos":"neg"}">${sg(v,0)}</span>`;
  const dica={papel:[...new Set(db3Pap.map(p=>p.tk))].sort(),grupo:[...new Set(db3Pap.map(p=>p.grupo))].sort((a,b)=>a.localeCompare(b,"pt-BR"))};
  function desenha(){const ent=db3Entidade(),fs=ent.funds.map(h=>`<option value="${esc(h)}" ${h===ent.fk?"selected":""}>${esc(db3Nome(h))}</option>`).join("");
    let h=`<div class="ctl">${tg("data-act-view",DB3S.view,[["papel","Papel"],["grupo","Grupo econômico"]])}<input class="sel" data-act="busca" list="db3Lista" value="${esc(DB3S.busca)}" placeholder="${DB3S.view==="papel"?"Ticker, ISIN ou código IAM":"Grupo econômico ou ticker"}" style="width:220px">
      <datalist id="db3Lista">${dica[DB3S.view].map(v=>`<option value="${esc(v)}">`).join("")}</datalist>Fundo <select class="sel" data-act="fundo" style="max-width:300px">${fs}</select></div>`;
    if(DB3.erro)h+=`<p class="foot neg">Falha ao montar esta caixa: ${esc(DB3.erro)}</p>`;
    if(ent.emissoes?.length>1){h+=`<div class="ctl"><label>Escolha a emissão <select class="sel" data-act="emissao"><option value="">Selecione</option>${ent.emissoes.map(p=>`<option value="${esc(p.cod)}">${esc(db3RotP(p))}</option>`).join("")}</select></label></div><p class="foot">Esse ticker corresponde a mais de uma emissão. A TIR só é exibida após a escolha.</p>`;corpo.innerHTML=h;liga();return}
    if(!ent.papeis.length){h+=`<p class="empty">${DB3S.busca?"Nenhum fundo que compra direto teve essa debênture/grupo.":"Digite o ticker (ou o grupo): uma TIR desde o primeiro trade, sem quebra quando a posição zera."}</p>`;corpo.innerHTML=h;liga();return}
    const P=ent.papeis,inc=P.filter(p=>!p.excl),exc=P.filter(p=>p.excl),aberto=P.filter(p=>p.aberto),dupTk=new Set(P.map(p=>p.tk).filter((t,i,a)=>a.indexOf(t)!==i)),lab_=p=>dupTk.has(p.tk)?`${p.tk} (${p.cod})`:p.tk;
    const nInf=inc.reduce((s,p)=>s+p.ev.filter(e=>e[6]).length,0),todos=[];inc.forEach(p=>db3Evs(p).forEach(e=>todos.push(e.slice(0,7).concat([lab_(p)]))));
    const m=db3Met(todos),mtm=aberto.filter(p=>!p.excl).reduce((s,p)=>s+p.mtm,0),cv=db3CVGrupo(inc);
    const rot=`${esc(db3Nome(ent.fk))} – ${esc(ent.rot)}${P.length>1?` (${P.length} papéis)`:""}`;
    const nota=exc.length?`<span class="neg" title="${esc(exc.map(p=>lab_(p)+": "+p.excl).join("\n"))}">${exc.length} papel(is) fora da TIR</span>`:"";
    h+=!m||m.erro?`<div class="kp"><span><b>${rot}</b> ${!m?"sem retorno calculável":esc(m.erro)}</span>${nota}</div>`:
      `<div class="kp"><span><b>${rot}</b><span class="mini">${dBR(m.d0)} → ${dBR(m.dE)} · ${m.du} dias úteis${m.du<21?" · janela curta: a TIR anualizada amplifica ruído":""}</span></span><span>TIR a.a. <b>${sgp(m.tir)}</b></span><span>CDI+ <b>${sgp(m.spread)}</b></span>
       <span>% do CDI <b>${Number.isFinite(m.pct)?br(m.pct*100,1)+"%":"—"}</b></span><span>Retorno <b>${sgp(m.ret)}</b></span><span>Financeiro hoje <b>R$ ${br(mtm/1e6,2)} mm</b></span>
       <span title="Taxa média ponderada de compra menos a de venda (bps). Peso: o menor entre comprado e vendido. Só CDI+, IPCA+ e PRE.">Compra − venda <b>${bp(cv.v)}</b> bps<span class="mini">${cv.n} de ${cv.m} papel(is)</span></span>${nota}</div>`;
    const showG=P.length>1,cols=(showG?[{g:1}]:[]).concat(P.map(p=>({p,m:db3MetP(p)})));
    const th=cols.map(c=>c.g?`<th style="color:var(--lar)">${DB3S.view==="grupo"?esc(ent.rot):"Total"}<span class="mini">${inc.length} papel(is) · ${aberto.length} aberto(s)</span></th>`:`<th>${esc(c.p.tk)}${c.p.moeda&&c.p.moeda!=="BRL"?" ["+esc(c.p.moeda)+"]":""}<span class="mini">${esc(c.p.cod)} · ${esc(c.p.idx||"—")} · ${c.p.aberto?"aberto":"zerado"} · desde ${dBR(c.p.ini)}</span></th>`).join("");
    const un=(v,ix,fonte,sus)=>v==null||!isFinite(v)?"—":`${sus&&Math.abs(v)>DB3_SUSP?`<span class="neg" title="Taxa média fora do intervalo esperado: confira exec_taxa na origem">⚠ </span>`:""}${br(v,2)}<span class="mini">${esc(ix||"")}${fonte?" · "+esc(fonte):""}</span>`;
    const lista=(L,fonte)=>L.length?L.map(x=>`<div>${br(x.v,2)}<span class="mini">${esc(x.idx)} · ${x.n} papel(is)${fonte?" · "+esc(fonte):""}</span></div>`).join(""):"—";
    const lin=(r,f)=>`<tr><td class="l"><b>${r}</b></td>${cols.map(c=>`<td>${f(c)}</td>`).join("")}</tr>`;
    const gTx=db3PorIdx(inc,p=>p.txop_idx||p.idx,p=>p.txop,p=>p.txd),gHoje=db3PorIdx(aberto.filter(p=>!p.excl&&p.anb),p=>p.anb.idx,p=>p.anb.v,p=>p.mtm);
    h+=`<div class="tw" style="max-height:none"><table class="t ns"><thead><tr><th class="l">${P.length>1?"Papéis":"Papel"}</th>${th}</tr></thead><tbody>
      ${lin("Taxa média das operações",c=>c.g?lista(gTx,""):un(c.p.txop,c.p.txop_idx,"",true))}
      ${lin("Compra − venda (bps)",c=>{if(c.g)return `${bp(cv.v)}<span class="mini">${cv.n} de ${cv.m} papel(is)</span>`;const v=db3CV(c.p);return v==null?`—<span class="mini">${c.p.txc==null?"sem compra com taxa":c.p.txv==null?"sem venda com taxa":"indexador não comparável"}</span>`:`${bp(v)}<span class="mini">compra ${br(c.p.txc,2)} → venda ${br(c.p.txv,2)}</span>`})}
      ${lin(`Taxa hoje${DB3.anbima?" ("+dBR(DB3.anbima)+")":""}`,c=>c.g?lista(gHoje,"pond. pelo financeiro"):(c.p.anb?un(c.p.anb.v,c.p.anb.idx,c.p.anb.fonte,false):"—"))}
      ${lin("Financeiro hoje (R$ mm)",c=>c.g?br(mtm/1e6,2):(c.p.aberto?br(c.p.mtm/1e6,2):"—"))}
      ${lin("TIR a.a.",c=>c.g?(m&&!m.erro?sgp(m.tir):"—"):(c.p.excl?`—<span class="mini neg" title="${esc(c.p.excl)}">fora da TIR</span>`:(c.m&&!c.m.erro?sgp(c.m.tir):"—")))}
      ${lin("CDI+",c=>c.g?(m&&!m.erro?sgp(m.spread):"—"):(c.p.excl?"—":(c.m&&!c.m.erro?sgp(c.m.spread):"—")))}</tbody></table></div>
      <p class="foot">${showG?"A 1ª coluna é o consolidado: TIR única com os fluxos de todos os papéis; taxas ponderadas por financeiro, separadas por indexador. ":""}Taxa média = exec_taxa ponderada pelo financeiro. Taxa hoje = ANBIMA (CDI+ ou IPCA+; %CDI e PRÉ convertidos para CDI+ equivalente).</p>`;
    if(nInf)h+=`<div class="ctl"><label><input type="checkbox" data-act="amort" ${DB3S.amort?"checked":""}> Incluir ${nInf} amortização(ões) inferida(s) pela queda de PU ≥ 25% sem provento</label></div>`;
    const fl=todos.slice().sort((a,b)=>a[1]-b[1]||(a[0]<b[0]?-1:a[0]>b[0]?1:0)).map(e=>({d:e[0],pap:e[7],tipo:e[3],q:e[4],p:e[5],v:e[2]}));
    const tf=tabela([{t:"Data",k:"d",f:dBR},{t:"Papel",k:"pap",l:1},{t:"Tipo",k:"tipo",l:1},{t:"Qtd.",k:"q",f:v=>br(v,0)},{t:"PU",u:"(R$)",k:"p",f:v=>br(v,4)},{t:"Valor",u:"(R$)",k:"v",f:v=>`<span class="${v>=0?"pos":"neg"}">${br(v,2)}</span>`}],fl,{name:"fluxo_tir"});
    h+=`<h3 style="font-size:13px;margin:14px 0 6px;display:flex;gap:8px;align-items:center">Fluxo de caixa <button class="btn sm csv" data-tb="${tf.id}">CSV</button></h3>${tf.html.replace('class="tw"','class="tw" style="max-height:320px"')}
      <p class="foot">Compra/venda = financeiro executado (US$ × PTAX). Provento = provento unitário × quantidade. Vencimento sem operação = quantidade × último PU. MTM D-1 = venda hipotética das posições abertas.</p>`;
    const avs=[];P.forEach(p=>{if(p.excl)avs.push(`${lab_(p)} FORA DA TIR: ${p.excl}`);(p.av||[]).forEach(a=>avs.push(`${lab_(p)}: ${a}`))});
    if(avs.length)h+=`<details><summary class="foot">Avisos (${avs.length})</summary><div class="foot warn">${avs.map(a=>"⚠ "+esc(a)).join("<br>")}</div></details>`;
    if(DB3.falhas?.length)h+=`<p class="foot neg">${DB3.falhas.length} par(es) fundo × papel com erro ficaram de fora: ${esc(DB3.falhas.slice(0,5).join(" · "))}</p>`;
    corpo.innerHTML=h;gcTB();liga()}
  function liga(){corpo.querySelectorAll("[data-act-view]").forEach(x=>x.onclick=()=>{DB3S.view=x.dataset.actView;DB3S.fk="";desenha()});
    corpo.querySelectorAll("[data-act]").forEach(x=>{const a=x.dataset.act;if(a==="busca")x.onchange=()=>{DB3S.busca=x.value.trim();DB3S.fk="";desenha()};
      else if(a==="emissao")x.onchange=()=>{if(x.value){DB3S.busca=x.value;DB3S.fk="";desenha()}};else if(a==="fundo")x.onchange=()=>{DB3S.fk=x.value;desenha()};else if(a==="amort")x.onchange=()=>{DB3S.amort=x.checked;desenha()}})}
  desenha()}
function gruposCalc(fs,a0,b){const G={},pls=sum(fs,f=>D.pl[f.cod]?.[b]),pl0=sum(fs,f=>D.pl[f.cod]?.[a0]);
  fs.forEach(f=>{const sr=serie(f,"grp",a0,b),tw={t:"x",i0:a0,i1:b};f.ativos.forEach(a=>{if(a.c=="Cash")return;const g=a.g||"Sem grupo",x=G[g]||(G[g]={g,s:a.s,fin:0,fin0:0,wsp:0,sp:0,wdu:0,du:0,dv:0,sp0n:0,sp0d:0,sp1n:0,sp1d:0,pnl:0,papers:new Set(),funds:new Set(),rts:{},rt0:null,ix:new Set(),cat:new Set()});
      const j=b-a.i0,j0=a0-a.i0,h1=j>=0&&j<a.w.length&&a.w[j]!=null,h0=j0>=0&&j0<a.w.length&&a.w[j0]!=null;
      if(h1){const w=a.w[j];x.fin+=a.fin[j]||0;x.papers.add(a.key);x.funds.add(f.cod);x.ix.add(a.ix);x.cat.add(a.c);const fw=w/100*(D.pl[f.cod]?.[b]||0);
        if(a.sp[j]!=null){x.wsp+=fw;x.sp+=a.sp[j]*fw}if(a.du[j]!=null){x.wdu+=fw;x.du+=a.du[j]*fw;x.dv+=fw*a.du[j]}const r=rtOf(a,b);x.rts[r]=(x.rts[r]||0)+fw}
      if(h0)x.fin0+=a.fin[j0]||0;if(h0&&!x.rt0)x.rt0=rtOf(a,a0);
      if(h0&&h1&&a.sp[j]!=null&&a.sp[j0]!=null){const fw=Math.abs(a.fin[j]||0);x.sp0n+=a.sp[j0]*fw;x.sp0d+=fw;x.sp1n+=a.sp[j]*fw;x.sp1d+=fw}});
    Object.entries(sr.G).forEach(([g,gg])=>{if(!G[g])return;const v=valW(sr,gg,tw,"bps");if(ok(v))G[g].pnl+=v/1e4*(D.pl[f.cod]?.[a0]||D.pl[f.cod]?.[b]||0)})});
  const tr={};trOps.forEach(o=>{if(o.d<a0+1||o.d>b||!fs.some(f=>f.i==o.fi))return;tr[o.g]=(tr[o.g]||0)+(o.fin||0)});
  return Object.values(G).filter(x=>Math.abs(x.fin)>1e-6||Math.abs(x.fin0)>1e-6).map(x=>{const rt=Object.entries(x.rts).sort((a,b)=>b[1]-a[1])[0]?.[0]||"—",sp=x.wsp?x.sp/x.wsp:null,dsp=x.sp0d?(x.sp1n/x.sp1d-x.sp0n/x.sp0d)*100:null,
      w=pls?x.fin/pls*100:null,w0=pl0?x.fin0/pl0*100:null,dw=ok(w)&&ok(w0)?w-w0:null,al=[];
    if(ok(dsp)&&dsp>25)al.push(`spread abriu ${br(dsp,0)} bps`);if(ok(dw)&&Math.abs(dw)>0.5)al.push(`exposição ${sg(dw,2)} p.p.`);if(x.rt0&&rt!="—"&&x.rt0!=rt)al.push(`rating ${x.rt0} → ${rt}`);
    return{g:x.g,s:x.s,rt,fin:x.fin,w,dw,dfin:x.fin-x.fin0,tr:tr[x.g]||0,np:x.papers.size,nf:x.funds.size,sp,dsp,du:x.wdu?x.du/x.wdu:null,dv:pls?x.dv/pls:null,pnl:x.pnl,pnlb:pl0?x.pnl/pl0*1e4:null,al:al.join(" · "),ix:[...x.ix],cat:[...x.cat]}})}
// simulador pré-trade (aba Concentração antiga, mesma lógica; base = última data)
const CADZ={};(D.cad||[]).forEach(r=>CADZ[r[0]]={cod:r[0],tk:r[1],g:r[2],s:r[3],c:r[4],ix:r[5],sp:r[6],du:r[7],v:r[8],n:r[9]});
const HOLD={};D.fundos.forEach(f=>{const H=HOLD[f.cod]={};f.ativos.forEach(a=>{const j=N-1-a.i0;if(!a.cod||a.c=="Cash"||j<0||j>=a.w.length||a.w[j]==null)return;
  const h=H[a.cod]||(H[a.cod]={w:0,fin:0,sw:0,dw:0,ws:0,wd:0});h.w+=a.w[j];h.fin+=a.fin[j]||0;if(a.sp[j]!=null){h.sw+=a.sp[j]*a.w[j];h.ws+=a.w[j]}if(a.du[j]!=null){h.dw+=a.du[j]*a.w[j];h.wd+=a.w[j]}
  const e=CADZ[a.cod]||(CADZ[a.cod]={cod:a.cod,tk:a.tk,ix:a.ix,sp:a.sp[j],du:a.du[j],v:""});e.c=a.c;if(a.g)e.g=a.g;if(a.s&&a.s!="Sem setor")e.s=a.s;e.g=e.g||"Sem grupo";e.s=e.s||"Sem setor";if(!e.tk)e.tk=a.tk;if(a.n)e.n=a.n})});
const PLB={};D.fundos.forEach(f=>PLB[f.cod]=D.pl[f.cod]?.[N-1]||0);
const heldAvg=(cod,k)=>{let w=0,s=0;Object.values(HOLD).forEach(H=>{const h=H[cod];if(h&&Math.abs(k=="sp"?h.ws:h.wd)>1e-9){w+=k=="sp"?h.ws:h.wd;s+=k=="sp"?h.sw:h.dw}});return w?s/w:null};
const spOf=cod=>CADZ[cod]&&CADZ[cod].sp!=null?CADZ[cod].sp:heldAvg(cod,"sp"),duOf=cod=>CADZ[cod]&&CADZ[cod].du!=null?CADZ[cod].du:heldAvg(cod,"du");
const CZ={modo:"grp",vals:[],nd:1,x:{}};
const czKey=()=>CZ.modo=="grp"?"g":CZ.modo=="set"?"s":"c";
const ordCat=a=>{const o=D.ordem||[];return a.sort((x,y)=>(o.indexOf(x)<0?99:o.indexOf(x))-(o.indexOf(y)<0?99:o.indexOf(y))||String(x).localeCompare(String(y)))};
function czAtivos(){const fs=fSel(),key=czKey(),vs=new Set(CZ.vals);let L=Object.values(CADZ).filter(a=>vs.has(a[key]));if(!CZ.nd)L=L.filter(a=>fs.some(f=>HOLD[f.cod][a.cod])||CZ.x[a.cod]);
  const fin=a=>fs.reduce((s,f)=>s+Math.abs((HOLD[f.cod][a.cod]||{}).fin||0),0),cats=ordCat([...new Set(L.map(a=>a.c))]);return{fs,cats,por:cats.map(c=>L.filter(a=>a.c==c).sort((x,y)=>fin(y)-fin(x)||x.cod.localeCompare(y.cod)))}}
function czBook(f,as){let f0=0,s0=0,d0=0,f1=0,s1=0,d1=0;as.forEach(a=>{const h=HOLD[f.cod][a.cod],x=(CZ.x[a.cod]||{})[f.cod]||0;
    if(h&&Math.abs(h.w)>1e-12){const sp=h.ws?h.sw/h.ws:0,du=h.wd?h.dw/h.wd:0;f0+=h.fin;s0+=h.fin*sp;d0+=h.fin*du;f1+=h.fin;s1+=h.fin*sp;d1+=h.fin*du}if(x){f1+=x;s1+=x*(spOf(a.cod)||0);d1+=x*(duOf(a.cod)||0)}});
  const PL=PLB[f.cod];return{w0:PL?f0/PL*100:null,w1:PL?f1/PL*100:null,s0:Math.abs(f0)>1e-9?s0/f0:null,s1:Math.abs(f1)>1e-9?s1/f1:null,d0:Math.abs(f0)>1e-9?d0/f0:null,d1:Math.abs(f1)>1e-9?d1/f1:null}}
const czCel=(a,b,c)=>`<td>${br(a,c)}${b!=null&&(a==null||Math.abs(b-a)>1e-9)?`<span class="mini">→ <b>${br(b,c)}</b></span>`:""}</td>`;
function czTrades(as,fs){let compra=0,venda=0;as.forEach(a=>fs.forEach(f=>{const x=(CZ.x[a.cod]||{})[f.cod]||0;if(x>0)compra+=x;else venda-=x}));return{compra,venda}}
const czTradeCel=(as,fs)=>{const t=czTrades(as,fs);return `<td>${br(t.compra)}</td><td>${br(t.venda)}</td>`};
function czCons(){const{fs,cats,por}=czAtivos();if(!cats.length)return'<p class="empty">Escolha um ou mais grupos econômicos, setores ou categorias.</p>';
  const linha=(nome,as,tot)=>`<tr class="${tot?"tot":""}"><td class="l">${esc(nome)}</td>${czTradeCel(as,fs)}${fs.map(f=>{const b=czBook(f,as);return czCel(b.w0,b.w1,2)+czCel(b.s0,b.s1,2)+czCel(b.d0,b.d1,2)}).join("")}</tr>`;
  return `<div class="tw"><table class="t ns"><thead><tr><th class="l" rowspan="2">Categoria</th><th colspan="2" style="text-align:center">Trades (R$ mm)</th>${fs.map(f=>`<th colspan="3" style="text-align:center">${esc(f.nome)}</th>`).join("")}</tr>
    <tr><th>Compra</th><th>Venda</th>${fs.map(()=>`<th>% PL</th><th>Spread</th><th>Duration</th>`).join("")}</tr></thead><tbody>`+cats.map((c,i)=>linha(c,por[i])).join("")+linha("Total",por.flat(),1)+"</tbody></table></div>"}
const czW=(cod,fc)=>{const h=HOLD[fc][cod],x=(CZ.x[cod]||{})[fc]||0,PL=PLB[fc],w0=h&&PL?h.fin/PL*100:null,w1=PL?((h?h.fin:0)+x)/PL*100:null;return(w0==null?"—":br(w0,2))+(x?`<span class="mini">→ <b>${br(w1,2)}</b></span>`:"")};
function czGrid(){const{fs,cats,por}=czAtivos();if(!cats.length)return"";
  let h=`<div class="tw"><table class="t ns"><thead><tr><th class="l" rowspan="2">Ativo</th><th class="l" rowspan="2">Indexador</th><th rowspan="2">Spread</th><th rowspan="2">Duration</th><th colspan="2" style="text-align:center">Trades (R$ mm)</th>${fs.map(f=>`<th colspan="3" style="text-align:center">${esc(f.nome)}</th>`).join("")}</tr>
    <tr><th>Compra</th><th>Venda</th>${fs.map(()=>`<th>Fin. (R$ mm)</th><th>% PL</th><th>+ Fin. (R$ mm)</th>`).join("")}</tr></thead><tbody>`;
  cats.forEach((cat,i)=>{h+=`<tr class="grp" data-czcat="${esc(cat)}"><td class="l" colspan="4">${esc(cat)}</td>${czTradeCel(por[i],fs)}<td colspan="${fs.length*3}"></td></tr>`;
    por[i].forEach(a=>{const t=czTrades([a],fs);h+=`<tr><td class="l">${aL(norm(a.cod),a.tk||a.cod)}</td><td class="l">${esc(a.ix||"")}</td><td>${br(spOf(a.cod))}</td><td>${br(duOf(a.cod))}</td><td data-cztrade="${esc(a.cod)}">${br(t.compra)}</td><td data-czsale="${esc(a.cod)}">${br(t.venda)}</td>`+
      fs.map(f=>{const hh=HOLD[f.cod][a.cod],x=(CZ.x[a.cod]||{})[f.cod]||0;return `<td>${hh?br(hh.fin):"—"}</td><td data-wp="${esc(a.cod)}|${f.cod}">${czW(a.cod,f.cod)}</td><td><input data-c="${esc(a.cod)}" data-fd="${f.cod}" value="${x?br(x,2):""}"></td>`}).join("")+"</tr>"})});
  return h+"</tbody></table></div>"}
const num=s=>{s=String(s??"").trim();if(!s)return 0;if(s.includes(","))s=s.replace(/\./g,"").replace(",",".");const v=parseFloat(s);return isFinite(v)?v:0};
function checks(){const out=[],b=S.b,w0=win(null);
  const add=(t,itens,info)=>out.push({t,itens,info});
  // 1. total_nav_moeda_fundo
  const tn=[];D.fundos.forEach(f=>{const pl=D.pl[f.cod]?.[b];if(!ok(pl)||pl<=0)return;let n=0,bad=0;f.ativos.forEach(a=>{const j=b-a.i0;if(j<0||j>=a.w.length||a.w[j]==null||Math.abs(a.w[j])<0.05)return;n++;const r=(a.fin[j]||0)/(a.w[j]/100);if(Math.abs(r/pl-1)>0.01)bad++});
    if(bad)tn.push({h:`${esc(f.nome)}: ${bad} de ${n} posições com financeiro/(% PL) ≠ PL (±1%)`,v:bad})});
  add("Financeiro/(% PL) diferente do PL do fundo",tn,"Se o financeiro de cada linha dividido pelo % PL dá o PL do fundo, a coluna é o valor da posição e PL = Σfin/Σ% PL está certo. Se fosse o PL do fundo, a razão variaria linha a linha.");
  // 2. resíduo mensal > 5 bps
  const rs=[];D.fundos.forEach(f=>{if(f.r0<0)return;const a0=Math.max(f.r0,idxGt(addM(DT[b],-12)));let m=null,i0=a0;for(let d=a0;d<=b+1;d++){const mm=d<=b?DT[d].slice(0,7):null;if(m&&mm!=m){
      const sr=serie(f,"cat",i0,d-1),FO=D.fora?.[f.cod];let cum=1,x=0;for(let i=0;i<sr.L;i++){x+=(FO?.[i0+i]||0)*cum;cum*=1+sr.T[i]/1e4}const R=retW(f,i0,d-1),res=ok(R.fr)?R.fr*1e4-(cum-1)*1e4-x:null;if(ok(res)&&Math.abs(res)>5)rs.push({h:`${esc(f.nome)} ${m.slice(5,7)}/${m.slice(2,4)}: cota − ativos − despesas = <b>${sg(res,1)} bps</b>`,v:Math.abs(res)});i0=d}m=mm}});
  add("Resíduo mensal > 5 bps (cota − ativos − despesas)",rs.sort((a,b)=>b.v-a.v),"O mesmo resíduo da linha \"Resíduo (cota − cálculo)\" do attribution: o que sobra depois dos ativos e das despesas/CPR/hedge s/ posição.");
  // 3. PnL não explicado
  const pe=[];const f=fP();if(f){const w=win(f);f.ativos.forEach(a=>{if(a.c=="Cash")return;for(let d=Math.max(w.a,a.i0+1);d<=Math.min(w.b,a.i0+a.w.length-1);d++){const j=d-a.i0,wj=a.w[j];if(wj==null||Math.abs(wj)<0.05||a.w[j-1]==null)continue;
      const r=(a.ph[j]||0)/wj*100,ds=ok(a.sp[j])&&ok(a.sp[j-1])?Math.abs(a.sp[j]-a.sp[j-1])*100:0,esp=(a.du[j]||0)*ds+Math.abs(a.sp[j]||0)*100/252+Math.abs(CDI[d]||0)+5;
      if(Math.abs(r)>3*esp)pe.push({h:`${aL(a.key)} ${dBR(DT[d])}: retorno ${sg(r,0)} bps da posição vs ${br(esp,0)} explicável`,v:Math.abs(r)})}})}
  add(`PnL do dia > 3× (duration·|Δspread| + carry + CDI + 5 bps) · ${esc(nm1(f))}`,pe.sort((a,b)=>b.v-a.v),"Provável amortização/juros, evento ou marcação a conferir. Pagamento não é perda: veja o detalhe do ativo.");
  // 4. sem spread/duration
  const sd=[];D.fundos.forEach(f=>f.ativos.forEach(a=>{const j=b-a.i0;if(a.c=="Cash"||j<0||j>=a.w.length||a.w[j]==null||!a.w[j])return;if(a.sp[j]==null||a.du[j]==null)sd.push({h:`${aL(a.key)} em ${esc(f.nome)} (${br(a.w[j],2)}% PL): sem ${a.sp[j]==null?"spread":""}${a.sp[j]==null&&a.du[j]==null?" e ":""}${a.du[j]==null?"duration":""}`,v:a.w[j]})}));
  add(`Posições sem spread ou duration em ${dBR(DT[b])}`,sd.sort((a,b)=>b.v-a.v),"Ficam fora das médias de spread/duration (antes entravam como zero).");
  // 5. sem marca ANBIMA
  const sa=[];db3Pap.filter(p=>p.aberto&&!/^ANBIMA/.test(p.anb?.fonte||"")&&/DEB/i.test(p.cls||"")).forEach(p=>sa.push({h:`${aL(norm(p.cod))} (${esc(db3Nome(p.h))}): taxa hoje ${p.anb?"pela "+esc(p.anb.fonte):"ausente"}`,v:1}));
  add("Debêntures abertas sem marca ANBIMA",sa,"Taxa indicativa nula na tbhh3003 (papéis marcados por % PU par) ou papel fora da base.");
  const rc=[];D.fundos.forEach(f=>{const C=D.ret_calc?.[f.cod];if(C)for(let d=Math.max(0,b-251);d<=Math.min(b,N-3);d++)if(ok(f.ret[d])&&ok(C[d])&&Math.abs(f.ret[d]-C[d])>1)rc.push({h:`${esc(f.nome)} ${dBR(DT[d])}: cota ${sg(f.ret[d],1)} vs Σ PnL Hedgeado ${sg(C[d],1)} bps`,v:Math.abs(f.ret[d]-C[d])})});
  add("Cota oficial − Σ PnL Hedgeado > 1 bp/dia · 12M",rc.sort((a,b)=>b.v-a.v),"Mede o erro da estimativa usada nos 2 últimos dias (taxas, despesas, CPR e marcação de cota).");
  const pq=[];Object.entries(D.anb||{}).forEach(([c,L])=>{for(let k=1;k<L.length;k++){const[i,t,,p]=L[k],[i0,t0,,p0]=L[k-1];if(i!=i0+1||!ok(p)||!ok(p0)||p-p0>-1)continue;
      const H=(AX[c]?.fa||[]).filter(({a})=>{const j=i-a.i0;return j>=0&&j<a.w.length&&a.w[j]!=null}),du=H.length?H[0].a.du[i-H[0].a.i0]:null;
      if(ok(t)&&ok(t0)&&ok(du)&&p0-p-du*(t-t0)*p0/100<1)continue;
      if(H.length&&!H.some(({a})=>a.pv[i-a.i0])&&!(AX[c]?.deb||[]).some(p=>p.ev.some(e=>e[0]==DT[i]&&/Provento|Amortiza|Vencimento/.test(e[3]))))pq.push({h:`${aL(c)} ${dBR(DT[i])}: % PU par ${br(p0,2)} → ${br(p,2)} sem provento`,v:p0-p})}});
  add("Queda de % PU par ≥ 1 p.p. no dia, sem provento e não explicada pela taxa · papéis em carteira (ANBIMA)",pq.sort((a,b)=>b.v-a.v),"Queda além de duration × Δtaxa indicativa. Provável amortização não registrada, evento de crédito ou erro de marcação.");
  add("Dias estimados",[...EST].map(i=>({h:`${dBR(DT[i])}: retorno = Σ PnL Hedgeado (sem cota oficial)`,v:1})),"Mostrados com sublinhado âmbar.");
  const cz=[];for(let i=0;i<N;i++)if(!(CDI[i]>0.5))cz.push({h:`${dBR(DT[i])}: CDI ${br(CDI[i],2)} bps`,v:1});add("Dias com CDI ~0 (% CDI diário instável)",cz,"");
  const gp=[];trOps.forEach(o=>{const g=gapOf(o);if(g&&Math.abs(g.g)>50)gp.push({h:`${dBR(DT[o.d])} ${esc(D.fundos[o.fi].nome)} ${o.side} ${aL(norm(o.cod))}: taxa ${br(o.tx,2)} vs marca ${br(g.m,2)} (${sg(g.g,0)} bps)`,v:Math.abs(g.g)})});
  add("Trades com |gap| > 50 bps (CDI+)",gp.sort((a,b)=>b.v-a.v),"Provável taxa digitada errada ou papel sem marca.");
  const ex=[];db3Pap.forEach(p=>{if(p.excl)ex.push({h:`${aL(norm(p.cod))} (${esc(db3Nome(p.h))}): fora da TIR — ${esc(p.excl)}`,v:2});(p.av||[]).forEach(a=>ex.push({h:`${aL(norm(p.cod))} (${esc(db3Nome(p.h))}): ${esc(a)}`,v:1}))});(DB3.falhas||[]).forEach(x=>ex.push({h:esc(x),v:3}));
  add("Avisos da TIR de debêntures",ex.sort((a,b)=>b.v-a.v),"");
  return out}
function regTB(cols,rows,name){const id="tb"+(++tbN);TB[id]={cols,rows,o:{name,keep:0},sc:null,dir:1,R:[]};TB[id].o.keep=1;return id}
// ================= GAVETA (ativo e grupo) =================
const DR={on:false,type:null,key:null,list:[],stack:[],f:null};
function openA(cod,list,keep){if(DR.on&&!keep&&(DR.type!="a"||DR.key!=cod))DR.stack.push({type:DR.type,key:DR.key});if(!DR.on)DR.stack=[];if(list)DR.list=list;DR.type="a";DR.key=norm(cod);DR.on=true;drawer()}
function openG(g){if(DR.on&&(DR.type!="g"||DR.key!=g))DR.stack.push({type:DR.type,key:DR.key});if(!DR.on)DR.stack=[];DR.type="g";DR.key=g;DR.on=true;drawer()}
function closeDR(){DR.on=false;DR.stack=[];const el=$("#drw");el.classList.remove("on");$("#dim").classList.remove("on");setTimeout(()=>{if(!DR.on){purge(el);el.innerHTML="";gcTB()}},200);hashSet()}
function drawer(){const el=$("#drw");purge(el);CH=[];try{el.innerHTML=DR.type=="a"?drA(DR.key):DR.type=="g"?drG(DR.key):drN()}catch(err){console.error(err);el.innerHTML=`<p class="neg">Erro: ${esc(err.message)}</p>`}
  el.classList.add("on");$("#dim").classList.add("on");el.scrollTop=0;arm();gcTB();hashSet();el.focus?.()}
const dHead=(eb,t,sub,chips)=>`<div class="dh"><div style="min-width:0">${DR.stack.length?`<span class="back" data-back>‹ voltar</span> · `:""}<span class="eb" style="display:inline-flex;cursor:default">${eb}</span><h2>${t}</h2><div class="mu">${sub}</div></div>
  <div class="nav">${DR.list.length>1&&DR.type=="a"?`<button class="btn" data-dnav="-1" title="Anterior (←)">‹</button><button class="btn" data-dnav="1" title="Próximo (→)">›</button>`:""}<button class="btn" data-dclose title="Fechar (Esc)">✕</button></div></div><div style="margin-top:10px">${chips}</div>`;
const kpS=(l,v,s,p)=>`<div class="kpi${p?" p":""}"><div class="l">${l}</div><div class="v" style="font-size:20px">${v}</div><div class="s">${s||""}</div></div>`;
function seriesFA(as,d0,d1){const X=[],SP=[],DU=[],W=[];for(let d=d0;d<=d1;d++){let w=0,s=0,ws=0,u=0,wu=0,h=false;as.forEach(a=>{const j=d-a.i0;if(j<0||j>=a.w.length||a.w[j]==null)return;h=true;w+=a.w[j];if(a.sp[j]!=null){s+=a.sp[j]*a.w[j];ws+=a.w[j]}if(a.du[j]!=null){u+=a.du[j]*a.w[j];wu+=a.w[j]}});
  X.push(DT[d]);W.push(h?w:null);SP.push(ws?s/ws:null);DU.push(wu?u/wu:null)}return{X,SP,DU,W}}
function drA(cod){EXP();const x=AX[cod],cad=CADX[cod];if(!x&&!cad)return dHead("Ativo",esc(cod),"não encontrado","");
  const X=x||{cod,tk:cad.tk,n:cad.n,c:cad.c,s:cad.s,g:cad.g,ix:cad.ix,venc:cad.venc,fa:[],es:[],ops:[],deb:[]};
  const byF=new Map();X.fa.forEach(({f,a})=>{if(!byF.has(f))byF.set(f,[]);byF.get(f).push(a)});
  const funds=[...byF.keys()],f=DR.f&&byF.has(DR.f)?DR.f:byF.has(fP())?fP():funds[0],as=f?byF.get(f):[],w=win(f||null),b=S.b;
  const lastV=k=>{let s=0,ws=0;as.forEach(a=>{const j=b-a.i0;if(j<0||j>=a.w.length||a.w[j]==null||a[k][j]==null)return;s+=a[k][j]*a.w[j];ws+=a.w[j]});return ws?s/ws:null};
  const sp=lastV("sp")??cad?.sp,du=lastV("du")??cad?.du,rt=as.length?rtOf(as[0],b):"—",anbP=X.deb.find(p=>p.anb),anb=anbP?.anb,cx=X.c=="Cash",pu=(D.anb?.[X.cod]||[]).at(-1)?.[3],fonte=anb?(anb.fonte=="spread_cdi"?"spread da view":anb.fonte):"",wpl=as.length?sum(as,a=>held(a,b)?a.w[b-a.i0]:0):null;
  const chips=[X.c&&`<span class="chip" style="border-color:${corCat(X.c)};color:${corCat(X.c)}">${esc(X.c)}</span>`,X.ix&&`<span class="chip">${esc(X.ix)}</span>`,X.g&&`<span class="chip">${gL(X.g)}</span>`,X.s&&`<span class="chip">${esc(X.s)}${X.ss&&X.ss!=X.s?" / "+esc(X.ss):""}</span>`,
    !cx&&`<span class="chip">rating ${esc(rt)}</span>`,X.venc&&`<span class="chip">venc. ${dBR(X.venc)}</span>`].filter(Boolean).join("");
  let h=dHead(`Ativo · ${esc(X.cod)}`,esc(lab(X)),esc(X.n||""),chips);
  h+=`<div class="kpis" style="margin-top:14px">${cx?kpS("Financeiro",f?br(sum(as,a=>held(a,b)?a.fin[b-a.i0]:0),2):"—","R$ mm",1):kpS("Spread CDI+",ok(sp)?br(sp,2)+"%":"—","marcação IAM · a.a.",1)+kpS("Duration",ok(du)?br(du,2):"—","anos (Macaulay)")+kpS("Taxa hoje",anb?br(anb.v,2)+"%":"—",anb?`${esc(anb.idx)} · ${esc(fonte)}${DB3.anbima?" · "+dBR(DB3.anbima):""}${ok(pu)?` · ${br(pu,1)}% PU par`:""}`:"sem marca ANBIMA")}${kpS("% PL",ok(wpl)?br(wpl,2)+"%":"—",f?esc(f.nome):"nenhum fundo")}</div>`;
  if(funds.length>1)h+=`<div class="ctl">Fundo dos gráficos: ${funds.map(ff=>`<span class="chip cl ${ff==f?"on":""}" data-drf="${ff.cod}">${esc(ff.nome)}</span>`).join("")}</div>`;
  // posição por fundo
  const pr=funds.map(ff=>{const a_=byF.get(ff),w1=sum(a_,a=>held(a,b)?a.w[b-a.i0]:0),w0=sum(a_,a=>held(a,w.a)?a.w[w.a-a.i0]:0),fin=sum(a_,a=>held(a,b)?a.fin[b-a.i0]:0);
    const s=X.es.filter(s=>s.fi==ff.i),q=d=>{let v=null;s.forEach(z=>{const j=z._dias.get(d);if(j!=null&&ok(z.q[j]))v=(v||0)+z.q[j]});return v},q1=q(b),q0=q(w.a);
    const u=uCalc(a_,w.a,w.b);return{fundo:ff.nome,cod:ff.cod,w:w1,fin,q:q1,dw:w1-w0,dq:ok(q1)&&ok(q0)?q1-q0:null,...(u||{}),pri:ff==f}});
  const tp=tabela([{t:"Fundo",k:"fundo",l:1,f:(v,r)=>r.pri?`<b style="color:var(--lar)">${esc(v)}</b>`:esc(v)},{t:"% PL",k:"w",f:v=>br(v,2)},{t:"Financeiro",u:"(R$ mm)",k:"fin",f:v=>br(v,2)},{t:"Quantidade",k:"q",f:v=>br(v,0)},{t:"Δ % PL",u:`(${pLab()})`,k:"dw",f:v=>cs(v,2)},{t:"Δ qtd.",k:"dq",f:v=>cs(v,0)}],pr,{name:"posicao_"+X.cod,ns:1});
  const tr=tabela([{t:"Fundo",k:"fundo",l:1},{t:"Total",u:"(bps PL)",k:"total",f:v=>`<b>${cs(v,2)}</b>`},{t:"% CDI",k:"pcdi",f:v=>pcd(v,0)},{t:"CDI s/ posição",u:"(bps)",k:"cdi",f:v=>br(v,2)},{t:"Carry",u:"(bps)",k:"carry",f:v=>br(v,2)},{t:"Marcação",u:"(bps, aprox.)",k:"marc",f:v=>cs(v,2)},{t:"Hedge + câmbio",u:"(bps)",k:"hedge",f:v=>cs(v,2)},{t:"Excesso",u:"(bps)",k:"exc",f:v=>cs(v,2)},{t:"Δ spread",u:"(bps)",k:"dsp",f:v=>csi(v,0)}],pr.filter(r=>ok(r.total)),{name:"resultado_"+X.cod,ns:1});
  h+=`<div class="ds"><h4>Posição nos nossos fundos · ${dBR(DT[b])}</h4>${funds.length?tp.html:'<p class="empty">Nenhum fundo nosso tem este ativo na janela de dados.</p>'}</div>`;
  if(funds.length)h+=`<div class="ds"><h4>Resultado na janela · ${pLab()} · ${rng(w)}</h4>${tr.html}<p class="foot">Total = Π(1+PnL hedgeado)−1 em bps do PL. Marcação = bruto − CDI − carry (aprox.; inclui eventos). Amortização/juros não aparecem como perda.</p></div>`;
  // gráficos
  if(f){const i0=Math.min(...as.map(a=>a.i0)),i1=Math.max(...as.map(a=>a.i0+a.w.length-1)),sr=seriesFA(as,i0,i1),ops=X.ops.filter(o=>o.fi==f.i);
    const gA=el=>{const tm=ops.map(o=>{const j=o.d-i0;return{x:DT[o.d],y:o.ix=="CDI+"&&ok(o.tx)?o.tx:sr.SP[j]??null,o}}).filter(p=>ok(p.y));
      plot(el,[{x:sr.X,y:sr.SP,name:"Spread (marcação IAM)",mode:"lines",line:{color:css("--navyl"),width:2},hovertemplate:"CDI+ %{y:.2f}%<extra></extra>",connectgaps:false},
        {x:sr.X,y:sr.DU,name:"Duration",yaxis:"y2",mode:"lines",line:{color:css("--blue"),width:1.5,dash:"dot"},hovertemplate:"%{y:.2f} anos<extra></extra>"},
        ...(tm.length?[{x:tm.map(p=>p.x),y:tm.map(p=>p.y),name:"Trades (y = taxa executada se CDI+)",mode:"markers",marker:{symbol:tm.map(p=>p.o.side=="C"?"triangle-up":"triangle-down"),size:tm.map(p=>9+Math.min(14,Math.abs(p.o.fin||0)*1.5)),color:tm.map(p=>p.o.side=="C"?css("--pos"):css("--neg")),line:{color:css("--card"),width:1}},
          text:tm.map(p=>`${p.o.side=="C"?"Compra":"Venda"} R$ ${br(Math.abs(p.o.fin),2)} mm · taxa ${br(p.o.tx,2)} ${esc(p.o.ix)}`),hovertemplate:"%{text}<extra></extra>"}]:[])],
        {yaxis:{title:{text:"Spread (CDI+ % a.a.)",font:{color:css("--navyl")}}},yaxis2:{title:{text:"Duration (anos)",font:{color:css("--blue")}},overlaying:"y",side:"right",showgrid:false,fixedrange:true},
         shapes:[{type:"rect",xref:"x",yref:"paper",x0:DT[Math.max(w.a,i0)],x1:DT[Math.min(w.b,i1)],y0:0,y1:1,fillcolor:css("--lar"),opacity:.07,line:{width:0}}]})};
    const gB=el=>{const Xs=[],ya=[],yb=[];let ca=1,cb=1,cc=1,ini=false;for(let d=w.a;d<=w.b;d++){let pb=0,ph=0,bm=0,okk=false;as.forEach(a=>{const j=d-a.i0;if(j<0||j>=a.w.length||a.w[j]==null)return;okk=true;pb+=a.pb[j]||0;ph+=a.ph[j]||0;bm+=Math.abs(a.b[j]||0)});
        if(!ini){if(!okk)continue;ini=true}cb*=1+pb/1e4;ca*=1+ph/1e4;cc*=1+bm/1e4;Xs.push(DT[d]);ya.push(cc>1+1e-12?(ca-1)/(cc-1)*100:null);yb.push(cc>1+1e-12?(cb-1)/(cc-1)*100:null)}
      const xi=new Map(Xs.map((x,i)=>[x,i])),tm=ops.filter(o=>xi.has(DT[o.d])&&ok(ya[xi.get(DT[o.d])]));
      plot(el,[{x:Xs,y:yb,name:"Bruto",mode:"lines",line:{color:css("--cdi"),width:1.5},hovertemplate:"bruto %{y:.0f}% CDI<extra></extra>"},{x:Xs,y:ya,name:"Hedgeado",mode:"lines",line:{color:css("--navyl"),width:2.5},hovertemplate:"hedgeado %{y:.0f}% CDI<extra></extra>"},
        ...(tm.length?[{x:tm.map(o=>DT[o.d]),y:tm.map(o=>ya[xi.get(DT[o.d])]),name:"Trades",mode:"markers",marker:{symbol:tm.map(o=>o.side=="C"?"triangle-up":"triangle-down"),size:tm.map(o=>8+Math.min(12,Math.abs(o.fin||0)*1.5)),color:tm.map(o=>o.side=="C"?css("--pos"):css("--neg")),line:{color:css("--card"),width:1}},
          text:tm.map(o=>`${o.side=="C"?"Compra":"Venda"} R$ ${br(Math.abs(o.fin),2)} mm`),hovertemplate:"%{text}<extra></extra>"}]:[])],
        {yaxis:{title:{text:"% do CDI acumulado"},ticksuffix:"%"},shapes:[hline(100)]})};
    const gC=el=>{const hs=new Set([f.nome]),tr_=funds.map((ff,k)=>{const s=seriesFA(byF.get(ff),i0,i1);return{x:s.X,y:s.W,name:ff.nome,_c:corSer(k,ff==f),mode:"lines",line:{},hovertemplate:`${esc(ff.nome)}: %{y:.2f}% PL<extra></extra>`}});
      hiPlot(el,tr_,{yaxis:{title:{text:"% PL"}}},hs,n=>{hs.has(n)?hs.delete(n):hs.add(n);el._hi()})};
    const gD=el=>{const a0=Math.max(i0,idxGt(addM(DT[b],-12))),ms=[];for(let d=a0;d<=Math.min(b,i1);d++){const m=DT[d].slice(0,7);let p=0,q=0,hh=false;as.forEach(a=>{const j=d-a.i0;if(j<0||j>=a.w.length||a.w[j]==null)return;hh=true;p+=a.ph[j]||0;q+=Math.abs(a.b[j]||0)});if(!hh)continue;
        if(!ms.length||ms.at(-1).m!=m)ms.push({m,p:1,b:1});ms.at(-1).p*=1+p/1e4;ms.at(-1).b*=1+q/1e4}
      const ys=ms.map(m=>Math.abs(m.b-1)>1e-12?(m.p-1)/(m.b-1)*100:null);
      plot(el,[{type:"bar",x:ms.map(m=>m.m.slice(5,7)+"/"+m.m.slice(2,4)),y:ys,marker:{color:ys.map(v=>v==null?css("--line"):v>=100?css("--pos"):css("--neg"))},hovertemplate:"%{x}: %{y:.0f}% CDI<extra></extra>"}],{showlegend:false,hovermode:"closest",xaxis:{type:"category"},yaxis:{title:{text:"% do CDI no mês"},ticksuffix:"%"},shapes:[hline(100)]})};
    const gE=el=>{const Xs=[],C=[[],[],[],[]];let s=[0,0,0,0];for(let d=w.a;d<=w.b;d++){let c=0,cr=0,pb=0,ph=0,hh=false;as.forEach(a=>{const j=d-a.i0;if(j<0||j>=a.w.length||a.w[j]==null)return;hh=true;c+=a.w[j]/100*(CDI[d]||0);cr+=a.w[j]*(a.sp[j]||0)/252;pb+=a.pb[j]||0;ph+=a.ph[j]||0});if(!hh)continue;
        s=[s[0]+c,s[1]+cr,s[2]+pb-c-cr,s[3]+ph-pb];Xs.push(DT[d]);s.forEach((v,k)=>C[k].push(v))}
      plot(el,["CDI s/ posição","Carry de spread","Marcação (aprox.)","Hedge + câmbio"].map((n,k)=>({x:Xs,y:C[k],name:n,mode:"lines",line:{color:[css("--cdi"),css("--navyl"),css("--lar"),css("--blue")][k],width:k==2?2.5:1.5,dash:k==0?"dash":"solid"},hovertemplate:`${n}: %{y:.2f} bps<extra></extra>`})),{yaxis:{title:{text:"bps do PL acumulados"},zeroline:true,zerolinecolor:css("--line")}})};
    const AN=D.anb?.[X.cod]||[],gF=el=>{const pv=AN.filter(r=>as.some(a=>{const j=r[0]-a.i0;return j>=0&&j<a.pv.length&&a.pv[j]}));
      plot(el,[{x:AN.map(r=>DT[r[0]]),y:AN.map(r=>r[1]),name:"Taxa indicativa",mode:"lines",line:{color:css("--navyl"),width:2},hovertemplate:"taxa %{y:.4f}%<extra></extra>"},
        {x:AN.map(r=>DT[r[0]]),y:AN.map(r=>r[3]),name:"% PU par (eixo dir.)",yaxis:"y2",mode:"lines",line:{color:css("--lar"),width:1.5},hovertemplate:"%{y:.2f}% PU par<extra></extra>"},
        ...(pv.length?[{x:pv.map(r=>DT[r[0]]),y:pv.map(r=>r[3]),yaxis:"y2",name:"Provento",mode:"markers",marker:{symbol:"diamond",size:8,color:css("--warn")},hovertemplate:"provento<extra></extra>"}]:[])],
        {yaxis:{title:{text:"Taxa indicativa (% a.a.)",font:{color:css("--navyl")}}},yaxis2:{title:{text:"% PU par",font:{color:css("--lar")}},overlaying:"y",side:"right",showgrid:false,fixedrange:true}})};
    const nota=X.ix&&X.ix!="CDI+"?`<p class="foot">Indexador ${esc(X.ix)}: o spread é o CDI+ equivalente da view; a taxa executada (${esc(X.ix)}) não é comparável no mesmo eixo, por isso os trades ficam sobre a linha de spread.</p>`:"";
    h+=`<div class="ds"><h4>Gráficos · ${esc(f.nome)}</h4>${cx?"":card("Spread e duration · histórico com trades",chart(gA,280)+nota,{info:"Faixa laranja = janela do topo. ▲ compra, ▼ venda; tamanho = R$."})}<div class="g2">${card(`% do CDI acumulado · ${pLab()}`,chart(gB,230),{info:"Retorno da posição sobre o benchmark (CDI × peso): hedgeado vs bruto. ▲ compra, ▼ venda."})}${card("% PL por fundo",chart(gC,230))}</div>
      ${cx?"":`<div class="g2">${card("% do CDI por mês · 12M",chart(gD,220))}${card(`Decomposição acumulada · ${pLab()}`,chart(gE,220),{info:"Somas simples por dia (aprox.)."})}</div>`}${AN.length?card("ANBIMA · taxa indicativa e % PU par",chart(gF,240),{info:"tbhh3003, mercado secundário. Taxa nula = papel marcado só por PU. ◆ = dia com provento (juros/amortização) nas nossas posições: a queda de PU nesse dia não é perda."}):""}</div>`}
  // trades
  const C_=clsAll(),ops=X.ops.map(o=>{const c=C_.get(o.id)||o,g=gapOf(o),pl=D.pl[D.fundos[o.fi].cod]?.[o.d];return{...c,fundo:D.fundos[o.fi].nome,pl:ok(o.fin)&&ok(pl)&&pl?o.fin/pl*100:null,mk:g?.m??null,gap:g?.g??null,gl:g?g.g-1:null}}).sort((a,b)=>b.d-a.d);
  const tt=tabela([{t:"Data",k:"d",f:v=>dBR(DT[v])},{t:"Fundo",k:"fundo",l:1},{t:"Lado",k:"side",f:v=>v=="C"?'<span class="pos">Compra</span>':'<span class="neg">Venda</span>'},{t:"R$ mm",k:"fin",f:v=>br(v,2)},{t:"% PL",k:"pl",f:v=>br(v,2)},{t:"Qtd.",k:"qt_atr",f:v=>br(v,0)},{t:"Taxa",k:"tx",f:(v,r)=>`${br(v,2)} <span class="mu">${esc(r.ix)}</span>`},{t:"Marca D-1",k:"mk",f:v=>br(v,2)},{t:"Gap",u:"(bps)",k:"gap",f:v=>cs(v,1)},{t:"Gap líq.",u:"(bps)",k:"gl",f:v=>cs(v,1)},{t:"Mercado",k:"mercado",l:1}],ops,{name:"trades_"+X.cod,max:20});
  if(!cx||ops.length)h+=`<div class="ds"><h4>Trades do ativo · todos os fundos ${ops.length?`<button class="btn sm csv" data-tb="${tt.id}">CSV</button>`:""}</h4>${ops.length?tt.html+'<p class="foot">Gap = (taxa − marca D-1) × 100 × (C +1, V −1); + = bom para o fundo; só CDI+. Gap líquido desconta 1 bp por ponta.</p>':'<p class="empty">Sem trades no histórico carregado.</p>'}</div>`;
  // TIR
  if(X.deb.length){const tl=tabela([{t:"Fundo (holder)",k:"h",l:1},{t:"Posição",k:"ab",l:1},{t:"Desde",k:"ini",f:dBR},{t:"TIR",u:"(% a.a.)",k:"tir",f:v=>ok(v)?cs(v*100,2):"—"},{t:"CDI+",u:"(% a.a.)",k:"sp",f:v=>ok(v)?cs(v*100,2):"—"},{t:"% CDI",k:"pct",f:v=>pcd(v,0)},{t:"Fin. hoje",u:"(R$ mm)",k:"mtm",f:v=>br(v,2)},{t:"C − V",u:"(bps)",k:"cv",f:v=>cs(v,0)}],
      X.deb.map(p=>{const m=db3MetP(p);return{h:db3Nome(p.h),ab:p.aberto?"aberta":"zerada",ini:p.ini,tir:m&&!m.erro?m.tir:null,sp:m&&!m.erro?m.spread:null,pct:m&&!m.erro&&isFinite(m.pct)?m.pct:null,mtm:p.aberto?p.mtm/1e6:null,cv:db3CV(p)}}),{name:"tir_"+X.cod,ns:1});
    h+=`<div class="ds"><h4>TIR realizada desde o 1º trade</h4>${tl.html}<p class="foot"><a class="lk" data-tirgo="${esc(X.deb[0].cod)}">Abrir o detalhe com o fluxo de caixa ›</a></p></div>`}
  // eventos
  const evs=new Map();X.deb.forEach(p=>p.ev.forEach(e=>{if(/Provento|Amortiza|Vencimento|Ajuste/.test(e[3])){const k=e[0]+e[3];if(!evs.has(k))evs.set(k,{d:e[0],tipo:e[3],pu:e[5],inf:e[6],fundos:new Set()});evs.get(k).fundos.add(db3Nome(p.h))}}));
  const flag=[];if(f)as.forEach(a=>{for(let d=Math.max(w.a,a.i0+1);d<=Math.min(w.b,a.i0+a.w.length-1);d++){const j=d-a.i0,wj=a.w[j];if(wj==null||a.w[j-1]==null||Math.abs(wj)<0.01)continue;const r=(a.ph[j]||0)/wj*100,ds=ok(a.sp[j])&&ok(a.sp[j-1])?Math.abs(a.sp[j]-a.sp[j-1])*100:0,esp=(a.du[j]||0)*ds+Math.abs(a.sp[j]||0)*100/252+Math.abs(CDI[d]||0)+5;if(Math.abs(r)>3*esp)flag.push({d:DT[d],r,esp})}});
  const EV=[...evs.values()].sort((a,b)=>a.d<b.d?1:-1);
  if(!cx||EV.length||flag.length)h+=`<div class="ds"><h4>Eventos</h4>${EV.length||flag.length?`<ul class="lst">${EV.slice(0,20).map(e=>`<li><span class="n" style="min-width:70px">${dBR(e.d)}</span><span><span class="warn">${esc(e.tipo)}</span> · PU ${br(e.pu,2)} · ${esc([...e.fundos].join(", "))}</span></li>`).join("")}${flag.map(x=>`<li><span class="n" style="min-width:70px">${dBR(x.d)}</span><span class="warn">⚠ retorno da posição ${sg(x.r,0)} bps vs ${br(x.esp,0)} explicável por carry + Δspread — provável evento ou marcação</span></li>`).join("")}</ul>`:'<p class="empty">Sem eventos no histórico carregado.</p>'}
    <p class="foot">Amortização e juros derrubam o PU mas não são PnL negativo.</p></div>`;
  // irmãos
  const gg=GX[X.g||"Sem grupo"];if(gg&&X.c!="Cash"){const L=[...gg.cods].filter(c=>c!=X.cod).map(c=>{const y=AX[c],cd=CADX[c],hw=(y?.fa||[]).some(({a})=>held(a,b)&&Math.abs(a.w[b-a.i0])>1e-9);let s=null,u=null;
      if(y){let a_=0,b_=0,c_=0,d_=0;y.fa.forEach(({a})=>{const j=b-a.i0;if(j<0||j>=a.w.length||a.w[j]==null)return;if(a.sp[j]!=null){a_+=a.sp[j]*a.w[j];b_+=a.w[j]}if(a.du[j]!=null){c_+=a.du[j]*a.w[j];d_+=a.w[j]}});s=b_?a_/b_:null;u=d_?c_/d_:null}
      return{cod:c,c:y?.c||cd?.c,ix:y?.ix||cd?.ix,venc:y?.venc||cd?.venc,sp:s??cd?.sp,du:u??cd?.du,held:hw}}).sort((a,b)=>b.held-a.held||(a.venc<b.venc?-1:1));
    if(L.length){const ti=tabela([{t:"",k:"held",f:v=>v?'<span class="dot" title="Temos em carteira"></span>':""},{t:"Papel",k:"cod",l:1,f:v=>aL(v)},{t:"Categoria",k:"c",l:1},{t:"Index.",k:"ix",l:1},{t:"Venc.",k:"venc",f:dBR},{t:"Spread",u:"(CDI+)",k:"sp",f:v=>br(v,2)},{t:"Duration",u:"(anos)",k:"du",f:v=>br(v,2)}],L,{name:"irmaos_"+X.cod,ns:1});
      h+=`<div class="ds"><h4>Papéis irmãos · ${gL(X.g)}</h4>${ti.html}<p class="foot">Informação, não sinal: valor relativo pelas irmãs serve só de desempate.</p></div>`}}
  // notas
  const nt=[];if(/DEB/.test(X.c||"")&&!/^ANBIMA/.test(anb?.fonte||""))nt.push("Sem marca ANBIMA (taxa indicativa nula ou papel fora da base).");
  if(f){let ns=0;as.forEach(a=>{for(let d=Math.max(w.a,a.i0);d<=Math.min(w.b,a.i0+a.w.length-1);d++){const j=d-a.i0;if(a.w[j]!=null&&a.w[j]&&a.sp[j]==null)ns++}});if(ns)nt.push(`${ns} dia(s) na janela sem spread na marcação.`)}
  if(estIn(w.a,w.b))nt.push("Os 2 últimos dias da base são estimados (Σ PnL Hedgeado).");X.deb.forEach(p=>(p.av||[]).forEach(a=>nt.push(`TIR (${esc(db3Nome(p.h))}): ${esc(a)}`)));
  if(nt.length)h+=`<div class="ds"><h4>Notas de dados</h4><ul class="lst">${nt.map(t=>`<li class="warn">${t}</li>`).join("")}</ul></div>`;
  if(f){const id=regTB([{t:"Data",k:"d"},{t:"Peso",u:"(% PL)",k:"w"},{t:"Spread",k:"sp"},{t:"Duration",k:"du"},{t:"PnL bruto",u:"(bps)",k:"pb"},{t:"PnL hedgeado",u:"(bps)",k:"ph"},{t:"Bench",u:"(bps)",k:"bm"},{t:"Financeiro",u:"(R$ mm)",k:"fin"},{t:"Taxa",u:"(% a.a.)",k:"tx"},{t:"Quantidade",k:"q"},{t:"Proventos",u:"(R$ mm)",k:"pv"}],
      (()=>{const o=[];const i0=Math.min(...as.map(a=>a.i0)),i1=Math.max(...as.map(a=>a.i0+a.w.length-1));for(let d=i0;d<=i1;d++){const r={d:DT[d],w:null,sp:null,du:null,pb:null,ph:null,bm:null,fin:null};as.forEach(a=>{const j=d-a.i0;if(j<0||j>=a.w.length||a.w[j]==null)return;r.w=(r.w||0)+a.w[j];r.sp=a.sp[j];r.du=a.du[j];r.pb=(r.pb||0)+(a.pb[j]||0);r.ph=(r.ph||0)+(a.ph[j]||0);r.bm=(r.bm||0)+(a.b[j]||0);r.fin=(r.fin||0)+(a.fin[j]||0);r.tx=a.tx?.[j]??null;r.q=(r.q||0)+(a.q?.[j]||0);r.pv=(r.pv||0)+(a.pv?.[j]||0)});if(r.w!=null)o.push(r)}return o})(),"serie_"+X.cod+"_"+f.nome);
    h+=`<div class="ds"><button class="btn csv" data-tb="${id}">Exportar série diária do ativo (CSV)</button></div>`}
  return h}
function drG(g){const G=GX[g];if(!G)return dHead("Grupo",esc(g),"não encontrado","");const fs=fSel(),b=S.b,f0=fP(),w=win(fs.length==1?fs[0]:null);
  const cods=[...G.cods],held_=(c,f)=>(AX[c]?.fa||[]).filter(e=>e.f==f);
  const ff=D.fundos.filter(f=>cods.some(c=>held_(c,f).some(e=>e.a.w.some(v=>v!=null))));
  const exp=ff.map(f=>{let w1=0,w0=0,fin=0;cods.forEach(c=>held_(c,f).forEach(({a})=>{if(held(a,b)){w1+=a.w[b-a.i0];fin+=a.fin[b-a.i0]||0}if(held(a,w.a))w0+=a.w[w.a-a.i0]}));
    const as=cods.flatMap(c=>held_(c,f).map(e=>e.a)),u=uCalc(as,Math.max(w.a,f.r0),w.b);return{f,fundo:f.nome,w:w1,dw:w1-w0,fin,total:u?.total??null,exc:u?.exc??null,pri:f==f0}});
  const tot=sum(exp,r=>r.fin),rts=new Set();cods.forEach(c=>(AX[c]?.fa||[]).forEach(({a})=>{if(held(a,b))rts.add(rtOf(a,b))}));
  let h=dHead("Grupo econômico",esc(g),`${esc(G.s||"")} · ${cods.length} papel(is) · rating ${esc([...rts].join(", ")||"—")}`,"");
  h+=`<div class="kpis" style="margin-top:14px">${kpS("Exposição",`R$ ${br(tot,1)}`,"mm · fundos com posição",1)}${exp.slice(0,3).map(r=>kpS(esc(r.fundo),br(r.w,2)+"%",`% PL · Δ ${sg(r.dw,2)} p.p.`)).join("")}</div>`;
  const te=tabela([{t:"Fundo",k:"fundo",l:1,f:(v,r)=>r.pri?`<b style="color:var(--lar)">${esc(v)}</b>`:esc(v)},{t:"% PL",k:"w",f:v=>br(v,2)},{t:"Δ % PL",u:`(p.p. ${pLab()})`,k:"dw",f:v=>cs(v,2)},{t:"Financeiro",u:"(R$ mm)",k:"fin",f:v=>br(v,2)},{t:"PnL",u:"(bps PL)",k:"total",f:v=>cs(v,2)},{t:"Excesso",u:"(bps)",k:"exc",f:v=>cs(v,2)}],exp,{name:"grupo_fundos",ns:1});
  h+=`<div class="ds"><h4>Exposição por fundo · ${dBR(DT[b])}</h4>${te.html}</div>`;
  // papéis × fundos
  const anbOf=c=>AX[c]?.deb.find(p=>p.anb)?.anb;
  const pr=cods.map(c=>{const x=AX[c],cd=CADX[c],r={cod:c,c:x?.c||cd?.c,ix:x?.ix||cd?.ix,venc:x?.venc||cd?.venc,sp:null,du:null,anb:anbOf(c)?.v??null,any:false};let s=0,ws=0,u=0,wu=0;
    ff.forEach(f=>{let w1=0,w0=0;held_(c,f).forEach(({a})=>{if(held(a,b)){const j=b-a.i0;w1+=a.w[j];if(a.sp[j]!=null){s+=a.sp[j]*a.w[j];ws+=a.w[j]}if(a.du[j]!=null){u+=a.du[j]*a.w[j];wu+=a.w[j]}}if(held(a,w.a))w0+=a.w[w.a-a.i0]});r["w_"+f.cod]=w1||null;r["d_"+f.cod]=w1-w0||null;if(w1)r.any=true});
    r.sp=ws?s/ws:cd?.sp??null;r.du=wu?u/wu:cd?.du??null;return r}).sort((a,b)=>b.any-a.any||(a.venc<b.venc?-1:1));
  const tpp=tabela([{t:"Papel",k:"cod",l:1,f:v=>aL(v)},{t:"Cat.",k:"c",l:1},{t:"Index.",k:"ix",l:1},{t:"Venc.",k:"venc",f:dBR},{t:"Spread",u:"(CDI+)",k:"sp",f:v=>br(v,2)},{t:"Taxa hoje",k:"anb",f:v=>br(v,2)},{t:"Dur.",u:"(anos)",k:"du",f:v=>br(v,2)},
    ...ff.map(f=>({t:esc(f.nome),u:"(% PL)",k:"w_"+f.cod,f:(v,r)=>v?`${br(v,2)}${ok(r["d_"+f.cod])&&Math.abs(r["d_"+f.cod])>0.005?` <span class="mini" style="display:inline">${cs(r["d_"+f.cod],2)}</span>`:""}`:"—"}))],pr,{name:"grupo_papeis",rc:r=>r.any?"":"mut"});
  h+=`<div class="ds"><h4>Papéis do grupo × fundos <button class="btn sm csv" data-tb="${tpp.id}">CSV</button></h4>${tpp.html}<p class="foot">Cinza = papel do cadastro que nenhum fundo tem hoje. Δ % PL na janela ao lado do peso.</p></div>`;
  // gráficos
  const ops=trOps.filter(o=>o.g==g),i0=Math.max(0,idxGt(addM(DT[b],-12)));
  const gx=el=>{const tr_=ff.map((f,k)=>{const Xs=[],Y=[];for(let d=i0;d<=b;d++){let v=0;cods.forEach(c=>held_(c,f).forEach(({a})=>{if(held(a,d))v+=a.fin[d-a.i0]||0}));Xs.push(DT[d]);Y.push(v)}return{x:Xs,y:Y,name:f.nome,stackgroup:"one",mode:"lines",line:{width:.5,color:corSer(k,f==f0)},hovertemplate:`${esc(f.nome)}: R$ %{y:.1f} mm<extra></extra>`}});
    const tm=ops.filter(o=>o.d>=i0&&o.d<=b);if(tm.length)tr_.push({x:tm.map(o=>DT[o.d]),y:tm.map(()=>0),mode:"markers",name:"Trades",marker:{symbol:tm.map(o=>o.side=="C"?"triangle-up":"triangle-down"),size:tm.map(o=>8+Math.min(12,Math.abs(o.fin||0))),color:tm.map(o=>o.side=="C"?css("--pos"):css("--neg"))},text:tm.map(o=>`${o.tk||o.cod} ${o.side=="C"?"Compra":"Venda"} R$ ${br(Math.abs(o.fin),2)} mm · ${esc(D.fundos[o.fi].nome)}`),hovertemplate:"%{text}<extra></extra>"});
    plot(el,tr_,{yaxis:{title:{text:"Exposição (R$ mm)"}}})};
  const gs=el=>{const f=ff.includes(f0)?f0:ff[0];if(!f)return plot(el,[]);const as=cods.flatMap(c=>held_(c,f).map(e=>e.a)),s=seriesFA(as,i0,b);
    plot(el,[{x:s.X,y:s.SP,name:"Spread",mode:"lines",line:{color:css("--navyl"),width:2},hovertemplate:"CDI+ %{y:.2f}%<extra></extra>"},{x:s.X,y:s.DU,name:"Duration",yaxis:"y2",mode:"lines",line:{color:css("--blue"),width:1.5,dash:"dot"},hovertemplate:"%{y:.2f} anos<extra></extra>"}],
      {yaxis:{title:{text:`Spread ${esc(f.nome)} (CDI+)`,font:{color:css("--navyl")}}},yaxis2:{title:{text:"Duration (anos)",font:{color:css("--blue")}},overlaying:"y",side:"right",showgrid:false,fixedrange:true}})};
  h+=`<div class="ds"><h4>Evolução · 12M</h4>${card("Exposição por fundo, com trades",chart(gx,250))}${card("Spread e duration ponderados",chart(gs,230),{info:"Ponderados por % PL no fundo principal; muda com entrada e saída de papéis (efeito composição)."})}</div>`;
  // trades
  const C_=clsAll(),to=ops.filter(o=>o.d>=w.a&&o.d<=w.b).map(o=>{const c=C_.get(o.id)||o,gp=gapOf(o);return{...c,fundo:D.fundos[o.fi].nome,gap:gp?.g??null}}).sort((a,b)=>b.d-a.d);
  const tt=tabela([{t:"Data",k:"d",f:v=>dBR(DT[v])},{t:"Fundo",k:"fundo",l:1},{t:"Papel",k:"cod",l:1,f:v=>aL(norm(v))},{t:"Lado",k:"side",f:v=>v=="C"?'<span class="pos">Compra</span>':'<span class="neg">Venda</span>'},{t:"R$ mm",k:"fin",f:v=>br(v,2)},{t:"Taxa",k:"tx",f:(v,r)=>`${br(v,2)} <span class="mu">${esc(r.ix)}</span>`},{t:"Gap",u:"(bps)",k:"gap",f:v=>cs(v,1)},{t:"Mercado",k:"mercado",l:1}],to,{name:"grupo_trades",max:25});
  h+=`<div class="ds"><h4>Trades do grupo · ${pLab()} · ${rng(w)}</h4>${to.length?tt.html:'<p class="empty">Sem trades na janela.</p>'}</div>`;
  // TIR do grupo
  const ps=db3Pap.filter(p=>p.grupo==g);if(ps.length){const hs=[...new Set(ps.map(p=>p.h))];const rows=hs.map(hh=>{const P=ps.filter(p=>p.h==hh&&!p.excl),todos=[];P.forEach(p=>db3Evs(p).forEach(e=>todos.push(e)));const m=db3Met(todos);
      return{h:db3Nome(hh),n:P.length,tir:m&&!m.erro?m.tir:null,sp:m&&!m.erro?m.spread:null,pct:m&&!m.erro&&isFinite(m.pct)?m.pct:null,mtm:sum(P.filter(p=>p.aberto),p=>p.mtm)/1e6,cv:db3CVGrupo(P).v}});
    const tl=tabela([{t:"Fundo (holder)",k:"h",l:1},{t:"Papéis",k:"n"},{t:"TIR",u:"(% a.a.)",k:"tir",f:v=>ok(v)?cs(v*100,2):"—"},{t:"CDI+",u:"(% a.a.)",k:"sp",f:v=>ok(v)?cs(v*100,2):"—"},{t:"% CDI",k:"pct",f:v=>pcd(v,0)},{t:"Fin. hoje",u:"(R$ mm)",k:"mtm",f:v=>br(v,2)},{t:"C − V",u:"(bps)",k:"cv",f:v=>cs(v,0)}],rows,{name:"grupo_tir",ns:1});
    h+=`<div class="ds"><h4>TIR do grupo (fluxos somados)</h4>${tl.html}</div>`}
  const evs=[];ps.forEach(p=>p.ev.forEach(e=>{if(/Provento|Amortiza|Vencimento/.test(e[3]))evs.push({d:e[0],t:e[3],p:p.tk,h:db3Nome(p.h),v:e[2]})}));
  if(evs.length){const u=new Map();evs.forEach(e=>{const k=e.d+e.t+e.p;if(!u.has(k))u.set(k,e)});h+=`<div class="ds"><h4>Eventos</h4><ul class="lst">${[...u.values()].sort((a,b)=>a.d<b.d?1:-1).slice(0,25).map(e=>`<li><span class="n" style="min-width:70px">${dBR(e.d)}</span><span><span class="warn">${esc(e.t)}</span> · ${esc(e.p)}</span></li>`).join("")}</ul></div>`}
  return h}
// ================= caixas: recolhíveis (lembram o estado) e sob demanda (só calculam quando abertas) =================
const CXF=LS("cx")||{};
const ttl=(t,o)=>`<span class="tgl"></span>${t}${o.info?` <span class="info" title="${esc(o.info)}">ⓘ</span>`:""}`;
const cx=(id,t,body,o={})=>`<div class="card cxb${CXF[id]?" fechado":""}" data-cx="${id}"><h3>${ttl(t,o)}<span class="tools">${o.tools||""}${o.tb?`<button class="btn sm csv" data-tb="${o.tb}" title="Exportar CSV (; e vírgula decimal)">CSV</button>`:""}</span></h3><div class="cb">${body}</div></div>`;
const LZ={};let lzN=0;
const lz=(t,fn,o={})=>{const k="lz"+(++lzN);LZ[k]=fn;return `<details class="card lz" data-lz="${k}" ${o.open?"open":""}><summary><h3>${ttl(t,o)}</h3></summary><div class="lzb"></div></details>`};
function lzFill(d){const fn=LZ[d.dataset.lz];if(!fn)return;delete LZ[d.dataset.lz];CH=[];const b=d.querySelector(".lzb");
  try{b.innerHTML=fn()}catch(err){console.error(err);b.innerHTML=`<p class="neg">Erro: ${esc(err.message)}</p>`}arm();gcTB()}
const kp=(l,v,s,p)=>`<div class="kpi${p?" p":""}"><div class="l">${l}</div><div class="v">${v}</div><div class="s">${s||""}</div></div>`;
const perTxt=w=>S.q=="ALL"?"desde o início":S.q=="1D"?"em "+dBR(DT[w.b]):S.q=="WTD"?"na semana":S.q?"no "+pLab():"no período";

// ================= ABA ATTRIBUTION (as 8 caixas do original, na mesma ordem) =================
function tabAttr(){const f=fP();if(!f)return'<p class="empty">Sem fundos.</p>';
  const todos=D.fundos.length>1?lz(`Todos os fundos · ${pLab()} · ${dBR(DT[S.b])}`,boxTodos,{info:"Clique no nome para trocar o fundo. % CDI: verde ≥ 100%, vermelho < 100%."}):"";
  if(f.r0<0||f.r0>S.b)return todos+`<section class="fund"><h2>${esc(f.nome)}</h2><p class="empty">Sem retorno até ${dBR(DT[S.b])}.</p></section>`;
  return todos+`<section class="fund"><h2>${esc(f.nome)}</h2>${attrFundo(f)}</section>`}
function boxTodos(){const L=D.fundos.map(fundoResumo).filter(r=>r.f.r0>=0&&r.f.r0<=S.b);
  const t=tabela([{t:"Fundo",k:"nome",l:1,f:(v,r)=>`<a class="lk" data-fgo="${r.cod}">${esc(v)}</a>`},{t:"PL",u:"(R$ mm)",k:"pl",f:v=>br(v,1)},
    {t:"1D",u:"(bps)",k:"d1",f:v=>estTag(S.b,S.b,cs(v,1))},{t:pLab(),u:"(% CDI)",k:"pj",f:(v,r)=>estTag(r.w.a,r.w.b,pcd(v,0))},{t:"YTD",u:"(% CDI)",k:"ytd",f:v=>pcd(v,0)},
    {t:"12M",u:"(% CDI)",k:"p12",f:v=>pcd(v,0)},{t:"12M CDI+",u:"(% a.a.)",k:"a12",f:v=>ok(v)?sg(v*100,2):"—"},{t:"Spread",u:"(CDI+)",k:"spf",f:v=>br(v),tip:"Com caixa a spread zero"},
    {t:"Duration",u:"(anos)",k:"du",f:v=>br(v,2)},{t:"Caixa",u:"(% PL)",k:"cx",f:v=>br(v,1)},{t:"Maior grupo",k:"mg",l:1,f:v=>gL(v)},{t:"",u:"(% PL)",k:"mgw",f:v=>br(v,1)}],L,{name:"todos_fundos",fundo:"todos"});
  return `<div class="ctl" style="justify-content:flex-end"><button class="btn sm csv" data-tb="${t.id}">CSV</button></div>`+t.html}
function attrFundo(f){const b=S.b,w=win(f),rw=retW(f,w.a,w.b),JW=memo(`jw|${f.cod}|${b}`,()=>[{t:"1D",i0:b,i1:b},...janelas(f,b)]);
  const R=JW.map(j=>({...retW(f,j.i0,j.i1),t:j.t,i0:j.i0,i1:j.i1})),y12=R.find(r=>r.t=="12M")||R.find(r=>r.t=="Início")||{};
  const t2=t2De(f,b),tot=t2.find(r=>r.cat=="Total"),t2p=b>0?t2De(f,b-1).find(r=>r.cat=="Total"):null,pl=D.pl[f.cod]||[],m0=idxDe(DT[b].slice(0,7)+"-01"),plm=m0>0?pl[m0-1]:null;
  const take=`<p class="take"><b>${esc(f.nome)}</b> rendeu <b>${estTag(w.a,w.b,pc(rw.pc,0))} do CDI</b> ${perTxt(w)} (${rng(w)}): ${pc(rw.fr,2)} contra ${pc(rw.c,2)} do CDI, ${sg(rw.ex,1)} bps de excesso.</p>`;
  const kpis=`<div class="kpis sm">${kp(`% CDI · ${pLab()}`,estTag(w.a,w.b,pc(rw.pc,0)),`${pc(rw.fr,2)} vs CDI ${pc(rw.c,2)} · ${sg(rw.ex,1)} bps`,1)}
    ${kp(`${y12.t||"12M"} · CDI+`,ok(y12.aa)?sg(y12.aa*100,2)+"%":"—",`a.a. · ${pc(y12.pc,0)} do CDI`)}
    ${kp("Spread · Duration",ok(tot?.sp)?"CDI+ "+br(tot.sp,2):"—",`${br(tot?.du,2)} anos${ok(tot?.sp)&&ok(t2p?.sp)?` · D-1 ${csi((tot.sp-t2p.sp)*100,0)} bps`:""}`)}
    ${kp("PL",ok(pl[b])?"R$ "+br(pl[b],0)+" mm":"—",ok(plm)&&ok(pl[b])?`${cs(pl[b]-plm,1)} mm no mês`:"")}</div>`;
  // 1. Performance por janela
  const t1=tabela([{t:"Janela",k:"t",l:1,f:(v,r)=>`<span title="${r.n} dia(s) útil(eis) · ${r.i0==r.i1?dBR(DT[r.i1]):dBR(DT[r.i0])+" a "+dBR(DT[r.i1])}">${v}</span>`},
    {t:"Fundo",k:"fr",f:(v,r)=>estTag(r.i0,r.i1,pc(v,2))},{t:"CDI",k:"c",f:v=>pc(v,2)},{t:"% CDI",k:"pc",f:(v,r)=>pcd(v,r.curto?1:0),hm:v=>heat(v-1,.5)},
    {t:"CDI+",u:"(a.a.)",k:"aa",f:(v,r)=>!ok(v)?"—":r.curto?`<span class="mu" title="Janela curta: anualizar amplifica ruído; prefira o excesso">${sg(v*100,2)}%</span>`:sg(v*100,2)+"%"},
    {t:"Excesso",u:"(bps)",k:"ex",f:v=>cs(v,1)}],R.map(r=>({...r,curto:r.t=="1D"||r.t=="SD"})),{name:"performance_janelas"});
  // distribuição do % CDI diário
  const hv=f.ret.slice(0,b+1).map((r,i)=>r!=null&&CDI[i]?r/CDI[i]*100:null).filter(ok),hs=[...hv].sort((x,y)=>x-y),med=hs.length?hs[Math.floor(hs.length/2)]:null,hj=hv.at(-1);
  const hc=el=>{if(!hv.length)return plot(el,[]);const q=p=>hs[Math.min(hs.length-1,Math.floor(p*hs.length))],lo=Math.min(0,Math.floor(q(.01)/10)*10),hi=Math.max(200,Math.ceil(q(.99)/10)*10);
    plot(el,[{type:"histogram",x:hv.map(x=>Math.max(lo,Math.min(hi,x))),xbins:{start:lo,end:hi+5,size:5},marker:{color:css("--navyl"),line:{color:css("--card"),width:.3}},hovertemplate:"%{x}%: %{y} dias<extra></extra>"}],
      {hovermode:"closest",showlegend:false,xaxis:{ticksuffix:"%"},yaxis:{title:{text:"dias"}},shapes:[{type:"line",x0:med,x1:med,yref:"paper",y0:0,y1:1,line:{dash:"dash",color:css("--cdi")}},{type:"line",x0:hj,x1:hj,yref:"paper",y0:0,y1:1,line:{dash:"dash",color:css("--lar"),width:2}}]})};
  // performance acumulada 12M em % CDI (um ponto por mês)
  const ac=el=>{const i0=Math.max(f.r0,idxDe(addM(DT[b],-12))),X=[],Y=[];let p=1,c=1;for(let i=i0;i<=b;i++){const r=f.ret[i];if(r==null)continue;p*=1+r/1e4;c*=1+(CDI[i]||0)/1e4;
      const m=DT[i].slice(5,7)+"/"+DT[i].slice(0,4),y=c>1?(p-1)/(c-1)*100:null;if(X.at(-1)==m)Y[Y.length-1]=y;else{X.push(m);Y.push(y)}}
    plot(el,X.length?[{x:X,y:Y,mode:"lines+markers",line:{color:css("--navyl"),width:2},marker:{color:css("--lar"),size:7},hovertemplate:"%{x}: %{y:.1f}% CDI<extra></extra>"}]:[],{xaxis:{type:"category"},yaxis:{ticksuffix:"%"},showlegend:false,shapes:[hline(100)]})};
  // 3 e 4: attribution por categoria e por setor (ou grupo, indexador, rating)
  const M=S.m34,nmM={cdi:"% CDI",bps:"Retorno em bps do PL",exc:"Excesso s/ CDI em bps do PL"}[M],tgM=tg("data-m34",M,[["cdi","% CDI"],["bps","Retorno (bps do PL)"],["exc","Excesso s/ CDI"]]);
  const A3=memo(`at|${f.cod}|${b}|cat|${M}`,()=>attrRows(f,"cat",M,JW)),A4=memo(`at|${f.cod}|${b}|${S.d4}|${M}`,()=>attrRows(f,S.d4,M,JW));
  const jm=(JW.find(x=>x.t=="MTD")||JW.at(-1)).t,A4s={...A4,rows:A4.rows.slice().sort((x,y)=>(x.cash-y.cash)||((y[jm]??-1e9)-(x[jm]??-1e9)))};
  const t3=attrTab(f,A3,"cat",JW,M,false),t4=attrTab(f,A4s,S.d4,JW,M,true);
  const d4=`<select class="sel" data-d4 title="Agrupar a tabela 4">${[["set","Setor"],["grp","Grupo econômico"],["ix","Indexador"],["rt","Rating"]].map(([k,t])=>`<option value="${k}" ${k==S.d4?"selected":""}>${t}</option>`).join("")}</select>`;
  const i34=M=="cdi"?"% CDI do grupo = (Π(1+PnL hedgeado) − 1)/(Π(1+|bench|) − 1); não soma. Total = % CDI do fundo (cota).":"bps do PL encadeados: c = Σ PnL_t × Π(1+R_ativos,s<t); as linhas somam o retorno dos ativos. 'Despesas, CPR e hedge s/ posição' e 'Resíduo' fecham com a cota (Total = fundo)."+(M=="exc"?" Excesso = PnL − peso × CDI: o caixa fica perto de zero.":"");
  return take+kpis+`<div class="g2 eq" style="--h:360px">${cx("a-perf","1. Performance por janela",t1.html,{tb:t1.id,info:"% CDI = (Π(1+r) − 1)/(Π(1+CDI) − 1). CDI+ = (1+R)^(252/n) − (1+CDI)^(252/n); em 1D e SD fica em cinza. Janelas até a data do 'até'. Sublinhado âmbar = estimado (os 2 últimos dias usam Σ PnL Hedgeado; a cota oficial ainda não saiu)."})}
    ${cx("a-dist","Distribuição do PnL diário em % CDI",`<p class="foot" style="margin:0 0 4px"><span style="color:var(--cdi)">| mediana ${br(med,1)}%</span> &nbsp; <span style="color:var(--lar);font-weight:600">| ${dBR(DT[b])} ${br(hj,1)}%</span></p>${chart(hc,0)}`,{info:"Todos os dias até a data base. Barras de 5%, cortadas em p1–p99. Instável em dias de CDI pequeno."})}</div>
   <div class="g2 eq" style="--h:450px"><div data-est="${f.cod}">${estoqueBox(f)}</div>${cx("a-acum","Performance acumulada em % CDI",chart(ac,0),{info:"12 meses até a data base, um ponto por mês: (Π(1+r) − 1)/(Π(1+CDI) − 1) acumulado. Tracejado = 100%."})}</div>
   <div class="g2 eq" style="--h:640px">${cx("a-cat","3. "+nmM+" por categoria",`<div class="ctl">${tgM}</div>`+t3.html+lz(`Do CDI ao fundo · ${pLab()} (${rng(w)})`,()=>wfBox(f,w),{info:"Barras = diferenças em bps do PL; CDI do período + barras = Fundo. CDI s/ posições = Σ peso × CDI; carry = Σ peso × spread/252; marcação = PnL bruto − CDI − carry (aprox., inclui eventos); hedge e câmbio = PnL Hedgeado − bruto; resíduo = cota − Σ ativos."}),{tb:t3.id,info:i34+" Clique numa linha: 5 melhores e 5 piores ativos por janela."})}
    ${cx("a-set","4. "+nmM+" por "+DIMS[S.d4][0].toLowerCase(),`<div class="ctl">${tgM}<span class="sep"></span>${d4}</div>`+t4.html,{tb:t4.id,info:i34+" Ordenado pelo MTD. Clique numa linha: 5 melhores e 5 piores ativos por janela."})}</div>
   ${cx("a-evo","Evolução diária",'<div data-gbox="A" style="min-height:460px"></div>',{info:"% PL, spread ou duration ponderados por grupo, dia a dia, no período. Spread e duration ponderados só onde há valor. Todas as séries em cinza: clique num chip ou na linha para destacar (cor e linha grossa); cada clique soma ou tira; 'limpar' volta. Com mais de 20 grupos, os chips mostram os 20 maiores e abrem a busca. Eixos: arraste o meio do eixo para deslocar, a ponta para esticar, ou uma área do gráfico para zoom; duplo clique volta."})}
   ${cx("a-pnl","PnL em % CDI",'<div data-gbox="B" style="min-height:700px"></div>',{info:"% CDI do grupo = (Π(1+PnL hedgeado) − 1)/(Π(1+|bench|) − 1): acumulado no período, ou por semana ou mês. Eixo robusto (p5–p95): o aviso no canto diz quantos pontos ficaram fora; arraste o eixo ou dê duplo clique para ver. Séries em cinza; clique para destacar. Heatmap: sempre os 12 meses até a data base (não muda com o período), com os mesmos filtros."})}`}
function attrTab(f,A,dim,JW,M,comPL){const{rows,res,tot,fo}=A,all=M=="cdi"?[...rows,tot]:[...rows,...(fo?[fo]:[]),res,tot];
  const fv=(v,r)=>M=="cdi"?pcd(v,1):r.tot?`<b>${sg(v,1)}</b>`:r.res?`<span class="mu">${sg(v,1)}</span>`:cs(v,1);
  const cols=[{t:DIMS[dim][0],k:"nome",l:1,f:(v,r)=>r.tot||r.res?esc(v):dim=="grp"?gL(v):esc(v)},...(comPL?[{t:"% PL",k:"w",f:v=>br(v,1)}]:[]),
    ...JW.map(x=>{const m=Math.max(1,...rows.map(r=>Math.abs(r[x.t]||0)));return{t:x.t,u:M=="cdi"?"":"(bps)",k:x.t,f:fv,hm:v=>M=="cdi"?heat(v-1,.5):heat(v,m)}})];
  return tabela(cols,all,{name:`attribution_${dim}_${M}`,tot:r=>r.tot||r.res,rc:r=>r.res?"res":"",onrow:(r,tr)=>detCat(f,tr,cols.length,a=>DIMS[dim][1](a,S.b)==r.k,JW,M)})}
function estoqueBox(f){const d=S.t2d[f.cod]??S.b,x=S.t2x,gd=liqGD(f,d);
  const t=tabela([{t:x=="cat"?"Categoria":"Indexador",k:"cat",l:1},{t:"Exposição",u:"(% PL)",k:"w",f:v=>br(v,1)},{t:"Financeiro",u:"(R$ mm)",k:"fin",f:v=>br(v,2)},{t:"Spread",u:"(CDI+)",k:"sp",f:v=>br(v,2)},
    {t:"Duration",u:"(anos)",k:"du",f:v=>br(v,2)},{t:"DV01",u:"(bps PL/bp)",k:"dv",f:(v,r)=>`<span title="DTS ${br(r.dts,3)}">${br(v,3)}</span>`,tip:"Σ peso × duration: quanto o fundo perde, em bps do PL, se o spread abrir 1 bp. DTS no tooltip."}],t2De(f,d,x),{name:"estoque_"+x,tot:r=>r.tot});
  const g=gd?`<table class="t ns" style="width:auto;margin-top:10px"><thead><tr><th>Spread CDI+ líquido</th><th>D-1</th><th>D-5</th></tr></thead><tbody><tr class="tot"><td>${br(gd[0])}</td><td>${br(gd[1])}</td><td>${br(gd[2])}</td></tr></tbody></table>`:"";
  return cx("a-est",`2. Estoque por ${x=="cat"?"categoria":"indexador"}`,t.html+g,{tb:t.id,tools:`${tg("data-t2x",x,[["cat","Categoria"],["ix","Indexador"]])}<input type="date" class="sel" data-t2d="${f.cod}" value="${DT[d]}" min="${DT[0]}" max="${DT[N-1]}" title="Data do estoque">`,
    info:"Spread e duration ponderados por % PL só onde há valor (caixa = 0). Duration = Macaulay em anos."+(gd?` Spread CDI+ líquido (GD) = (spread − taxa) × ${br(D.fator,1)}.`:"")})}
function wfCalc(f,w){let cum=1,cd=0,cr=0,hg=0,pb=0;for(let d=w.a;d<=w.b;d++){let T=0,c1=0,c2=0,h=0,p=0;
    f.ativos.forEach(a=>{const j=d-a.i0;if(j<0||j>=a.w.length||a.w[j]==null)return;const ph=a.ph[j]||0,pbj=a.pb[j]||0;T+=ph;p+=pbj;h+=ph-pbj;c1+=a.w[j]/100*(CDI[d]||0);c2+=a.w[j]*(a.sp[j]||0)/252});
    cd+=c1*cum;cr+=c2*cum;hg+=h*cum;pb+=p*cum;cum*=1+T/1e4}
  const R=retW(f,w.a,w.b),fund=ok(R.fr)?R.fr*1e4:null,ativos=(cum-1)*1e4;return{cd,cr,mc:pb-cd-cr,hg,rs:ok(fund)?fund-ativos:0,fund,cdi:ok(R.c)?R.c*1e4:null}}
// CDI do período (texto) + cada diferença em barra + Fundo (texto): CDI + Σ barras = Fundo
function wfBox(f,w){const r=wfCalc(f,w),c=r.cdi,its=[[ok(c)?"Caixa e peso ≠ 100% (CDI s/ posições − CDI)":"CDI s/ posições",ok(c)?r.cd-c:r.cd],["Carry de spread",r.cr],["Marcação (aprox.)",r.mc],["Hedge e câmbio",r.hg],["Taxas, desp. e resíduo",r.rs]];
  const v=its.map(x=>x[1]),lo=Math.min(0,...v),hi=Math.max(0,...v),pd=(hi-lo||1)*.32;
  const fn=el=>plot(el,[{type:"bar",orientation:"h",y:its.map(x=>x[0]),x:v,text:v.map(x=>sg(x,1)),textposition:"outside",cliponaxis:false,marker:{color:v.map(x=>x>=0?css("--pos"):css("--neg"))},hovertemplate:"%{y}: %{x:.1f} bps<extra></extra>"}],
    {showlegend:false,hovermode:"closest",margin:{l:10,r:16,t:6,b:34},yaxis:{autorange:"reversed",automargin:true,fixedrange:true,gridcolor:"rgba(0,0,0,0)"},xaxis:{range:[lo-(lo<0?pd:0),hi+pd],zeroline:true,zerolinecolor:css("--mu"),gridcolor:css("--line"),showgrid:true,title:{text:"bps do PL"}}});
  return `<div class="kp"><span>CDI do período <b>${ok(c)?br(c,1):"—"}</b> bps</span><span class="mu">CDI s/ posições ${br(r.cd,1)} bps</span></div>${chart(fn,40+its.length*34)}
    <div class="kp"><span>= Fundo <b>${ok(r.fund)?sg(r.fund,1):"—"}</b> bps</span><span class="mu">${ok(c)?`CDI ${br(c,1)} ${sum(v)<0?"−":"+"} ${br(Math.abs(sum(v)),1)} das barras`:""}</span></div>`}

// ================= ABA TOP / BOTTOM =================
function tabTB(){const f=fP();if(!f)return'<p class="empty">Sem fundos.</p>';const w=win(f),g=S.tbg,M=S.tbm,n=S.tbn||1e9,key=M=="cdi"?"pcdi":M=="bps"?"total":"exc";
  const ctl=`<div class="ctl">Mostrar <select class="sel" data-tbn>${[5,10,15,20,30,50,0].map(k=>`<option value="${k}" ${k==S.tbn?"selected":""}>${k||"Todos"}</option>`).join("")}</select><span class="sep"></span>
    Agrupar ${tg("data-tbg",g,[["ativo","Ativo"],["grupo","Grupo econômico"],["setor","Setor"]])}<span class="sep"></span>Retorno ${tg("data-tbm",M,[["bps","Bruto (bps do PL)"],["cdi","% CDI"],["exc","Excesso s/ CDI"]])}</div>`;
  const L=memo(`u|${f.cod}|${g}|${w.a}|${w.b}`,()=>unidades(f,g,w.a,w.b));let top,bot;
  if(M=="cdi"){top=L.filter(x=>x.pcdi!=null&&x.pcdi>=1).sort((a,b)=>b.pcdi-a.pcdi);bot=L.filter(x=>x.pcdi!=null&&x.pcdi<1).sort((a,b)=>a.pcdi-b.pcdi)}
  else{top=L.filter(x=>x[key]>0).sort((a,b)=>b[key]-a[key]);bot=L.filter(x=>x[key]<0).sort((a,b)=>a[key]-b[key])}
  top=top.slice(0,n);bot=bot.slice(0,n);
  const mx=k=>Math.max(1,...[...top,...bot].map(r=>Math.abs(r[k]||0)));
  const cols=[{t:"#",k:"i"},{t:g=="ativo"?"Ativo":g=="grupo"?"Grupo econômico":"Setor",k:"nm",l:1,f:(v,r)=>g=="ativo"?aL(r.cod,v):g=="grupo"?gL(v):esc(v)},
    ...(g=="ativo"?[{t:"Categoria",k:"cat",l:1},{t:"Grupo econômico",k:"grupo",l:1,f:v=>gL(v)},{t:"Subsetor",k:"sub",l:1}]:g=="grupo"?[{t:"Setor",k:"setor",l:1},{t:"Nº ativos",k:"n"}]:[{t:"Nº ativos",k:"n"}]),
    {t:"Spread início",u:"(CDI+)",k:"sp0",f:v=>br(v,2)},{t:"Spread fim",u:"(CDI+)",k:"sp1",f:v=>br(v,2)},{t:"Δ spread",u:"(bps)",k:"dsp",f:v=>csi(v,0),tip:"Fechar o spread é bom (verde)"},
    {t:"Carry",u:"(bps)",k:"carry",f:v=>br(v,1),tip:"Σ peso × spread/252 (aprox.)"},{t:"Marcação",u:"(aprox., bps)",k:"marc",f:v=>cs(v,1),tip:"PnL bruto − CDI s/ posição − carry; inclui eventos"},
    {t:"PnL bruto",u:"(bps)",k:"bruto",f:v=>cs(v,1)},{t:"PnL hedge + câmbio",u:"(bps)",k:"hedge",f:v=>cs(v,1)},{t:"PnL total",u:"(bps)",k:"total",f:v=>`<b>${cs(v,1)}</b>`,hm:v=>heat(v,mx("total"))},
    {t:"Excesso",u:"(bps)",k:"exc",f:v=>cs(v,1),hm:v=>heat(v,mx("exc")),tip:"PnL total − peso × CDI"},{t:"% CDI",k:"pcdi",f:(v,r)=>`<span title="CDI s/ posição ${br(r.cdi,1)} bps">${pcd(v,0)}</span>`,hm:v=>heat(v-1,.5)},
    {t:"Financeiro",u:"(R$ mm)",k:"fin",f:v=>br(v,2)},{t:"% PL",k:"pl",f:v=>br(v,2)}];
  const onrow=(r,tr)=>curvaRow(f,r,tr,cols.length),tt=tabela(cols,top.map((r,i)=>({...r,i:i+1})),{name:"top",onrow,h:"calc(100vh - 140px)"}),tb=tabela(cols,bot.map((r,i)=>({...r,i:i+1})),{name:"bottom",onrow,h:"calc(100vh - 140px)"});
  const kk=M=="exc"?"exc":"total",soma=a=>sg(sum(a,r=>r[kk]),1),nl=S.tbn?S.tbn:"(todos)",info="Total = Π(1+PnL hedgeado) − 1 do "+(g=="ativo"?"ativo":"grupo")+" em bps do PL; excesso = total − peso × CDI. Caixa fora. Clique no nome para o detalhe; clique na linha para a curva em % CDI com os trades e o % PL × spread.";
  return ctl+`<section class="fund"><h2>${esc(f.nome)} <span class="rng">${pLab()} · ${rng(w)}</span></h2>
    ${lz(`Hoje · ${dBR(DT[S.b])}`,()=>hojeBox(f),{open:w.a==w.b,info:"Abre sozinha no período 1D. PnL, carry esperado e efeito taxa do dia; 'Para agir' lista spreads que abriram, PnL não explicado, liquidações e eventos dos próximos 10 dias úteis."})}
    ${cx("t-top",`Top ${nl} — soma ${soma(top)} bps`,tt.html,{tb:tt.id,info})}${cx("t-bot",`Bottom ${nl} — soma ${soma(bot)} bps`,tb.html,{tb:tb.id,info})}</section>`}
function hojeBox(f){const d=S.b,pl=D.pl[f.cod]?.[d],r=f.ret[d],rows=hojeRows(f,d),carry=sum(rows,x=>x.carry),ef=sum(rows,x=>x.ef),ops=trOps.filter(o=>o.fi==f.i&&o.d==d);
  const kpis=`<div class="kpis sm">${kp(`PnL do dia`,estTag(d,d,sg(r,1)+" bps"),`${ok(r)&&CDI[d]?pc(r/CDI[d],0)+" do CDI":"—"} · R$ ${ok(r)&&ok(pl)?br(r/1e4*pl,2):"—"} mm`,1)}
    ${kp("Carry esperado",sg(carry,1)+" bps",`PnL ${ok(r)?sg(r-carry,1):"—"} bps vs carry`)}${kp("Efeito taxa",sg(ef,1)+" bps","−peso × duration × Δspread")}
    ${kp("Trades do dia",String(ops.length),`C R$ ${br(sum(ops.filter(o=>o.side=="C"),o=>o.fin),1)} · V R$ ${br(-sum(ops.filter(o=>o.side=="V"),o=>o.fin),1)} mm`)}</div>`;
  const ag=[];f.ativos.forEach(a=>{if(a.c=="Cash"||!held(a,d)||!held(a,d-5))return;const j=d-a.i0,w=a.w[j],s0=a.sp[j-5],s1=a.sp[j];if(!ok(s0)||!ok(s1))return;const dd=(s1-s0)*100,lim=a.ix=="IPCA+"?40:25;
    if(w>=0.5&&dd>=lim)ag.push([`<b>${aL(a.key)}</b> abriu <b>${sg(dd,0)} bps</b> em 5 dias (${br(w,2)}% PL) — revisar tese`,dd])});
  rows.filter(x=>x.flag&&!x.cx).forEach(x=>ag.push([`<b>${aL(x.cod)}</b>: ${esc(x.flag)} — conferir marcação/evento`,Math.abs(x.res)]));
  const prox=DT[d+1]||"";trOps.filter(o=>o.fi==f.i&&o.liq&&(o.liq==DT[d]||(prox&&o.liq==prox))&&o.d<d).forEach(o=>ag.push([`Liquidação ${o.liq==DT[d]?"hoje":"amanhã"}: ${o.side=="C"?"compra":"venda"} de ${aL(norm(o.cod))} · R$ ${br(Math.abs(o.fin),2)} mm`,50]));
  if(d==N-1)f.ativos.forEach(a=>{if(held(a,d))(D.fluxo?.[a.key]||[]).filter(e=>e[0]<=10).forEach(e=>ag.push([`<b>${aL(a.key)}</b>: ${esc(e[1])} em ${e[0]} du · R$ ${br(e[2],4)}/un. (${br(a.w[d-a.i0],2)}% PL)`,45]))});
  ag.sort((a,b)=>b[1]-a[1]);
  return kpis+`<h4 class="sub4">Para agir</h4>`+(ag.length?`<ul class="lst">${ag.slice(0,12).map(x=>`<li>${x[0]}</li>`).join("")}</ul>`:'<p class="foot">Nada a sinalizar.</p>')}

// ================= ABA TRADES (controles → nota → TIR → histórico → nota, como no original) =================
function tabTrades(){EXP();const fs=fSel(),fis=new Set(fs.map(f=>f.i)),w=win(fs.length==1?fs[0]:null),q=norm(S.tq||""),fk=[...fis].join(",");
  const C=memo("trc|"+fk,()=>({selS:trSeries.filter(a=>fis.has(a.fi)),all:trClassifica(trOps.filter(o=>fis.has(o.fi))),pc:new Map(),bc:new Map(),im:new Map()})),selS=C.selS;
  const vis=C.all.filter(o=>o.d>=w.a&&o.d<=w.b&&S.trM.has(o.mercado)&&(!q||norm([o.cod,o.tk,o.n,o.g,o.s,o.c,D.fundos[o.fi].nome].join(" ")).includes(q)));
  const assetResult=o=>{const key=o.fi+"|"+trNorm(o.cod)+"|"+S.b;if(!C.pc.has(key)){const b=trBook(selS.filter(a=>a.fi==o.fi&&trNorm(a.cod)==trNorm(o.cod)),new Set([o.fi]));C.pc.set(key,{b,es:trEpisodes(b,S.b)})}
    const{b,es}=C.pc.get(key),ld=o.liq?DT.indexOf(o.liq):-1,e=es.find(e=>o.d>=e.start&&o.d<=(e.exit??e.end))||es.find(e=>ld>=e.start&&ld<=(e.exit??e.end))||null;
    if(!e)return{aa:null,status:"Sem posição identificada na data"};const r=trPerformance(b,e.start,Math.min(e.end,S.b));
    return{aa:r.aa,from:DT[e.start],until:DT[Math.min(e.end,S.b)],status:r.error||(e.truncated?"Desde histórico disponível":e.closed?"Posição encerrada":"Posição atual")}};
  const rows=trConsolida(vis).map(o=>{const g=gapOf(o),pl=D.pl[D.fundos[o.fi].cod]?.[o.d],x={...o,fundo:D.fundos[o.fi].nome,pl:ok(o.fin)&&ok(pl)&&pl?o.fin/pl*100:null,mk:g?.m??null,gap:g?.g??null};
    const ik=[o.d,o.fi,trNorm(o.cod),o.side,o.mercado,o.ix,o.moeda,S.b].join("|");if(!C.im.has(ik)){const k="g|"+o.g;if(!C.bc.has(k))C.bc.set(k,trBook(selS.filter(a=>a.g==o.g),fis));C.im.set(ik,{...assetResult(o),impact:trImpact(selS,o,C.bc.get(k))})}
    return Object.assign(x,C.im.get(ik))}).sort((a,b)=>b.d-a.d||Math.abs(b.fin||0)-Math.abs(a.fin||0));
  const Cp=rows.filter(r=>r.side=="C"),Vd=rows.filter(r=>r.side=="V"),mkt=rows.filter(r=>r.mercado!="Entre fundos"),plm=sum(fs,f=>D.pl[f.cod]?.[S.b]);
  const giro=plm?sum(mkt,r=>Math.abs(r.fin||0))/plm*100:null,wavg=(rs,k)=>{let s=0,ww=0;rs.forEach(r=>{if(ok(r[k])&&ok(r.fin)){s+=r[k]*Math.abs(r.fin);ww+=Math.abs(r.fin)}});return ww?s/ww:null},gm=wavg(mkt.filter(r=>ok(r.gap)),"gap");
  const kpis=`<div class="kpis sm">${kp("Operações",String(rows.length),`${Cp.length} compras · ${Vd.length} vendas`,1)}${kp("Comprado",`R$ ${br(sum(Cp,r=>r.fin),1)} mm`,"")}${kp("Vendido",`R$ ${br(-sum(Vd,r=>r.fin),1)} mm`,"")}
    ${kp("Giro",ok(giro)?br(giro,1)+"% do PL":"—",`custo ≈ ${ok(giro)?br(giro/100,2):"—"} bps (1 bp/ponta) · sem 'Entre fundos'`)}${kp("Gap médio",ok(gm)?sg(gm,1)+" bps":"—","vs marca D-1 · só CDI+ · + = a favor do fundo")}</div>`;
  const cols=[{t:"Operação",k:"d",f:v=>dBR(DT[v])},{t:"Liquidação",k:"liq_label",l:1},{t:"Fundo",k:"fundo",l:1},{t:"Grupo econômico",k:"g",l:1,f:v=>gL(v)},{t:"Setor",k:"s",l:1},{t:"Categoria",k:"c",l:1},{t:"Ativo",k:"cod",l:1,f:v=>aL(norm(v))},
    {t:"Lado",k:"side",f:v=>v=="C"?'<span class="pos">Compra</span>':'<span class="neg">Venda</span>'},{t:"Indexador",k:"ix",l:1},{t:"Taxa negociada",k:"tx",f:v=>ok(v)?br(v,4)+"%":"—"},
    {t:"Financeiro",u:"(R$ mm)",k:"fin",f:v=>`<span title="${br(v,4)}">${br(v,2)}</span>`},{t:"% PL",k:"pl",f:v=>br(v,2)},{t:"Nº operações",k:"count"},
    {t:"Marca D-1",u:"(CDI+)",k:"mk",f:v=>br(v,2),tip:"Spread da marcação IAM no dia anterior (só CDI+)"},{t:"Gap",u:"(bps)",k:"gap",f:v=>ok(v)?`<span title="Gap líquido de 1 bp por ponta: ${sg(v-1,1)} bps">${cs(v,1)}</span>`:"—",tip:"(taxa − marca D-1) × 100 × (C +1, V −1): + = a favor do fundo"},
    {t:"CDI+ equivalente a.a.",k:"aa",f:(v,r)=>`<span title="${esc(r.status||"")}">${pc(v,3)}</span>`},{t:"Início da posição",k:"from",f:dBR},{t:"Final do retorno",k:"until",f:dBR},
    {t:"Evolução spread grupo",u:"(bps)",k:"impact",f:v=>v==null?'<span class="mu" title="Sem marca/quantidade comparável no dia ou cenário sem posição. Não foi usada marca de outro dia.">N/A</span>':br(v,3)},
    {t:"Mercado",k:"mercado",l:1,f:(v,r)=>`<span title="${r.ambiguo?"Pareamento ambíguo: mantido no mercado original.":v=="Entre fundos"?"Inferido pelas tolerâncias, não confirma contraparte.":""}">${esc(v)}${r.ambiguo?" *":""}</span>`}];
  let body,tbH=null;
  if(S.trG=="nenhum"){const t=tabela(cols,rows,{name:"trades",max:300});body=t.html;tbH=t.id}
  else{const kf={grp:r=>r.g,ativo:r=>r.cod,fundo:r=>r.fundo,cat:r=>r.c,set:r=>r.s}[S.trG],G=new Map();rows.forEach(r=>{const k=kf(r)??"—";if(!G.has(k))G.set(k,[]);G.get(k).push(r)});
    const gk={grp:"g",ativo:"cod",fundo:"fundo",cat:"c",set:"s"}[S.trG],cg=cols.filter(c=>c.k!=gk);   // a coluna agrupada já está no título do grupo
    body=[...G].sort((a,b)=>String(a[0]).localeCompare(String(b[0]),"pt-BR")).map(([k,rs])=>{const t=tabela(cg,rs,{name:"trades_"+k,max:50});
      return `<details open class="grpd"><summary><b>${S.trG=="ativo"?aL(norm(k)):S.trG=="grp"?gL(k):esc(k)}</b> · ${rs.length} operaç${rs.length>1?"ões":"ão"} · líquido R$ ${br(sum(rs,r=>r.fin),2)} mm <button class="btn sm csv" data-tb="${t.id}">CSV</button></summary>${t.html}</details>`}).join("")||'<p class="empty">Sem operações no período/filtros.</p>'}
  const gc=el=>{const g=rows.filter(r=>ok(r.gap));plot(el,[{x:g.map(r=>DT[r.d]),y:g.map(r=>r.gap),mode:"markers",text:g.map(r=>`${esc(r.tk||r.cod)} · ${esc(r.fundo)} · ${r.side=="C"?"Compra":"Venda"} R$ ${br(Math.abs(r.fin),2)} mm`),
    marker:{size:g.map(r=>7+Math.min(14,Math.abs(r.fin||0)*1.5)),color:g.map(r=>r.side=="C"?css("--pos"):css("--neg")),symbol:g.map(r=>r.side=="C"?"triangle-up":"triangle-down"),line:{color:css("--card"),width:1}},hovertemplate:"%{x}<br>%{text}<br>gap %{y:.1f} bps<extra></extra>"}],
    {hovermode:"closest",showlegend:false,yaxis:{title:{text:"Gap vs marca D-1 (bps)"},zeroline:true,zerolinecolor:css("--mu")}})};
  const sug=memo("trs|"+fk,()=>[...new Set([...selS,...C.all].flatMap(a=>[a.cod,a.tk,a.g,a.s,a.c,D.fundos[a.fi]?.nome]).filter(Boolean))].sort());
  return `<div class="ctl"><input class="sel" data-tq list="trDl" placeholder="Buscar ativo, grupo, setor, categoria ou fundo" value="${esc(S.tq||"")}" style="width:330px"><datalist id="trDl">${sug.map(v=>`<option value="${esc(v)}">`).join("")}</datalist><span class="btn" data-tqc>Limpar</span>
    <span class="sep"></span>${ms("trM","Mercado",["Primário","Secundário","Entre fundos"],S.trM.size==3?null:S.trM)}<span class="sep"></span>Agrupar histórico ${tg("data-trg",S.trG,[["nenhum","Não agrupar"],["grp","Grupo econômico"],["ativo","Ativo"],["cat","Categoria"],["set","Setor"],["fundo","Fundo"]])}</div>
    <p class="foot" style="margin:-4px 0 12px">Mercado filtra operações e marcadores, não reescreve a posição nem seu PnL. Entre fundos: mesmo ativo e dia, holders distintos, taxa até 10 bps e financeiro até 2% nos dois sentidos; pares ambíguos ficam no mercado original (*).</p>
    ${cx("tr-tir","TIR de debêntures — fundos que compram direto",`<div id="db3"><div id="db3Corpo"></div></div>`+lz(`Todos os pares fundo × papel (${db3Pap.length})`,tirPares,{info:"Clique numa linha para ver o detalhe acima."}),{info:"TIR diária dos fluxos (compras, vendas, proventos e MTM D-1 como venda hipotética), ^252. CDI+ = TIR dos fluxos deflacionados pelo CDI. Uma TIR por papel ou grupo, desde o 1º trade, sem quebra quando a posição zera."})}
    ${cx("tr-hist",`Histórico de operações · ${rng(w)}`,kpis+body+lz("Gap de execução por trade",()=>chart(gc,260),{info:"Só papéis CDI+: a taxa executada e o spread da marcação IAM estão na mesma unidade."}),{tb:tbH})}
    <p class="foot">CDI+ equivalente: retorno hedgeado da posição do ativo nesse fundo, desde a abertura do ciclo até a data final ou encerramento. Evolução de spread: contrafactual do fechamento do dia no grupo econômico, mantendo as mesmas marcas; não é uma reconstituição intradiária. N/A quando falta PL, capital original ou marcação.</p>`}
function tirPares(){const L=db3Pap.map(p=>{const m=db3MetP(p);return{p,cod:norm(p.cod),tk:p.tk,grupo:p.grupo,h:db3Nome(p.h),aberto:p.aberto?"aberta":"zerada",ini:p.ini,tir:m&&!m.erro?m.tir:null,sp:m&&!m.erro?m.spread:null,pct:m&&!m.erro&&isFinite(m.pct)?m.pct:null,ret:m&&!m.erro?m.ret:null,du:m?.du??null,mtm:p.aberto?p.mtm/1e6:null,cv:db3CV(p),hoje:p.anb?.v??null,hix:p.anb?.idx||""}});
  const t=tabela([{t:"Papel",k:"cod",l:1,f:v=>aL(v)},{t:"Grupo",k:"grupo",l:1,f:v=>gL(v)},{t:"Fundo (holder)",k:"h",l:1},{t:"Posição",k:"aberto",l:1},{t:"Desde",k:"ini",f:dBR},{t:"TIR",u:"(% a.a.)",k:"tir",f:v=>ok(v)?cs(v*100,2):"—"},{t:"CDI+",u:"(% a.a.)",k:"sp",f:v=>ok(v)?cs(v*100,2):"—"},
    {t:"% CDI",k:"pct",f:v=>pcd(v,0)},{t:"Retorno",u:"(%)",k:"ret",f:v=>ok(v)?cs(v*100,2):"—"},{t:"Dias úteis",k:"du"},{t:"Financeiro hoje",u:"(R$ mm)",k:"mtm",f:v=>br(v,2)},{t:"Compra − venda",u:"(bps)",k:"cv",f:v=>cs(v,0)},{t:"Taxa hoje",k:"hoje",f:(v,r)=>ok(v)?`${br(v,2)} <span class="mu">${esc(r.hix)}</span>`:"—"}],L,
    {name:"tir_debentures",onrow:r=>{DB3S.view="papel";DB3S.busca=r.p.cod;DB3S.fk=r.p.h;const el=$("#db3");if(el){renderDebTir(el);el.scrollIntoView({behavior:"smooth",block:"start"})}}});
  return `<div class="ctl" style="justify-content:flex-end"><button class="btn sm csv" data-tb="${t.id}">CSV</button></div>`+t.html}

// ================= ABA POSIÇÃO =================
const PS={d:null,cat:null,set:null,rt:null,dmin:null,dmax:null,smin:null,smax:null,agr:"nenhum",junta:0,sel:[]};
function tabPos(){const P=D.det||{dias:[]};if(!P.dias.length)return'<p class="empty">Sem posição detalhada.</p>';
  const k=PS.d??P.dias.length-1,b=P.dias[k],fs=fSel(),rows=linhasCart(fs,b).rows;
  const uq=x=>[...new Set(rows.map(r=>r[x]).filter(v=>v!=null&&v!==""))].sort((a,c)=>String(a).localeCompare(String(c),"pt-BR")),ri=r=>{const i=D.ratings.indexOf(r);return i<0?999:i};
  const selC=new Set(PS.sel.filter(x=>x.t=="cod").map(x=>x.v)),selG=new Set(PS.sel.filter(x=>x.t=="grp").map(x=>x.v));
  const L=rows.filter(r=>(!PS.cat||PS.cat.has(r.cat))&&(!PS.set||PS.set.has(r.s))&&(!PS.rt||PS.rt.has(r.rt))&&(PS.dmin==null||r.du>=PS.dmin)&&(PS.dmax==null||r.du<=PS.dmax)&&
    (PS.smin==null||r.sp>=PS.smin)&&(PS.smax==null||r.sp<=PS.smax)&&(!PS.sel.length||selC.has(r.cod)||selG.has(r.g)));
  const pond=(rs,x)=>{let v=0,ww=0;for(const r of rs){if(Math.abs(r.f||0)<1e-12)continue;if(!ok(r[x]))return null;v+=r[x]*r.f;ww+=r.f}return Math.abs(ww)>1e-12?v/ww:null};
  const plF=fc=>D.pl[fc]?.[b],pls=fs.map(f=>plF(f.cod)),plT=pls.every(v=>ok(v)&&v>0)?sum(pls):null;
  const dv=(rs,pl)=>pl?sum(rs.filter(r=>ok(r.du)),r=>r.f*r.du)/pl:null;
  const resumo=(nome,rs,pl)=>{const fin=sum(rs,r=>r.f);return{fundo:nome,n:"Total",chave:"Total",tot:1,w:pl>0?fin/pl*100:null,f:fin,sp:pond(rs,"sp"),du:pond(rs,"du"),dv:dv(rs,pl)}};
  const tots=[resumo("Total fundos selecionados",L,plT),...fs.map(f=>resumo(f.nome,L.filter(r=>r.fcod==f.cod),plF(f.cod)))];
  const fim=[{t:"% PL",k:"w",f:v=>br(v,3)},{t:"Financeiro",u:"(R$ mm)",k:"f",f:v=>br(v,2)},{t:"Spread",u:"(CDI+)",k:"sp",f:v=>br(v,2)},{t:"Duration",u:"(anos)",k:"du",f:v=>br(v,2)}];
  let body,cols;
  if(PS.agr=="nenhum"){const oi=new Map(D.fundos.map((f,i)=>[f.cod,i]));body=L.slice().sort((x,y)=>oi.get(x.fcod)-oi.get(y.fcod)||y.f-x.f);
    cols=[{t:"Fundo",k:"fundo",l:1},{t:"Ativo",k:"n",l:1,f:(v,r)=>r.tot||r.cat=="Caixa"||r.cat=="Cash"?esc(v):aL(r.cod)},{t:"Grupo econômico",k:"g",l:1,f:(v,r)=>r.tot?"":gL(v)},{t:"Setor",k:"s",l:1},{t:"Categoria",k:"cat",l:1},{t:"Rating",k:"rt",l:1},{t:"Indexador",k:"ix",l:1},...fim]}
  else{const kf={grupo:r=>r.g,setor:r=>r.s,categoria:r=>r.cat}[PS.agr],G={};
    L.forEach(r=>{const x=(PS.junta?"":r.fcod+"|")+kf(r);(G[x]||(G[x]={fundo:PS.junta?"Fundos juntos":r.fundo,fcod:r.fcod,chave:kf(r),rs:[]})).rs.push(r)});
    const al=PS.agr=="grupo"?memo(`al|${[...S.fs].join()}|${b}`,()=>new Map(gruposCalc(fs,Math.max(0,b-5),b).map(r=>[r.g,r.al]))):null;
    body=Object.values(G).map(g=>{const fin=sum(g.rs,r=>r.f),pl=PS.junta?plT:plF(g.fcod);return{fundo:g.fundo,chave:g.chave,na:new Set(g.rs.map(r=>r.cod)).size,w:pl?fin/pl*100:null,f:fin,sp:pond(g.rs,"sp"),du:pond(g.rs,"du"),dv:dv(g.rs,pl),al:al?.get(g.chave)||""}}).sort((a,c)=>a.fundo.localeCompare(c.fundo)||c.f-a.f);
    cols=[{t:"Fundo",k:"fundo",l:1},{t:{grupo:"Grupo econômico",setor:"Setor",categoria:"Categoria"}[PS.agr],k:"chave",l:1,f:(v,r)=>!r.tot&&PS.agr=="grupo"?gL(v):esc(v)},{t:"Nº ativos",k:"na"},...fim,
      ...(al?[{t:"DV01",u:"(bps PL/bp)",k:"dv",f:v=>br(v,3),tip:"Σ peso × duration"},{t:"",k:"al",f:v=>v?`<span class="flag" title="${esc(v)} (5 dias úteis)">⚠</span>`:""}]:[])]}
  const tb=tabela(cols,[...tots,...body],{name:"posicao",tot:r=>r.tot,totTop:1,max:3000,fundo:fs.length>1?"varios":fs[0]?.nome});
  const opts=[...new Map(rows.filter(r=>r.cat!="Caixa"&&r.cat!="Cash").map(r=>[r.cod,r])).values()],nf=(id,p)=>`<input class="sel num" type="number" step="0.1" data-pf="${id}" placeholder="${p}" value="${PS[id]??""}">`;
  return `<div class="ctl">Data <select class="sel" data-psd>${P.dias.map((d,i)=>`<option value="${i}" ${i==k?"selected":""}>${dBR(DT[d])}</option>`).join("")}</select><span class="sep"></span>
    <input class="sel" list="dlps" data-pbq placeholder="adicionar ticker / código IAM / grupo econômico" style="width:290px"><datalist id="dlps">${opts.map(r=>`<option value="${esc(r.cod)}">${esc(r.n)}</option>`).join("")}${opts.filter(r=>AX[r.cod]?.tk).map(r=>`<option value="${esc(AX[r.cod].tk)}">${esc(r.cod)}</option>`).join("")}${uq("g").map(g=>`<option value="${esc(g)}">grupo</option>`).join("")}</datalist>
    ${PS.sel.map((x,i)=>`<span class="chip on cl" data-psx="${i}">${x.t=="grp"?"Grupo: ":""}${esc(x.v)} ✕</span>`).join("")}${PS.sel.length?'<span class="btn" data-psl>limpar</span>':""}</div>
    <div class="ctl">${ms("p:cat","Categorias",uq("cat"),PS.cat)}${ms("p:set","Setores",uq("s"),PS.set)}${ms("p:rt","Rating",uq("rt").sort((a,c)=>ri(a)-ri(c)),PS.rt)}<span class="sep"></span>Duration ${nf("dmin","mín")}–${nf("dmax","máx")}<span class="sep"></span>Spread ${nf("smin","mín")}–${nf("smax","máx")}<span class="btn" data-pfl>Limpar filtros</span>
    <span class="sep"></span>Agrupar ${tg("data-pa",PS.agr,[["nenhum","Não agrupar"],["grupo","Grupo econômico"],["setor","Setor"],["categoria","Categoria"]])}${PS.agr!="nenhum"?'<span class="sep"></span>'+tg("data-pj",PS.junta,[[0,"Por fundo"],[1,"Fundos juntos"]]):""}</div>`+
    cx("p-pos",`Posição ${dBR(DT[b])}`,tb.html,{tb:tb.id,info:"Posição detalhada por código IAM (soma dos holders), ajustada por termos. Totais no topo: fundos selecionados e um por fundo. Agrupado: % PL sobre o PL do fundo ou, em 'Fundos juntos', sobre a soma dos PLs; spread e duration ponderados pelo financeiro. ⚠ no grupo: spread abriu > 25 bps, exposição mudou > 0,5 p.p. ou rating mudou em 5 dias úteis."})+
    lz(`Caixa e liquidez · ${dBR(DT[b])}`,()=>caixaBox(fs,b),{info:"Caixa + compromissada em % PL; projetado = caixa − compras + vendas com liquidação depois da data."})}
function caixaBox(fs,b){const cxw=(f,d)=>sum(f.ativos.filter(a=>a.c=="Cash"&&held(a,d)),a=>a.w[d-a.i0]),pend=[];
  const R=fs.map(f=>{const cf=sum(f.ativos.filter(a=>a.c=="Cash"&&held(a,b)),a=>a.fin[b-a.i0]),i3=Math.max(f.r0,idxGt(addM(DT[b],-3)));let m3=0,n3=0;for(let d=i3;d<=b;d++){m3+=cxw(f,d);n3++}
    const p=trOps.filter(o=>o.fi==f.i&&o.d<=b&&o.liq&&o.liq>DT[b]);p.forEach(o=>pend.push({...o,fundo:f.nome}));const pl=D.pl[f.cod]?.[b],proj=cf-sum(p,o=>o.fin);
    return{fundo:f.nome,w:cxw(f,b),fin:cf,d5:b>=5?cxw(f,b-5):null,m3:n3?m3/n3:null,np:p.length,proj:ok(pl)&&pl?proj/pl*100:null}});
  const t=tabela([{t:"Fundo",k:"fundo",l:1},{t:"Caixa",u:"(% PL)",k:"w",f:v=>br(v,1)},{t:"Caixa",u:"(R$ mm)",k:"fin",f:v=>br(v,1)},{t:"D-5",u:"(% PL)",k:"d5",f:v=>br(v,1)},{t:"Média 3M",u:"(% PL)",k:"m3",f:v=>br(v,1)},{t:"Liquidações pendentes",k:"np"},{t:"Projetado",u:"(% PL)",k:"proj",f:v=>`<b>${br(v,1)}</b>`}],R,{name:"caixa"});
  pend.sort((x,y)=>x.liq<y.liq?-1:1);
  const tp=tabela([{t:"Liquidação",k:"liq",f:dBR},{t:"Operação",k:"d",f:v=>dBR(DT[v])},{t:"Fundo",k:"fundo",l:1},{t:"Ativo",k:"cod",l:1,f:v=>aL(norm(v))},{t:"Lado",k:"side",f:v=>v=="C"?'<span class="pos">Compra</span>':'<span class="neg">Venda</span>'},{t:"Financeiro",u:"(R$ mm)",k:"fin",f:v=>br(v,2)}],pend,{name:"liquidacoes"});
  return t.html+`<h4 class="sub4">Liquidações pendentes ${pend.length?`<button class="btn sm csv" data-tb="${tp.id}">CSV</button>`:""}</h4>`+(pend.length?tp.html:'<p class="foot">Nenhuma liquidação depois da data.</p>')}

// ================= ABA CONCENTRAÇÃO (concentração hoje + simulador do original) =================
function tabConc(){const fs=fSel(),L0=memo(`conc|${[...S.fs].join()}`,()=>gruposCalc(fs,N-1,N-1));return concHoje(fs,L0)+simHTML()}
function concHoje(fs,L0){const L=L0.filter(r=>ok(r.w)).sort((a,b)=>b.w-a.w),ws=L.map(r=>r.w),top=k=>sum(ws.slice(0,k)),hhi=sum(ws,v=>v*v);
  const band=r=>{const s=norm(r).replace(/^BR/,"");return r=="Sem rating"||r=="—"?"Sem rating":s.startsWith("AAA")?"AAA":s.startsWith("AA")?"AA":s.startsWith("A")?"A":"≤ BBB"};
  const RB={},SE={};L.forEach(r=>{RB[band(r.rt)]=(RB[band(r.rt)]||0)+r.w;SE[r.s]=(SE[r.s]||0)+r.w});
  const kpis=`<div class="kpis sm">${kp("Maior grupo",L[0]?br(L[0].w,1)+"%":"—",L[0]?esc(L[0].g):"",1)}${kp("Top 5",br(top(5),1)+"%","% PL")}${kp("Top 10",br(top(10),1)+"%","% PL")}${kp("HHI",br(hhi,0),`nº efetivo ${hhi?br(Math.pow(sum(ws),2)/hhi,1):"—"}`)}${kp("Emissores",String(L.length),"grupos com posição")}</div>`;
  const lim=fs.length==1?D.limites?.[fs[0].cod]?.emissor_max:null;
  const bars=el=>{const t=L.slice(0,15).reverse();plot(el,[{type:"bar",orientation:"h",x:t.map(r=>r.w),y:t.map(r=>r.g),marker:{color:t.map((r,i)=>ok(lim)&&r.w>lim?css("--neg"):CZ.vals.includes(r.g)&&CZ.modo=="grp"?css("--lar"):css("--navyl"))},text:t.map(r=>br(r.w,1)+"%"),textposition:"outside",cliponaxis:false,
    customdata:t.map(r=>[r.rt,r.s,br(r.sp,2),br(r.du,2)]),hovertemplate:"%{y}<br>%{x:.2f}% PL · %{customdata[0]} · %{customdata[1]}<br>CDI+ %{customdata[2]} · dur %{customdata[3]}<br>clique: levar ao simulador<extra></extra>"}],
    {showlegend:false,hovermode:"closest",margin:{l:170,r:40},xaxis:{title:{text:"% PL (soma dos fundos)"},showgrid:true,gridcolor:css("--line")},yaxis:{gridcolor:"rgba(0,0,0,0)"},shapes:ok(lim)?[{type:"line",x0:lim,x1:lim,yref:"paper",y0:0,y1:1,line:{color:css("--neg"),dash:"dot"}}]:[]});
    el.on?.("plotly_click",e=>{const g=e.points?.[0]?.y;if(!g)return;if(CZ.modo!="grp"){CZ.modo="grp";CZ.vals=[]}if(!CZ.vals.includes(g))CZ.vals.push(g);go();setTimeout(()=>$("[data-cx=c-cons]")?.scrollIntoView({behavior:"smooth",block:"start"}),60)})};
  const tR=tabela([{t:"Rating",k:"k",l:1},{t:"% PL",k:"w",f:v=>br(v,1),pb:100}],["AAA","AA","A","≤ BBB","Sem rating"].filter(k=>RB[k]).map(k=>({k,w:RB[k]})),{name:"rating",ns:1});
  const tS=tabela([{t:"Setor",k:"k",l:1},{t:"% PL",k:"w",f:v=>br(v,1),pb:Math.max(10,...Object.values(SE))}],Object.entries(SE).map(([k,w])=>({k,w})).sort((a,b)=>b.w-a.w),{name:"setor"});
  return cx("c-hoje",`Concentração hoje · ${dBR(DT[N-1])} · ${fs.length} fundo(s)`,kpis+`<div class="g2"><div>${chart(bars,Math.max(300,Math.min(15,L.length)*24+60))}</div><div><h4 class="sub4" style="margin-top:0">Por faixa de rating</h4>${tR.html}<h4 class="sub4">Por setor <button class="btn sm csv" data-tb="${tS.id}">CSV</button></h4>${tS.html}</div></div>`,
    {info:"Soma dos fundos selecionados; % PL sobre a soma dos PLs. HHI = Σ (% PL)². Clique numa barra para levar o grupo ao simulador abaixo. Linha vermelha = limite por emissor (LIMITES no script; vazio = sem limite)."})}
function simHTML(){const key=czKey(),vals=[...new Set(Object.values(CADZ).map(a=>a[key]))].filter(Boolean).sort(),nm={grp:"grupo econômico",set:"setor",cat:"categoria"}[CZ.modo];
  return `<div class="ctl" style="margin-top:6px">${tg("data-cm",CZ.modo,[["grp","Grupo econômico"],["set","Setor"],["cat","Categoria"]])}<span class="sep"></span><input class="sel" list="dlcz" data-czb placeholder="adicionar ${nm} (${vals.length})" style="width:260px"><datalist id="dlcz">${vals.map(g=>`<option value="${esc(g)}">`).join("")}</datalist>
    ${CZ.vals.map((v,i)=>`<span class="chip on cl" data-rv="${i}">${esc(v)} ×</span>`).join("")}<span class="sep"></span><label><input type="checkbox" data-cznd ${CZ.nd?"checked":""}> incluir ativos que os fundos não têm</label><span class="btn" data-czz>zerar valores</span></div>`+
    cx("c-cons","Consolidado",`<div id="czc">${czCons()}</div>`,{info:`Base = ${dBR(DT[N-1])}. % PL, spread e duration de cada fundo antes → depois dos valores digitados em 'Ativos'.`})+
    cx("c-at","Ativos",`<div id="czg">${czGrid()}</div>`,{info:"Digite o financeiro a comprar (+) ou vender (−) em R$ mm; Enter desce para a linha seguinte. Spread e duration do que entra vêm do cadastro."})}
// ================= notas de dados (gaveta) =================
function openN(){if(DR.on&&DR.type!="n")DR.stack.push({type:DR.type,key:DR.key});if(!DR.on)DR.stack=[];DR.type="n";DR.key="";DR.on=true;drawer()}
function drN(){const ck=checks(),n=sum(ck,c=>c.itens.length),ex=(t,v)=>`<li><span style="flex:0 0 200px"><b>${t}</b></span><span>${v}</span></li>`;
  return dHead("Dados","Notas de dados",`${n} itens em ${ck.filter(c=>c.itens.length).length} verificações · data base ${dBR(DT[S.b])} · fundo ${esc(fP()?.nome||"")}`,"")+
    `<div class="ds">${ck.map((c,i)=>`<details ${c.itens.length&&i<3?"open":""} class="nt"><summary><b>${c.itens.length}</b> · ${c.t}${c.info?` <span class="info" title="${esc(c.info)}">ⓘ</span>`:""}</summary>${c.itens.length?`<ul class="lst">${c.itens.slice(0,60).map(x=>`<li>${x.h}</li>`).join("")}${c.itens.length>60?`<li class="mu">+ ${c.itens.length-60}</li>`:""}</ul>`:""}</details>`).join("")}</div>
    <div class="ds"><h4>Parâmetros</h4><ul class="lst">${ex("Gerado em",esc(D.gerado))}${ex("Data base do arquivo",dBR(D.base))}${ex("Histórico",`${dBR(DT[0])} a ${dBR(DT[N-1])} · ${N} dias úteis`)}${ex("Fundos",D.fundos.map(f=>`${esc(f.nome)} (${esc(f.cod)})`).join(", "))}${ex("Fator líquido GD",br(D.fator,2))}${ex("Marcação ANBIMA",dBR(DB3.anbima))}${ex("Trades",`${trOps.length} operações · ${esc(D.explorador?.metodo||"")}`)}${ex("Zoom nos gráficos","arraste no eixo vertical; duplo clique no eixo volta")}</ul></div>`}

// ================= eventos (delegados: valem para todas as abas) =================
document.addEventListener("click",e=>{const t=e.target,c=s=>t.closest(s);let x;
  if(x=c("[data-a]")){e.preventDefault();const box=x.closest("table,ul,.card")||document;openA(x.dataset.a,[...new Set([...box.querySelectorAll("[data-a]")].map(y=>norm(y.dataset.a)))],!$("#drw").contains(x));return}
  if(x=c("[data-g]")){e.preventDefault();openG(x.dataset.g);return}
  if(x=c("[data-fgo]")){S.f=x.dataset.fgo;S.tab="attr";quick("MTD");return}
  if(x=c("[data-tirgo]")){DB3S.view="papel";DB3S.busca=x.dataset.tirgo;DB3S.fk="";closeDR();S.tab="tr";go(true);setTimeout(()=>$("#db3")?.scrollIntoView({block:"start"}),60);return}
  if(c("[data-notas]")){openN();return}
  if(x=c(".csv[data-tb]")){e.stopPropagation();csv(x.dataset.tb);return}
  if(x=c("table.t th[data-sc]")){const id=x.closest("table").id;if(TB[id]){ordena(id,+x.dataset.sc);return}}
  if((x=c("table.t tr.cl"))&&!c("input,select,button,a")){const tb=TB[x.closest("table").id];if(tb?.o.onrow){tb.o.onrow(tb.R[+x.dataset.i],x);return}}
  if((x=c(".cxb>h3"))&&!c(".tools")){const b=x.parentElement,cl=b.classList.toggle("fechado");CXF[b.dataset.cx]=cl?1:0;LS("cx",CXF);if(!cl&&window.Plotly)$$(".js-plotly-plot",b).forEach(p=>Plotly.Plots.resize(p));if(!cl)fit(b.closest(".g2")||document);return}
  if(c("[data-dclose]")||t.id=="dim"){closeDR();return}
  if(c("[data-back]")){const p=DR.stack.pop();if(p){DR.type=p.type;DR.key=p.key;drawer()}return}
  if(x=c("[data-dnav]")){navDR(+x.dataset.dnav);return}
  if(x=c("[data-drf]")){DR.f=FU[x.dataset.drf];drawer();return}
  if(x=c("[data-m34]")){S.m34=x.dataset.m34;go();return}
  if(x=c("[data-t2x]")){S.t2x=x.dataset.t2x;reEst();return}
  if(x=c("[data-tbg]")){S.tbg=x.dataset.tbg;go();return}
  if(x=c("[data-tbm]")){S.tbm=x.dataset.tbm;go();return}
  if(x=c("[data-trg]")){S.trG=x.dataset.trg;go();return}
  if(c("[data-tqc]")){S.tq="";go();return}
  if(x=c("[data-pa]")){PS.agr=x.dataset.pa;go();return}
  if(x=c("[data-pj]")){PS.junta=+x.dataset.pj;go();return}
  if(c("[data-pfl]")){Object.assign(PS,{cat:null,set:null,rt:null,dmin:null,dmax:null,smin:null,smax:null});go();return}
  if(x=c("[data-psx]")){PS.sel.splice(+x.dataset.psx,1);go();return}
  if(c("[data-psl]")){PS.sel=[];go();return}
  if(x=c("[data-cm]")){if(CZ.modo!=x.dataset.cm){CZ.modo=x.dataset.cm;CZ.vals=[]}go();return}
  if(x=c("[data-rv]")){CZ.vals.splice(+x.dataset.rv,1);go();return}
  if(c("[data-czz]")){CZ.x={};go();return}});
function reEst(){const f=fP(),el=$(`[data-est="${CSS.escape(f.cod)}"]`);if(el){el.innerHTML=estoqueBox(f);gcTB();fit(el.parentElement)}}
document.addEventListener("change",e=>{const t=e.target,d=t.dataset;
  if(d.t2d){S.t2d[d.t2d]=idxAte(t.value);reEst();return}
  if(t.matches("[data-d4]")){S.d4=t.value;go();return}
  if(t.matches("[data-tbn]")){S.tbn=+t.value;go();return}
  if(t.matches("[data-tq]")){S.tq=t.value.trim();go();return}
  if(t.matches("[data-psd]")){PS.d=+t.value;go();return}
  if(d.pf){PS[d.pf]=t.value===""?null:+t.value;go();return}
  if(t.matches("[data-pbq]")){const v=t.value.trim(),cn=norm(v),o=[...t.list.options].find(y=>y.value==v);let x=null;
    if(o&&o.text=="grupo")x={t:"grp",v};else if(AX[cn])x={t:"cod",v:cn};else{const a=Object.values(AX).find(a=>a.tk==v);if(a)x={t:"cod",v:a.cod}}
    if(x&&!PS.sel.some(y=>y.t==x.t&&y.v==x.v)){PS.sel.push(x);go()}else t.value="";return}
  if(t.matches("[data-czb]")){const v=t.value.trim(),vals=new Set(Object.values(CADZ).map(a=>a[czKey()]));if(vals.has(v)&&!CZ.vals.includes(v)){CZ.vals.push(v);go()}return}
  if(t.matches("[data-cznd]")){CZ.nd=t.checked?1:0;go();return}
  const m=t.closest("details.ms[data-ms]");if(m&&(d.msv!=null||d.msall!=null)){const id=m.dataset.ms,all=[...m.querySelectorAll("[data-msv]")].map(y=>y.value);
    if(id=="trM"){if(d.msall!=null)S.trM=new Set(all);else t.checked?S.trM.add(t.value):S.trM.delete(t.value)}
    else{const k=id.slice(2);PS[k]=d.msall!=null?null:clica(PS[k],t.value,all)}go()}});
document.addEventListener("toggle",e=>{const d=e.target;if(!d.matches)return;if(d.matches("details.lz")&&d.open)lzFill(d);else if(d.matches("details.ms[data-ms]")){if(d.open)MSO=d.dataset.ms;else if(MSO==d.dataset.ms)MSO=null}},true);
// simulador: atualiza ao vivo; Enter desce para a linha seguinte
document.addEventListener("input",e=>{const i=e.target;if(!i.matches("input[data-fd]"))return;const m=PANE.conc,cod=i.dataset.c,fc=i.dataset.fd,v=num(i.value);CZ.x[cod]=CZ.x[cod]||{};if(v)CZ.x[cod][fc]=v;else delete CZ.x[cod][fc];
  const wv=m.querySelector(`[data-wp="${CSS.escape(cod+"|"+fc)}"]`);if(wv)wv.innerHTML=czW(cod,fc);const fs=fSel(),t=czTrades([CADZ[cod]],fs);
  m.querySelector(`[data-cztrade="${CSS.escape(cod)}"]`).textContent=br(t.compra);m.querySelector(`[data-czsale="${CSS.escape(cod)}"]`).textContent=br(t.venda);
  const a=CADZ[cod],cat=m.querySelector(`[data-czcat="${CSS.escape(a.c)}"]`),as=czAtivos().por.find(g=>g[0]?.c==a.c);if(cat&&as){const tt=czTrades(as,fs);cat.children[1].textContent=br(tt.compra);cat.children[2].textContent=br(tt.venda)}
  $("#czc").innerHTML=czCons()});
document.addEventListener("keydown",e=>{const typing=/INPUT|SELECT|TEXTAREA/.test(document.activeElement?.tagName||"");
  if(e.key=="Enter"&&e.target.matches?.("input[data-fd]")){e.preventDefault();const i=e.target;let row=i.closest("tr").nextElementSibling;while(row){const nx=[...row.querySelectorAll("input[data-fd]")].find(x=>x.dataset.fd==i.dataset.fd);if(nx){nx.focus();nx.select();break}row=row.nextElementSibling}return}
  if(e.key=="Escape"){if(DR.on){closeDR();e.preventDefault()}return}
  if(!typing&&(e.key=="/"||(e.key.toLowerCase()=="k"&&(e.ctrlKey||e.metaKey)))){e.preventDefault();$("#q").focus();$("#q").select();return}
  if(DR.on&&!typing&&DR.type=="a"&&(e.key=="ArrowLeft"||e.key=="ArrowRight")){e.preventDefault();navDR(e.key=="ArrowRight"?1:-1)}});
function navDR(k){if(!DR.list.length)return;const i=DR.list.indexOf(DR.key),j=(i+k+DR.list.length)%DR.list.length;DR.key=DR.list[j];drawer()}
matchMedia("(prefers-color-scheme: dark)").addEventListener?.("change",()=>{if((LS("tema")||"auto")=="auto"){tema();go()}});

// ================= início =================
tema();initTop();fzAp();initBusca();
if(!N||!D.fundos.length){$("#main").innerHTML='<div class="card"><p class="empty">Sem posições.</p></div>'}
else{const h=hashGet();go(true);if(h.a)openA(h.a,null);else if(h.g&&GX[h.g])openG(h.g);idle(EXP)}
</script></body></html>"""

ETAPAS = None


def main():
    global ETAPAS
    log(f"Painel attribution{' — TESTE (não publica)' if TESTE else ''} · cache: {V5}")
    if "--converter-cache" in sys.argv:
        return converte_cache()
    if "--limpar-cache" in sys.argv:
        stamp = pd.Timestamp.now().strftime("%Y%m%d_%H%M%S_%f")
        for nome in (f"pos_{H_POS}", "trades"):
            if (V5 / nome).exists():
                (V5 / nome).rename(V5 / f"{nome}_backup_{stamp}")
                log(f"Cache anterior preservado em: {V5 / f'{nome}_backup_{stamp}'}")
    hoje = pd.Timestamp.today().normalize()
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    if args:
        base = pd.to_datetime(args[0], dayfirst="/" in args[0]).normalize()
    else:
        base = carrega_cdi(hoje - pd.Timedelta(days=15), hoje - pd.Timedelta(days=1)).index.max()
    base = min(base, hoje - pd.Timedelta(days=1))                 # nunca a posição de hoje
    calendario = carrega_cdi(base - pd.Timedelta(days=15), base)
    if calendario.empty:
        raise RuntimeError("Sem calendario CDI para definir a data-base.")
    base = calendario.index.max()
    ETAPAS = Etapas()
    try:
        dados = build(base)
    except MemoryError:
        raise SystemExit("Faltou memória: feche outros programas e rode de novo (o que já veio do SQL está no cache).")
    ETAPAS.inicio("HTML")
    SAIDA.mkdir(parents=True, exist_ok=True)
    arq = SAIDA / ("painel_attribution_teste.html" if TESTE else "painel_attribution_v4.html")
    escreve_pagina(arq, dados)
    ETAPAS.fim(f"{arq.stat().st_size / 1e6:.1f} MB")
    log(f"\nGerado: {arq}")
    if os.environ.get("DASHBOARD_PUBLISH_DIR"):
        if TESTE:
            log("Versão de teste: HTML NÃO publicado em DASHBOARD_PUBLISH_DIR.")
        else:
            publicar(arq, "painel_attribution_v4.html")
    if not os.environ.get("DASHBOARD_NO_BROWSER"):
        webbrowser.open(arq.as_uri())


if __name__ == "__main__":
    main()
