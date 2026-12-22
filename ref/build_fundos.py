"""Universo de fundos peers de credito privado (CVM, dados publicos) + retornos 1M..24M.

Rode:  python build_fundos.py            (so reprocessa se a CVM publicou arquivo novo)
       python build_fundos.py --forca    (reprocessa mesmo sem arquivo novo)

Gera, nesta pasta (ref/):
  fundos_universo.csv.gz   1 linha por fundo peer (nivel que o investidor compra: FIC/classe de topo, nao o master)
  fundos_retornos.csv.gz   retorno pela cota (INF_DIARIO) 1M/3M/6M/12M/24M, ano, vol e drawdown 12M
  fundos_manifest.json     datas das fontes, parametros da regra e contagens
Regra e como conferir: REGRAS_fundos.md.

Fontes (todas publicas, dados.cvm.gov.br): registro_fundo_classe.zip (cadastro CVM 175), CDA mensal (carteira, para medir
o credito privado com look-through e achar quem e master), INF_DIARIO (cota, PL, cotistas), EXTRATO (taxas).
SND (debentures.com.br): cadastro das debentures, so para marcar as incentivadas (Lei 12.431).
Os arquivos brutos ficam em CVM_CACHE_FUNDOS (padrao: %LOCALAPPDATA%/cvm_cache_fundos no Windows, fora do OneDrive;
nos outros sistemas ref/cache_fundos/). O script le a data de cada arquivo na listagem da CVM e so baixa o que mudou.
"""
import io
import json
import os
import re
import sys
import time
import unicodedata
import zipfile
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import requests
from scipy import sparse

VERSAO = 3
# ------------------------------------------------------------------ REGRA DO UNIVERSO (ver REGRAS_fundos.md)
MIN_CREDITO = 0.35        # credito privado (look-through) >= 35% do PL no ultimo mes aberto da CDA
MIN_PL = 50e6             # PL >= R$ 50 mm (INF_DIARIO na data base)
MAX_DE_FUNDOS = 0.50      # ate 50% das cotas com outros fundos (acima disso e master: so entra via look-through)...
MIN_COTISTAS = 50         # ...salvo se tiver >= 50 cotistas diretos. Fora previdencia, < 50 cotistas = restrito de fato
CLASSIFICACOES = ("Renda Fixa", "Multimercado")
MIN_MASTER = 0.05         # master_chain: fundos que pesam >= 5% do PL via look-through
LIMITE_OCULTO = 0.05      # mes da CDA "aberto": ate 5% do valor confidencial
MESES_RET = 24
JANELAS = {"1m": 1, "3m": 3, "6m": 6, "12m": 12, "24m": 24}
# ------------------------------------------------------------------
CVM = "https://dados.cvm.gov.br/dados/FI"
SND = "https://www.debentures.com.br/exploreosnd/consultaadados/emissoesdedebentures/caracteristicas_e.asp?tip_deb=publicas&op_exc={}&ativo="
UA = {"User-Agent": "Mozilla/5.0 (paineis-credito ref builder)"}
REF = Path(__file__).resolve().parent
CACHE = Path(os.environ.get("CVM_CACHE_FUNDOS") or (Path(os.environ["LOCALAPPDATA"]) / "cvm_cache_fundos"
                                                    if os.environ.get("LOCALAPPDATA") else REF / "cache_fundos"))
MANIFEST = REF / "fundos_manifest.json"
REN = {"CNPJ_FUNDO": "CNPJ_FUNDO_CLASSE", "CNPJ_FUNDO_COTA": "CNPJ_FUNDO_CLASSE_COTA"}
PASSIVO = r"(?i)passiva|a pagar|obriga|lan.adas|exigibilidade"
CREDITO = ["debenture", "cri", "cra", "outros_receb", "nota_comercial", "outros_credito", "fidc"]
BANCARIO = ["lf", "cdb_outros_if"]
CATS = CREDITO + BANCARIO + ["titulo_publico", "compromissada", "cotas_outros", "acoes", "caixa", "outros"]


def log(*a):
    print(datetime.now().strftime("%H:%M:%S"), *a, flush=True)


def dig(s):
    return s.astype(str).str.replace(r"\D", "", regex=True).str.zfill(14)


def fmt(d):
    return d.str[:2] + "." + d.str[2:5] + "." + d.str[5:8] + "/" + d.str[8:12] + "-" + d.str[12:]


def sem_acento(s):
    return s.fillna("").map(lambda x: unicodedata.normalize("NFKD", x).encode("ascii", "ignore").decode().upper().strip())


# ------------------------------------------------------------------ download (educado: sequencial, timeout, so o que mudou)
def listagem(pasta):
    """{arquivo: data da listagem da CVM} - a data da listagem e a 'versao' do arquivo."""
    html = requests.get(f"{CVM}/{pasta}", headers=UA, timeout=60).text
    out = {}
    for nome, dt in re.findall(r'href="([^"/]+\.(?:zip|csv))".*?(\d{2}-\w{3}-\d{4} \d{2}:\d{2})', html):
        out[nome] = datetime.strptime(dt, "%d-%b-%Y %H:%M").strftime("%Y-%m-%d %H:%M")
    return out


def baixa(pasta, nome, versao, fontes):
    """Baixa se nao tem ou se a CVM publicou versao mais nova que a do manifest anterior / data do arquivo local."""
    f = CACHE / nome
    ts = datetime.strptime(versao, "%Y-%m-%d %H:%M").timestamp()
    if not f.exists() or f.stat().st_mtime < ts - 60:
        log(f"baixando {nome} ({versao})")
        tmp = f.with_suffix(".part")
        for t in range(3):
            try:
                with requests.get(f"{CVM}/{pasta}/{nome}", headers=UA, stream=True, timeout=600) as r:
                    r.raise_for_status()
                    with open(tmp, "wb") as o:
                        for ch in r.iter_content(1 << 20):
                            o.write(ch)
                break
            except requests.RequestException:
                if t == 2:
                    raise
                time.sleep(5 * (t + 1))
        tmp.replace(f)
        os.utime(f, (ts, ts))
        time.sleep(1)
    fontes[nome] = versao
    return f


def le_csv(z, nome, **kw):
    return pd.read_csv(z.open(nome), sep=";", encoding="latin1", dtype=str, quoting=3, **kw).rename(columns=REN)


# ------------------------------------------------------------------ cadastro
def cadastro(f):
    z = zipfile.ZipFile(f)
    c = le_csv(z, "registro_classe.csv")
    fu = le_csv(z, "registro_fundo.csv")
    s = le_csv(z, "registro_subclasse.csv")
    fu = fu[["ID_Registro_Fundo", "CNPJ_Fundo", "Tipo_Fundo", "Denominacao_Social", "Gestor", "CPF_CNPJ_Gestor",
             "Administrador", "CNPJ_Administrador"]].rename(columns={"Denominacao_Social": "nome_fundo"})
    c = c.merge(fu, on="ID_Registro_Fundo", how="left")
    prev = s[s.Previdenciario.eq("S")].ID_Registro_Classe.unique()
    c["previdenciario"] = c.ID_Registro_Classe.isin(prev)
    c["cnpj"] = dig(c.CNPJ_Classe)
    ordem = c.Situacao.map({"Em Funcionamento Normal": 0, "Fase Pré-Operacional": 1}).fillna(2)   # CNPJ repetido: o ativo
    return c.assign(_o=ordem).sort_values("_o").drop_duplicates("cnpj").drop(columns="_o").set_index("cnpj")


# ------------------------------------------------------------------ CDA: credito privado com look-through
def categoria(aplic, ativo):
    a, t = sem_acento(aplic), sem_acento(ativo)
    regras = [
        ("compromissada", a.str.contains("COMPROMISSADA")),
        ("debenture", a.str.contains("DEBENTURE")),
        ("fidc", a.str.contains("COTAS DE FUNDOS") & t.eq("FIDC")),
        ("cotas_outros", a.str.contains("COTAS DE FUNDOS")),
        ("cri", t.str.contains("RECEBIVEIS IMOBILIARIOS") | t.eq("CRI")),
        ("cra", t.eq("CRA") | t.str.contains("RECEBIVEIS DO AGRONEGOCIO")),
        ("outros_receb", t.str.contains("RECEBIVEIS")),
        ("nota_comercial", t.str.contains("NOTA PROMISSORIA|NOTA COMERCIAL|COMMERCIAL PAPER")),
        ("lf", t.str.contains("LETRA FINANCEIRA")),
        ("cdb_outros_if", a.str.contains("DEPOSITOS A PRAZO") | t.isin(["LCA", "LCI", "LIG"])),
        ("outros_credito", a.str.contains("CREDITO PRIVADO|AGRONEGOCIO") | t.isin(["CCB", "CCCB", "CCI", "CPR", "NCA", "CDCA"])),
        ("titulo_publico", a.str.contains("TITULOS PUBLICOS")),
        ("acoes", a.str.contains("ACOES|BDR|DEPOSITO DE VALORES")),
        ("caixa", a.str.contains("DISPONIBILIDADES")),
    ]
    out = pd.Series("outros", index=aplic.index)
    for nome, m in reversed(regras):           # a primeira regra que bate vence
        out[m.values] = nome
    return out


def le_cda(f):
    z = zipfile.ZipFile(f)
    nomes = [n for n in z.namelist() if n.startswith("cda_fi_")]     # cda_fie = FIDC/FIIM: fora (FIDC entra como cota)
    pl = pd.concat([le_csv(z, n) for n in nomes if "_PL_" in n])
    pl = pd.Series(pd.to_numeric(pl.VL_PATRIM_LIQ, errors="coerce").values, index=dig(pl.CNPJ_FUNDO_CLASSE)).groupby(level=0).last()
    cols = {"CNPJ_FUNDO_CLASSE", "CNPJ_FUNDO", "TP_APLIC", "TP_ATIVO", "VL_MERC_POS_FINAL", "CNPJ_FUNDO_CLASSE_COTA",
            "CNPJ_FUNDO_COTA", "CD_ATIVO", "NM_FUNDO_CLASSE_SUBCLASSE_COTA", "DENOM_SOCIAL"}
    pos = pd.concat([le_csv(z, n, usecols=lambda c: c in cols).assign(conf="CONFID" in n) for n in nomes if "_PL_" not in n],
                    ignore_index=True)
    pos["v"] = pd.to_numeric(pos.VL_MERC_POS_FINAL, errors="coerce").fillna(0)
    pos.loc[pos.TP_APLIC.fillna("").str.contains(PASSIVO), "v"] *= -1
    pos["fundo"] = dig(pos.CNPJ_FUNDO_CLASSE)
    pos["filho"] = dig(pos.CNPJ_FUNDO_CLASSE_COTA.fillna("")).where(pos.CNPJ_FUNDO_CLASSE_COTA.notna())
    nome = pos.drop_duplicates("fundo").set_index("fundo").DENOM_SOCIAL
    oculto = pos.v[pos.conf].abs().sum() / pos.v.abs().sum()
    return pl, pos, nome, oculto


def snd_incentivadas():
    """Codigos de debentures incentivadas (Lei 12.431) no SND. Cache de 7 dias; falhou -> usa o que tem."""
    cods = set()
    for exc in ("False", "True"):
        f = CACHE / f"snd_caracteristicas_{exc}.txt"
        if not f.exists() or time.time() - f.stat().st_mtime > 7 * 86400:
            try:
                r = requests.get(SND.format(exc), headers=UA, timeout=300)
                r.raise_for_status()
                f.write_bytes(r.content)
                time.sleep(1)
            except requests.RequestException as e:
                log(f"SND indisponivel ({type(e).__name__}); incentivada so pelo nome")
        if f.exists():
            t = f.read_bytes().decode("latin1").splitlines()
            i = next((j for j, l in enumerate(t) if l.startswith("Codigo do Ativo")), None)
            if i is not None:
                a = pd.read_csv(io.StringIO("\n".join(t[i:])), sep="\t", dtype=str, quoting=3)
                a.columns = [c.strip() for c in a.columns]
                cods |= set(a.loc[a["Deb. Incent. (Lei 12.431)"].str.strip().eq("S"), "Codigo do Ativo"].str.strip())
    return cods


def lookthrough(pl, pos, cad, incent):
    """E = D + W.D + W2.D + ... por categoria. W[i,j] = parte do PL de j que e do fundo i (so fundos com CDA e PL > 0).
    Cotas de FIDC nunca abrem (entram como credito 'fidc'). Devolve (fracao do PL por categoria, de_outros_fundos, M)."""
    tipo_filho = pos.filho.map(cad.Tipo_Classe).fillna("")
    eh_fidc = tipo_filho.str.contains("FIDC") | sem_acento(pos.TP_ATIVO).eq("FIDC")
    abre = pos.filho.isin(pl.index[pl > 0]) & (pos.filho != pos.fundo) & ~eh_fidc
    fundos = pd.Index(sorted(set(pl.index) | set(pos.fundo)))
    n = len(fundos)
    c = pos[abre]
    W = sparse.csr_matrix(((c.v / c.filho.map(pl)).values, (fundos.get_indexer(c.fundo), fundos.get_indexer(c.filho))), shape=(n, n))
    d = pos[~abre].copy()
    d["cat"] = categoria(d.TP_APLIC, d.TP_ATIVO).values
    d.loc[eh_fidc[~abre].values & ~d.TP_APLIC.fillna("").str.contains(PASSIVO).values, "cat"] = "fidc"
    d.loc[d.conf & d.cat.eq("cotas_outros"), "cat"] = "outros"       # cota confidencial: nao sabemos o que e
    cols = CATS + ["deb_incentivada", "confidencial"]
    extra = [d.assign(cat="deb_incentivada")[d.cat.eq("debenture") & d.CD_ATIVO.fillna("").str.strip().isin(incent)],
             d.assign(cat="confidencial")[d.conf]]
    dd = pd.concat([d] + extra, ignore_index=True)
    D = sparse.csr_matrix((dd.v.values, (fundos.get_indexer(dd.fundo), pd.Index(cols).get_indexer(dd.cat))), shape=(n, len(cols)))
    E, T = D.copy(), D
    for _ in range(15):
        T = W @ T
        if T.nnz == 0:
            break
        E = E + T
    plv = pl.reindex(fundos).values
    frac = pd.DataFrame(E.toarray() / np.where(plv > 0, plv, np.nan)[:, None], index=fundos, columns=cols)
    de_fundos = pd.Series(np.clip(np.asarray(W.sum(axis=0)).ravel(), 0, 1), index=fundos)
    return frac, de_fundos, W, fundos


def masters(idx, W, fundos, pl, nome):
    """Para cada fundo do universo: fundos abertos via look-through com >= MIN_MASTER do PL (o maior primeiro)."""
    rows = fundos.get_indexer(idx)
    R = W[rows, :]
    acc = R.copy()
    for _ in range(15):
        R = R @ W
        if R.nnz == 0:
            break
        acc = acc + R
    acc = acc.tocoo()
    m = pd.DataFrame({"fundo": idx[acc.row], "master": fundos[acc.col], "frac": acc.data})
    m["peso"] = m.frac * m.master.map(pl).values / m.fundo.map(pl).values
    m = m[m.peso >= MIN_MASTER].sort_values(["fundo", "peso"], ascending=[True, False])
    m["txt"] = fmt(m.master) + " " + m.master.map(nome).fillna("").str.slice(0, 60) + " (" + (m.peso * 100).round(0).astype(int).astype(str) + "%)"
    return m.groupby("fundo").agg(master_principal=("master", "first"), master_chain=("txt", " | ".join), n_masters=("master", "size"))


# ------------------------------------------------------------------ INF_DIARIO
def recorte_diario(f, versao):
    """Cota/PL/cotistas por classe e dia. Classe sem linha propria: cota da subclasse de maior PL, PL e cotistas somados."""
    out = CACHE / f"rec_{f.stem}.parquet"
    if out.exists() and out.stat().st_mtime >= f.stat().st_mtime:
        return out
    z = zipfile.ZipFile(f)
    d = pd.concat([le_csv(z, n) for n in z.namelist()], ignore_index=True)
    d["cnpj"] = dig(d.CNPJ_FUNDO_CLASSE)
    for c in ("VL_QUOTA", "VL_PATRIM_LIQ", "NR_COTST", "CAPTC_DIA", "RESG_DIA"):
        d[c] = pd.to_numeric(d[c], errors="coerce")
    sub = d.ID_SUBCLASSE.notna() if "ID_SUBCLASSE" in d else pd.Series(False, index=d.index)
    cls = d[~sub]
    s = d[sub & ~pd.MultiIndex.from_arrays([d.cnpj, d.DT_COMPTC]).isin(pd.MultiIndex.from_arrays([cls.cnpj, cls.DT_COMPTC]))]
    if len(s):
        maior = s.groupby(["cnpj", "ID_SUBCLASSE"]).VL_PATRIM_LIQ.sum().groupby(level=0).idxmax().map(lambda t: t[1])
        agg = s.groupby(["cnpj", "DT_COMPTC"])[["VL_PATRIM_LIQ", "NR_COTST", "CAPTC_DIA", "RESG_DIA"]].sum()
        cota = s[s.ID_SUBCLASSE == s.cnpj.map(maior)].set_index(["cnpj", "DT_COMPTC"]).VL_QUOTA
        s = agg.assign(VL_QUOTA=cota).reset_index()
    r = pd.concat([cls, s], ignore_index=True)[["cnpj", "DT_COMPTC", "VL_QUOTA", "VL_PATRIM_LIQ", "NR_COTST", "CAPTC_DIA", "RESG_DIA"]]
    r = r.rename(columns={"DT_COMPTC": "data", "VL_QUOTA": "cota", "VL_PATRIM_LIQ": "pl", "NR_COTST": "cotistas",
                          "CAPTC_DIA": "captacao", "RESG_DIA": "resgate"})
    r["data"] = pd.to_datetime(r.data)
    r = r.drop_duplicates(["cnpj", "data"], keep="last")
    r.to_parquet(out, index=False)
    return out


def data_base(d):
    """Ultimo dia em que pelo menos 80% dos fundos que costumam informar ja informaram."""
    n = d.groupby("data").cnpj.size()
    ref = n[n.index >= n.index.max() - pd.Timedelta(days=45)].quantile(0.9)
    return n[n >= 0.8 * ref].index.max()


def retornos(d, cnpjs, base):
    d = d[d.cnpj.isin(cnpjs) & d.cota.gt(0) & (d.data <= base)].sort_values(["cnpj", "data"])
    g = {k: v.set_index("data") for k, v in d.groupby("cnpj")}
    rows = []
    for c in cnpjs:
        x = g.get(c)
        if x is None:
            rows.append({"cnpj": c})
            continue
        q = x.cota
        med = q.rolling(5, center=True, min_periods=1).median()
        ruim = (q / med - 1).abs() > 0.2                # cota digitada errada (pico isolado): descarta o dia
        q = q[~ruim]
        fim = q.index[-1]
        r = {"cnpj": c, "data_cota": fim.date(), "defasada": (base - fim).days > 5, "cotas_descartadas": int(ruim.sum())}
        dq = q[fim - pd.DateOffset(months=24):].pct_change().abs()
        r["salto_cota_24m"] = bool((dq > 0.05).any())   # queda/alta > 5% num dia: amortizacao, evento de credito ou fechado

        def em(t):                                  # ultima cota ate t, com no maximo 7 dias de folga
            s = q[:t]
            return s.iloc[-1] if len(s) and (t - s.index[-1]).days <= 7 else np.nan
        for k, m in JANELAS.items():
            r[f"ret_{k}"] = q.iloc[-1] / em(fim - pd.DateOffset(months=m)) - 1
        r["ret_ano"] = q.iloc[-1] / em(pd.Timestamp(fim.year - 1, 12, 31)) - 1
        u = q[fim - pd.DateOffset(months=12):]
        dr = u.pct_change().dropna()
        r["vol_12m"] = dr.std() * np.sqrt(252) if len(dr) > 120 else np.nan
        r["max_drawdown_12m"] = (u / u.cummax() - 1).min() if len(u) > 120 else np.nan
        r["dias_queda_12m"] = int((dr < 0).sum()) if len(dr) > 120 else np.nan
        rows.append(r)
    return pd.DataFrame(rows)


# ------------------------------------------------------------------ taxas (EXTRATO)
def taxas(f):
    e = pd.read_csv(f, sep=";", encoding="latin1", dtype=str, quoting=3,
                    usecols=lambda c: c in {"CNPJ_FUNDO_CLASSE", "DT_COMPTC", "TAXA_ADM", "TAXA_PERFM", "EXISTE_TAXA_PERFM",
                                            "PARAM_TAXA_PERFM", "PR_INDICE_REFER_TAXA_PERFM", "APLIC_MIN", "QT_DIA_PAGTO_RESGATE"})
    e["cnpj"] = dig(e.CNPJ_FUNDO_CLASSE)
    e = e.sort_values("DT_COMPTC").drop_duplicates("cnpj", keep="last").set_index("cnpj")
    adm = pd.to_numeric(e.TAXA_ADM, errors="coerce")
    perf = pd.to_numeric(e.TAXA_PERFM, errors="coerce")
    return pd.DataFrame({"taxa_adm_pct": adm.where(adm <= 10),               # acima de 10 o fundo informou em R$: descarta
                         "taxa_perf_pct": perf.where((perf <= 50) & e.EXISTE_TAXA_PERFM.eq("S")),
                         "taxa_perf_ref": e.PARAM_TAXA_PERFM.where(e.EXISTE_TAXA_PERFM.eq("S")),
                         "aplic_min": pd.to_numeric(e.APLIC_MIN, errors="coerce"),
                         "dias_pagto_resgate": pd.to_numeric(e.QT_DIA_PAGTO_RESGATE, errors="coerce"),
                         "extrato_data": e.DT_COMPTC})


# ------------------------------------------------------------------
def main(forca=False):
    CACHE.mkdir(parents=True, exist_ok=True)
    antes = json.loads(MANIFEST.read_text(encoding="utf-8")) if MANIFEST.exists() else {}
    l_cad, l_cda = listagem("CAD/DADOS/"), listagem("DOC/CDA/DADOS/")
    l_dia, l_ext = listagem("DOC/INF_DIARIO/DADOS/"), listagem("DOC/EXTRATO/DADOS/")
    meses_cda = sorted((k for k in l_cda if re.fullmatch(r"cda_fi_\d{6}\.zip", k)), reverse=True)
    meses_dia = sorted(k for k in l_dia if re.fullmatch(r"inf_diario_fi_\d{6}\.zip", k))[-(MESES_RET + 2):]
    regra = {"MIN_CREDITO": MIN_CREDITO, "MIN_PL": MIN_PL, "MAX_DE_FUNDOS": MAX_DE_FUNDOS, "MIN_COTISTAS": MIN_COTISTAS, "CLASSIFICACOES": list(CLASSIFICACOES),
             "LIMITE_OCULTO": LIMITE_OCULTO, "MIN_MASTER": MIN_MASTER, "VERSAO": VERSAO}
    assinatura = {"registro_fundo_classe.zip": l_cad["registro_fundo_classe.zip"], "extrato_fi.csv": l_ext["extrato_fi.csv"],
                  **{k: l_cda[k] for k in meses_cda[:6]}, **{k: l_dia[k] for k in meses_dia}}
    if (not forca and antes.get("assinatura") == assinatura and antes.get("regra") == regra
            and (REF / "fundos_universo.csv.gz").exists() and (REF / "fundos_retornos.csv.gz").exists()):
        log("nada mudou na CVM desde a ultima geracao: nada a fazer")
        return
    fontes = {}
    cad = cadastro(baixa("CAD/DADOS", "registro_fundo_classe.zip", l_cad["registro_fundo_classe.zip"], fontes))

    # ultimo mes aberto da CDA (os mais novos tem posicoes confidenciais por ate ~90 dias)
    ocultos = antes.get("cda_oculto", {})
    for arq in meses_cda:
        if ocultos.get(arq, {}).get("versao") == l_cda[arq] and ocultos[arq]["oculto"] > LIMITE_OCULTO:
            continue                                     # ja medido nesta versao e ainda fechado: nao baixa de novo
        pl, pos, nome_cda, oculto = le_cda(baixa("DOC/CDA/DADOS", arq, l_cda[arq], fontes))
        ocultos[arq] = {"versao": l_cda[arq], "oculto": round(float(oculto), 4)}
        log(f"{arq}: {oculto:.1%} confidencial")
        if oculto <= LIMITE_OCULTO:
            break
    mes = arq[7:13]
    incent = snd_incentivadas()
    frac, de_fundos, W, fundos = lookthrough(pl, pos, cad, incent)

    # INF_DIARIO
    rec = [recorte_diario(baixa("DOC/INF_DIARIO/DADOS", a, l_dia[a], fontes), l_dia[a]) for a in meses_dia]
    d = pd.concat([pd.read_parquet(r) for r in rec], ignore_index=True)
    base = data_base(d)
    ult = d[d.data <= base].sort_values("data").groupby("cnpj").last()
    tx = taxas(baixa("DOC/EXTRATO/DADOS", "extrato_fi.csv", l_ext["extrato_fi.csv"], fontes))

    # candidatos = todas as classes FIF com CDA no mes
    f = frac.join(de_fundos.rename("de_outros_fundos"))
    f = f[f.index.isin(cad.index)].join(cad, how="inner")
    f["pl_cda"] = pl.reindex(f.index)
    f["pl"] = ult.pl.reindex(f.index).fillna(f.pl_cda)
    f["cotistas"] = ult.cotistas.reindex(f.index)
    f["data_pl"] = ult.data.reindex(f.index).dt.date
    f["credito_privado"] = f[CREDITO].sum(axis=1)
    f["credito_bancario"] = f[BANCARIO].sum(axis=1)
    f["soberano"] = f.titulo_publico + f.compromissada
    nome = sem_acento(f.Denominacao_Social)
    f["incentivado"] = nome.str.contains(r"INCENTIVAD|INFRA|12\.?431") | (f.deb_incentivada >= 0.5)
    f["previdencia"] = f.previdenciario | nome.str.contains(r"\bPREV|FLEXPREV|PREVIDEN|PGBL|VGBL|\bFIE\b")
    f["publico_alvo"] = f.Publico_Alvo
    regras = {
        "tipo_fif": f.Tipo_Classe.fillna("").str.startswith("Classes de Cotas de Fundos FIF"),
        "ativo": f.Situacao.eq("Em Funcionamento Normal"),
        "classificacao": f.Classificacao.isin(CLASSIFICACOES),
        "nao_exclusivo": ~f.Exclusivo.eq("S") | f.previdencia,   # previdencia: exclusivo da seguradora (PGBL/VGBL), vale
        "topo": (f.de_outros_fundos < MAX_DE_FUNDOS) | (f.cotistas >= MIN_COTISTAS),
        "investidor": f.previdencia | (f.cotistas >= MIN_COTISTAS),   # previdencia (FIE): 1 cotista = a seguradora
        "credito": f.credito_privado >= MIN_CREDITO,
        "pl": f.pl >= MIN_PL,
    }
    ok = pd.concat(regras, axis=1)
    f["regras_falhas"] = ok.apply(lambda r: ",".join(k for k, v in r.items() if not v), axis=1)
    diag = ["Denominacao_Social", "Tipo_Classe", "Situacao", "Classificacao", "Classificacao_Anbima", "Exclusivo",
            "Publico_Alvo", "Gestor", "Data_Inicio", "pl", "pl_cda", "cotistas", "de_outros_fundos", "credito_privado",
            "credito_bancario", "soberano", "incentivado", "previdencia", "regras_falhas"] + CATS + ["deb_incentivada", "confidencial"]
    f[diag].astype({"Data_Inicio": str}).to_parquet(CACHE / f"candidatos_{mes}.parquet")   # diagnostico p/ calibrar (fora do repo)
    u = f[ok.all(axis=1)].copy()
    log(f"universo: {len(u)} fundos de {len(f)} classes FIF com CDA em {mes}")

    m = masters(u.index, W, fundos, pl, nome_cda.reindex(fundos).fillna(fundos.to_series().map(cad.Denominacao_Social)))
    u = u.join(m).join(tx)
    pct = {c: f"pct_{c}" for c in CATS + ["credito_privado", "credito_bancario", "soberano", "deb_incentivada", "confidencial"]}
    out = pd.DataFrame({
        "cnpj_classe": fmt(u.index.to_series()), "nome": u.Denominacao_Social, "gestor": u.Gestor,
        "cnpj_gestor": u.CPF_CNPJ_Gestor.fillna("").pipe(lambda s: s.where(s.str.len() < 14, fmt(dig(s)))),
        "administrador": u.Administrador, "cnpj_fundo": fmt(dig(u.CNPJ_Fundo.fillna(""))), "nome_fundo": u.nome_fundo,
        "classificacao": u.Classificacao, "classificacao_anbima": u.Classificacao_Anbima, "indicador": u.Indicador_Desempenho,
        "publico_alvo": u.Publico_Alvo, "previdencia": u.previdencia, "incentivado_12431": u.incentivado,
        "data_inicio": u.Data_Inicio, "pl": u.pl.round(2), "data_pl": u.data_pl, "cotistas": u.cotistas,
        "taxa_adm_pct": u.taxa_adm_pct, "taxa_perf_pct": u.taxa_perf_pct, "taxa_perf_ref": u.taxa_perf_ref,
        "aplic_min": u.aplic_min, "dias_pagto_resgate": u.dias_pagto_resgate,
        "mes_cda": f"{mes[:4]}-{mes[4:]}", "pl_cda": u.pl_cda.round(2), "de_outros_fundos": u.de_outros_fundos.round(4),
        **{v: u[k].round(4) for k, v in pct.items()},
        "master_principal": fmt(u.master_principal.fillna("").where(u.master_principal.notna(), "")).where(u.master_principal.notna()),
        "n_masters": u.n_masters.fillna(0).astype(int), "master_chain": u.master_chain,
    }).sort_values("pl", ascending=False)
    no_u = set(out.cnpj_classe)                       # abre em outro fundo do universo: cuidado ao somar PL (dupla contagem)
    out["abre_em_universo"] = out.master_chain.fillna("").map(
        lambda s: any(m in no_u for m in re.findall(r"\d{2}\.\d{3}\.\d{3}/\d{4}-\d{2}", s)))
    out.to_csv(REF / "fundos_universo.csv.gz", index=False, encoding="utf-8", compression="gzip")

    r = retornos(d, list(u.index), base)
    r.insert(1, "data_base", base.date())
    r["cnpj"] = fmt(r.cnpj)
    r = r.rename(columns={"cnpj": "cnpj_classe"})
    r.to_csv(REF / "fundos_retornos.csv.gz", index=False, encoding="utf-8", compression="gzip", float_format="%.6g")

    MANIFEST.write_text(json.dumps({
        "gerado_em": datetime.now().strftime("%Y-%m-%d %H:%M"), "data_base_cotas": str(base.date()), "mes_cda": f"{mes[:4]}-{mes[4:]}",
        "regra": regra, "assinatura": assinatura, "fontes_baixadas": fontes, "cda_oculto": ocultos,
        "contagens": {"classes_fif_com_cda": int(regras["tipo_fif"].sum()), "universo": int(len(out)),
                      "pl_universo_bi": round(float(out.pl.sum()) / 1e9, 1),
                      "com_retorno_12m": int(r.ret_12m.notna().sum()), "com_retorno_24m": int(r.ret_24m.notna().sum()),
                      "incentivados": int(out.incentivado_12431.sum()), "previdencia": int(out.previdencia.sum()),
                      "com_master": int((out.n_masters > 0).sum()), "abre_em_universo": int(out.abre_em_universo.sum()), "falhas_por_regra": {k: int((~v).sum()) for k, v in regras.items()}},
    }, indent=1, ensure_ascii=False), encoding="utf-8")
    log(f"pronto: {len(out)} fundos, cotas ate {base.date()}, CDA {mes}")


if __name__ == "__main__":
    main(forca="--forca" in sys.argv)
