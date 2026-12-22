"""Universo de debentures (referencia publica): codigo -> ISIN, emissor, CNPJ, setor, indexador, taxa, datas, volume.

Fontes (so dados publicos; regras em REGRAS_debentures.md):
  SND (debentures.com.br, export de caracteristicas)  - base principal, 1 linha por codigo
  B3 base de ISINs (NUMERACA/EMISSOR)                 - 2a fonte do CNPJ do emissor (via ISIN)
  CVM cad_cia_aberta                                  - setor de atividade (por CNPJ do emissor)
  ANBIMA merc. secundario (dbAAMMDD.txt)              - ultima data em que a ANBIMA marcou o papel
  CVM CDA (opcional, zips locais)                     - codigo <-> ISIN dos papeis que os fundos carregam

Uso:
  python build_debentures.py                 incremental sobre ref/debentures.csv.gz (se existir)
  python build_debentures.py --full          refaz tudo
  python build_debentures.py --cda a.zip b.zip   tambem le zips cda_fi_AAAAMM.zip ja baixados

Saidas (nesta pasta): debentures.csv.gz, debentures_manifest.json, debentures_conflitos.csv, emissores_setor_cvm.csv.gz
O painel diario so LE esses arquivos; nunca chama este builder.
"""
import argparse, base64, gzip, hashlib, io, json, re, sys, time, zipfile
from datetime import date, datetime, timedelta
from email.utils import formatdate
from pathlib import Path

import pandas as pd
import requests

AQUI = Path(__file__).resolve().parent
UA = {"User-Agent": "Mozilla/5.0 (paineis-credito ref builder)"}
URL_SND = "https://www.debentures.com.br/exploreosnd/consultaadados/emissoesdedebentures/"
# o export (_e.asp) le o tipo (publicas/privadas) da sessao ASP: abrir antes o formulario (_f.asp) do mesmo tipo
SND_FORM = URL_SND + "caracteristicas_f.asp?tip_deb={}"
SND_EXPORT = URL_SND + "caracteristicas_e.asp?tip_deb={}&op_exc={}"
TIPOS_SND = ("publicas", "privadas")
URL_ISIN_ID = "https://sistemaswebb3-listados.b3.com.br/isinProxy/IsinCall/GetTextDownload/"
URL_ISIN = "https://sistemaswebb3-listados.b3.com.br/isinProxy/IsinCall/GetFileDownload/"
URL_CAD = "https://dados.cvm.gov.br/dados/CIA_ABERTA/CAD/DADOS/cad_cia_aberta.csv"
URL_ANBIMA = "https://www.anbima.com.br/informacoes/merc-sec-debentures/arqs/db{:%y%m%d}.txt"
JANELA_ANOS = 3            # excluidos com saida/vencimento a partir de 1/jan de (ano - 3)
REFRESH_EXCLUIDOS = 30     # dias: rebaixa a lista de excluidos mesmo sem sumico de codigo
PAUSA = 1.0                # segundos entre requests (sequencial)

COLS = ["codigo", "isin", "emissor", "cnpj_emissor", "cnpj_raiz", "cnpj_matriz", "cnpj_fonte", "cnpj_confianca", "cnpj_isin_b3",
        "setor", "setor_fonte", "setor_grupo", "setor_grupo_fonte", "indexador", "percentual_indexador", "taxa_juros", "remuneracao",
        "data_emissao", "vencimento", "vencimento_atual", "volume_emissao", "qtd_emitida", "qtd_mercado",
        "vn_emissao", "vn_atual", "incentivada", "garantia", "emissao", "serie", "registro_cvm", "tipo_oferta",
        "situacao", "data_saida", "motivo_saida", "anbima_ultima_data", "isin_cda", "fonte_registro",
        "visto_em", "alterado_em"]
NUCLEO = ["isin", "emissor", "cnpj_emissor", "indexador", "percentual_indexador", "taxa_juros", "data_emissao",
          "vencimento_atual", "qtd_emitida", "qtd_mercado", "incentivada", "situacao", "data_saida"]


# ----------------------------------------------------------------- utilitarios
_ultimo = [0.0]
def get(url, timeout=300, tentativas=3, sessao=None, **kw):
    h = {**UA, **kw.pop("headers", {})}
    cliente = sessao or requests
    for t in range(tentativas):
        espera = PAUSA * (1 + 5 * t) - (time.time() - _ultimo[0])
        if espera > 0:
            time.sleep(espera)
        try:
            return cliente.get(url, headers=h, timeout=timeout, **kw)
        except (requests.ConnectionError, requests.Timeout):
            if t == tentativas - 1:
                raise
        finally:
            _ultimo[0] = time.time()


def cnpj14(s):
    s = s.fillna("").astype(str).str.replace(r"\D", "", regex=True)
    return s.where(s.eq("") | s.str.fullmatch("0+"), s.str.zfill(14)).where(~s.str.fullmatch("0+"), "")


def matriz(raiz):
    """CNPJ da matriz (raiz + 0001 + DV); e o CNPJ que a CVM usa em DFP/ITR/cadastro."""
    if not re.fullmatch(r"\d{8}", raiz or ""):
        return ""
    b = raiz + "0001"
    for pesos in ([5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2], [6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2]):
        r = sum(int(x) * p for x, p in zip(b, pesos)) % 11
        b += str(0 if r < 2 else 11 - r)
    return b


def num(s):
    s = s.fillna("").astype(str).str.strip()
    s = s.where(~s.str.contains(","), s.str.replace(".", "", regex=False).str.replace(",", ".", regex=False))
    return pd.to_numeric(s, errors="coerce")


def iso(s):
    return pd.to_datetime(s, format="%d/%m/%Y", errors="coerce").dt.strftime("%Y-%m-%d").fillna("")


def sem_acento(s):
    import unicodedata
    return "".join(c for c in unicodedata.normalize("NFKD", s) if not unicodedata.combining(c))


def fonte(url, conteudo=None, **extra):
    d = {"url": url, "baixado_em": datetime.now().isoformat(timespec="seconds"), **extra}
    if conteudo is not None:
        d["bytes"], d["sha256"] = len(conteudo), hashlib.sha256(conteudo).hexdigest()
    return d


# ----------------------------------------------------------------- SND
def le_snd(conteudo):
    t = conteudo.decode("latin1").splitlines()
    i = next((j for j, l in enumerate(t) if l.startswith("Codigo do Ativo")), None)
    if i is None:
        raise ValueError("SND: resposta sem cabecalho 'Codigo do Ativo'")
    a = pd.read_csv(io.StringIO("\n".join(t[i:])), sep="\t", dtype=str, quoting=3)
    a.columns = a.columns.str.strip()
    a = a.apply(lambda s: s.str.strip()).fillna("")
    mot = a["Motivo de Saida"]
    dsai = mot.str.extract(r"^(\d{2}/\d{2}/\d{4})")[0]
    idx = a["indice"].map(lambda v: sem_acento(v).upper().replace("SEM-INDICE", "SEM INDICE").replace("IGP-M", "IGPM"))
    pct, tx = num(a["Percentual Multiplicador/Rentabilidade"]), num(a["Juros Criterio Novo - Taxa"])
    qtd, vn = num(a["Quantidade Emitida"]), num(a["Valor Nominal na Emissao"])
    d = pd.DataFrame({
        "codigo": a["Codigo do Ativo"].str.upper(), "isin": a["ISIN"].str.upper(), "emissor": a["Empresa"],
        "cnpj_snd": cnpj14(a["CNPJ"]), "indexador": idx.replace({"PRE": "PRE"}),
        "percentual_indexador": pct, "taxa_juros": tx,
        "data_emissao": iso(a["Data de Emissao"]), "vencimento": iso(a["Data de Vencimento"]),
        "vencimento_atual": iso(a["Data de Saida / Novo Vencimento"]).where(lambda s: s.ne(""), iso(a["Data de Vencimento"])),
        "volume_emissao": (qtd * vn).round(2), "qtd_emitida": qtd, "qtd_mercado": num(a["Quantidade em Mercado"]),
        "vn_emissao": vn, "vn_atual": num(a["Valor Nominal Atual"]),
        "incentivada": a["Deb. Incent. (Lei 12.431)"].str.upper().str[:1],
        "garantia": a["Garantia/Especie"].map(sem_acento), "emissao": a["Emissao"], "serie": a["Serie"],
        "registro_cvm": a["Registro CVM da Emissao"],
        "situacao": a["Situacao"].map(sem_acento),
        "data_saida": iso(dsai.fillna("")), "motivo_saida": mot.str.replace(r"^\d{2}/\d{2}/\d{4}\s*-\s*", "", regex=True).map(sem_acento).str.upper(),
    })
    d["remuneracao"] = d.apply(remuneracao, axis=1)
    return d


def remuneracao(r):
    i, p, t = r.indexador, r.percentual_indexador, r.taxa_juros
    f = lambda x: f"{x:.4f}".rstrip("0").rstrip(".").replace(".", ",")
    if i == "PRE":
        return f"PRE {f(t)}%" if pd.notna(t) else "PRE"
    if pd.notna(p) and abs(p - 100) > 1e-9 and (pd.isna(t) or t == 0):
        return f"{f(p)}% {i}"
    s = i if pd.isna(p) or abs(p - 100) < 1e-9 else f"{f(p)}% {i}"
    return f"{s} + {f(t)}%" if pd.notna(t) and t != 0 else s


def baixa_snd(tipo, excluidos):
    with requests.Session() as s:
        get(SND_FORM.format(tipo), timeout=60, sessao=s).raise_for_status()
        url = SND_EXPORT.format(tipo, "True" if excluidos else "False")
        r = get(url, sessao=s)
    r.raise_for_status()
    d = le_snd(r.content)
    if d.empty:
        raise ValueError(f"SND {tipo} vazio")
    return d.assign(tipo_oferta=tipo[:-1]), fonte(url, r.content, linhas=len(d))


def janela(d, hoje):
    """Registrados sempre; excluidos so se sairam (ou venceram) dentro da janela."""
    corte = f"{hoje.year - JANELA_ANOS}-01-01"
    reg = d.situacao.str.startswith("Registrado")
    ref = d.data_saida.where(d.data_saida.ne(""), d.vencimento_atual)
    return d[reg | ref.ge(corte) | d.data_emissao.ge(corte)]


# ----------------------------------------------------------------- B3 base de ISINs
def b3_id():
    r = get(URL_ISIN_ID, timeout=60)
    r.raise_for_status()
    return r.json()["geralPt"]


def baixa_isin(isins, geral):
    """ISIN -> (codigo emissor B3, CNPJ emissor B3, nome B3). Le so os ISINs pedidos."""
    r = get(URL_ISIN + base64.b64encode(str(geral["id"]).encode()).decode(), timeout=600)
    r.raise_for_status()
    z = zipfile.ZipFile(io.BytesIO(r.content))
    n = pd.read_csv(z.open("NUMERACA.TXT"), header=None, dtype=str, encoding="utf-8", encoding_errors="replace",
                    usecols=[2, 3, 20])
    n.columns = ["isin", "emi", "tipo"]
    e = pd.read_csv(z.open("EMISSOR.TXT"), header=None, dtype=str, encoding="utf-8", encoding_errors="replace")
    e = e.iloc[:, :3]
    e.columns = ["emi", "nome_b3", "cnpj_isin_b3"]
    e["cnpj_isin_b3"] = cnpj14(e.cnpj_isin_b3)
    dbs = n[n.tipo.str.startswith("DB", na=False)]
    pedidos = pd.DataFrame({"isin": sorted(isins)})
    m = pedidos.merge(n[["isin", "emi"]].drop_duplicates("isin"), on="isin", how="left")
    m["emi"] = m.emi.fillna(m["isin"].str[2:6])          # ISIN fora da NUMERACA (inativo): AAAA do ISIN = codigo do emissor B3
    m = m.merge(e.drop_duplicates("emi"), on="emi", how="left")
    meta = fonte(URL_ISIN, r.content, id=geral["id"], gerado=geral.get("dataGeracao"), isins_debenture=int(len(dbs)))
    return m.drop_duplicates("isin").set_index("isin"), meta, set(dbs["isin"])


# ----------------------------------------------------------------- CVM cadastro (setor)
def baixa_setor(prev_meta, arq):
    h = {}
    if prev_meta.get("last_modified") and arq.exists():
        h["If-Modified-Since"] = prev_meta["last_modified"]
    r = get(URL_CAD, timeout=300, headers=h)
    if r.status_code == 304:
        return pd.read_csv(arq, dtype=str).fillna(""), {**prev_meta, "checado_em": datetime.now().isoformat(timespec="seconds")}
    r.raise_for_status()
    c = pd.read_csv(io.BytesIO(r.content), sep=";", encoding="latin1", dtype=str).fillna("")
    s = pd.DataFrame({"cnpj": cnpj14(c.CNPJ_CIA), "denom_social": c.DENOM_SOCIAL, "setor": c.SETOR_ATIV.str.strip(),
                      "situacao": c.SIT, "categoria": c.CATEG_REG, "dt_reg": c.DT_REG})
    s = s[s.cnpj.ne("") & s.setor.ne("")].sort_values(["cnpj", "dt_reg"]).drop_duplicates("cnpj", keep="last")
    s.to_csv(arq, index=False, compression="gzip")
    return s, fonte(URL_CAD, r.content, linhas=len(s), last_modified=r.headers.get("Last-Modified", formatdate(usegmt=True)))


def aplica_setor(d, s):
    exato = s.set_index("cnpj").setor
    raiz = s.assign(r=s.cnpj.str[:8]).groupby("r").setor.agg(lambda x: x.mode().iat[0] if x.nunique() == 1 else "")
    se = d.cnpj_emissor.map(exato).fillna("")
    sr = d.cnpj_emissor.str[:8].map(raiz).fillna("")
    d["setor"] = se.where(se.ne(""), sr)
    d["setor_fonte"] = pd.Series("", index=d.index).mask(sr.ne(""), "CVM cad_cia_aberta (raiz CNPJ)").mask(se.ne(""), "CVM cad_cia_aberta")
    return d


# ----------------------------------------------------------------- ANBIMA
def baixa_anbima(hoje, ja_tem=""):
    """Ultimo arquivo diario disponivel (volta ate 7 dias). Retorna (data, codigos, meta) ou (None, set(), None)."""
    for k in range(8):
        dia = hoje - timedelta(days=k)
        if dia.isoformat() <= ja_tem:
            break
        if dia.weekday() >= 5:
            continue
        r = get(URL_ANBIMA.format(dia), timeout=60)
        if r.status_code == 200 and r.content.count(b"@") > 8:
            linhas = r.content.decode("latin1").splitlines()
            cods = {l.split("@")[0].strip().upper() for l in linhas[3:] if l.count("@") > 5}
            return dia.isoformat(), cods, fonte(URL_ANBIMA.format(dia), r.content, codigos=len(cods))
    return None, set(), None


# ----------------------------------------------------------------- CVM CDA (opcional)
def le_cda(zips):
    """BLC_4 'Debentures': codigo <-> ISIN como os fundos informam (votos = linhas fundo-mes)."""
    partes = []
    for p in zips:
        with zipfile.ZipFile(p) as z:
            n = next(x for x in z.namelist() if "_BLC_4_" in x)
            b = pd.read_csv(z.open(n), sep=";", encoding="latin1", dtype=str,
                            usecols=["TP_APLIC", "CD_ATIVO", "CD_ISIN"]).fillna("")
        b = b[b.TP_APLIC.str.startswith("Deb")]
        partes.append(pd.DataFrame({"codigo": b.CD_ATIVO.str.strip().str.upper(), "isin": b.CD_ISIN.str.strip().str.upper(),
                                    "mes": re.search(r"(\d{6})", Path(p).name).group(1)}))
    if not partes:
        return pd.DataFrame(columns=["codigo", "isin", "votos"]), []
    c = pd.concat(partes)
    c = c[c.codigo.str.fullmatch(r"[A-Z0-9]{4,12}") & c["isin"].str.fullmatch(r"BR[A-Z0-9]{10}")]
    v = c.groupby(["codigo", "isin"]).size().rename("votos").reset_index()
    return v, sorted(c.mes.unique())


# ----------------------------------------------------------------- montagem
def build(saida=AQUI, full=False, cda_zips=(), hoje=None):
    hoje = hoje or date.today()
    saida = Path(saida)
    arq, man_arq = saida / "debentures.csv.gz", saida / "debentures_manifest.json"
    prev = None if full or not arq.exists() else pd.read_csv(arq, dtype=str, keep_default_na=False)
    pman = {} if prev is None or not man_arq.exists() else json.loads(man_arq.read_text(encoding="utf-8"))
    fontes, log = {}, []

    # 1) SND registrados sempre (e o detector de novidades); excluidos so quando preciso
    partes = []
    pf = pman.get("fontes", {})
    for tipo in TIPOS_SND:
        reg, fontes[f"snd_{tipo}_registrados"] = baixa_snd(tipo, False)
        partes.append(reg)
        chave, ant = f"snd_{tipo}_excluidos", None
        if prev is not None and chave in pf:
            ant = prev[prev.fonte_registro.eq("SND") & prev.tipo_oferta.eq(tipo[:-1])]
            sumiu = set(ant.codigo[ant.situacao.str.startswith("Registrado")]) - set(reg.codigo)
            velho = pf[chave].get("baixado_em", "2000-01-01")[:10]
            if sumiu or (hoje - date.fromisoformat(velho)).days >= REFRESH_EXCLUIDOS:
                ant = None
            log.append(f"SND {tipo}: {len(sumiu)} codigos sairam dos registrados; excluidos {'rebaixados' if ant is None else 'reaproveitados'}")
        if ant is None:
            exc, fontes[chave] = baixa_snd(tipo, True)
        else:
            fontes[chave] = pf[chave]
            exc = ant.loc[ant.situacao.str.startswith("Exclu"), [c for c in le_snd_cols() if c in ant.columns]]
            exc = exc.rename(columns={"cnpj_emissor": "cnpj_snd"})
            exc["cnpj_snd"] = exc.cnpj_snd.where(ant.loc[exc.index, "cnpj_fonte"].eq("SND"), "")   # so o que veio do SND
            for c in ("percentual_indexador", "taxa_juros", "volume_emissao", "qtd_emitida", "qtd_mercado", "vn_emissao", "vn_atual"):
                exc[c] = pd.to_numeric(exc[c], errors="coerce")
            exc = exc[~exc.codigo.isin(reg.codigo)]
        partes.append(exc)
    reg = pd.concat([partes[0], partes[2]], ignore_index=True)
    exc = pd.concat([partes[1], partes[3]], ignore_index=True)
    snd = janela(pd.concat([reg, exc], ignore_index=True), hoje)

    # conflitos dentro do SND (codigo reutilizado com CNPJ diferente na janela)
    conflitos = []
    for cod, g in snd.groupby("codigo"):
        if g.cnpj_snd.nunique() > 1:
            conflitos.append({"codigo": cod, "tipo": "SND: mesmo codigo, CNPJs diferentes na janela",
                              "valores": " | ".join(f"{r.cnpj_snd} {r.emissor} ({r.situacao}, emissao {r.data_emissao})" for r in g.itertuples()),
                              "escolhido": ""})
    snd = snd.assign(_r=snd.situacao.str.startswith("Registrado")).sort_values(["codigo", "_r", "data_emissao"])
    snd = snd.drop_duplicates("codigo", keep="last").drop(columns="_r")
    for c in conflitos:
        c["escolhido"] = snd.loc[snd.codigo.eq(c["codigo"]), "cnpj_snd"].iat[0]
    snd["fonte_registro"] = "SND"

    # 2) CVM CDA (opcional): codigo <-> ISIN; codigos que o SND nao tem entram como fonte CDA
    cda, meses = le_cda(cda_zips)
    if meses:
        fontes["cvm_cda"] = {"url": "https://dados.cvm.gov.br/dados/FI/DOC/CDA/DADOS/", "meses": meses,
                             "pares_codigo_isin": int(len(cda)), "baixado_em": datetime.now().isoformat(timespec="seconds")}
    elif pman.get("fontes", {}).get("cvm_cda"):
        fontes["cvm_cda"] = pman["fontes"]["cvm_cda"]
    isin_cda = cda.sort_values("votos").drop_duplicates("codigo", keep="last").set_index("codigo")["isin"] if len(cda) else pd.Series(dtype=str)
    if prev is not None:      # pares de rodadas anteriores continuam valendo
        old = prev[prev.isin_cda.ne("")].set_index("codigo").isin_cda
        isin_cda = pd.concat([old[~old.index.isin(isin_cda.index)], isin_cda])
    for cod, g in cda.groupby("codigo"):
        if g["isin"].nunique() > 1:
            conflitos.append({"codigo": cod, "tipo": "CDA: mesmo codigo com ISINs diferentes entre fundos",
                              "valores": " | ".join(f"{r.isin} ({r.votos} linhas)" for r in g.itertuples()),
                              "escolhido": isin_cda.get(cod, "")})
    so_cda = sorted(set(isin_cda.index) - set(snd.codigo))
    extra = pd.DataFrame({"codigo": so_cda, "isin": [isin_cda[c] for c in so_cda]})
    if prev is not None and len(extra):   # dados ja resolvidos de rodadas anteriores
        extra = extra.merge(prev[prev.fonte_registro.eq("CVM CDA")][["codigo", "emissor"]], on="codigo", how="left")
    extra["fonte_registro"] = "CVM CDA"
    d = pd.concat([snd, extra], ignore_index=True)
    d["isin_cda"] = d.codigo.map(isin_cda).fillna("")
    d["isin"] = d["isin"].fillna("").where(d["isin"].fillna("").ne(""), d.isin_cda)
    for cod in d.loc[d.isin_cda.ne("") & d["isin"].ne("") & d.isin_cda.ne(d["isin"]) & d.fonte_registro.eq("SND"), "codigo"]:
        r = d[d.codigo.eq(cod)].iloc[0]
        conflitos.append({"codigo": cod, "tipo": "ISIN: SND x CVM CDA (em geral ISIN antigo, pre-incorporacao)", "valores": f"SND {r['isin']} | CDA {r.isin_cda}", "escolhido": r["isin"]})

    # 3) B3 base de ISINs: 2a fonte do CNPJ (baixa so se houver ISIN novo e o arquivo da B3 mudou)
    conhecido = {} if prev is None else prev.set_index("isin").cnpj_isin_b3[lambda s: s.ne("")].to_dict()
    pedidos = set(d["isin"][d["isin"].ne("")])
    faltam = pedidos - set(conhecido)
    isin_novo = faltam - (set() if prev is None else set(prev["isin"]))     # nunca procurado na B3
    nomes_b3 = {}
    try:
        geral = b3_id()
    except (requests.RequestException, ValueError, KeyError) as erro:
        geral = {"id": pman.get("fontes", {}).get("b3_isin", {}).get("id"), "erro": repr(erro)}
    if "erro" in geral:
        fontes["b3_isin"] = {**pman.get("fontes", {}).get("b3_isin", {}), "erro": geral["erro"]}
        log.append(f"B3 ISIN indisponivel: {geral['erro']}")
    elif isin_novo or (faltam and str(geral["id"]) != str(pman.get("fontes", {}).get("b3_isin", {}).get("id"))):
        try:
            m, fontes["b3_isin"], todos_dbs = baixa_isin(pedidos, geral)
            conhecido.update(m.cnpj_isin_b3.dropna()[lambda s: s.ne("")].to_dict())
            nomes_b3 = m.nome_b3.dropna().to_dict()
            fontes["b3_isin"]["isins_debenture_fora_do_universo"] = int(len(todos_dbs - pedidos))
        except (requests.RequestException, zipfile.BadZipFile) as erro:
            fontes["b3_isin"] = {**pman.get("fontes", {}).get("b3_isin", {}), "erro": repr(erro)}
            log.append(f"B3 ISIN indisponivel: {erro!r}")
    else:
        fontes["b3_isin"] = {**pman.get("fontes", {}).get("b3_isin", {}), "checado_em": datetime.now().isoformat(timespec="seconds"),
                             "id_atual": geral["id"]}
        log.append(f"B3 ISIN: {len(faltam)} ISINs sem CNPJ; arquivo {'inalterado' if faltam else 'nao precisou'}")
    d["cnpj_isin_b3"] = d["isin"].map(conhecido).fillna("")
    d["nome_b3"] = d["isin"].map(nomes_b3).fillna("")
    sem_nome = d.emissor.fillna("").eq("")
    d.loc[sem_nome, "emissor"] = d.loc[sem_nome, "isin"].map(nomes_b3).fillna("")

    # 4) CNPJ final + confianca
    snd_c, b3_c = d.cnpj_snd.fillna(""), d.cnpj_isin_b3
    mesma_raiz = snd_c.ne("") & b3_c.ne("") & snd_c.str[:8].eq(b3_c.str[:8])
    d["cnpj_emissor"] = snd_c.where(snd_c.ne(""), b3_c)
    d["cnpj_fonte"] = "SND"
    d.loc[snd_c.eq("") & b3_c.ne(""), "cnpj_fonte"] = "B3 ISIN" + d.fonte_registro.map({"CVM CDA": " (via ISIN da CDA)"}).fillna("")
    d.loc[d.cnpj_emissor.eq(""), "cnpj_fonte"] = ""
    d["cnpj_confianca"] = "media"
    d.loc[mesma_raiz, "cnpj_confianca"] = "alta"          # igual, ou matriz x filial da mesma empresa
    d.loc[snd_c.eq("") & b3_c.ne(""), "cnpj_confianca"] = "baixa"
    d.loc[d.cnpj_emissor.eq(""), "cnpj_confianca"] = "sem CNPJ"
    dif = snd_c.ne("") & b3_c.ne("") & ~mesma_raiz
    d.loc[dif, "cnpj_confianca"] = "conflito"
    for r in d[dif].itertuples():
        conflitos.append({"codigo": r.codigo, "tipo": "CNPJ: SND (devedor atual) x B3 ISIN (emissor original; em geral incorporacao/reorganizacao)", "valores": f"SND {r.cnpj_snd} {r.emissor} | B3 {r.cnpj_isin_b3} {r.nome_b3} ({r.isin})",
                          "escolhido": r.cnpj_snd})
    if (sc := set(c["codigo"] for c in conflitos if c["tipo"].startswith("SND"))):
        d.loc[d.codigo.isin(sc), "cnpj_confianca"] = "conflito"

    d["cnpj_raiz"] = d.cnpj_emissor.str[:8]
    d["cnpj_matriz"] = d.cnpj_raiz.map(matriz)

    # 5) setor (CVM cadastro, so pelo CNPJ)
    try:
        setor, fontes["cvm_cad_cia_aberta"] = baixa_setor(pman.get("fontes", {}).get("cvm_cad_cia_aberta", {}),
                                                          saida / "emissores_setor_cvm.csv.gz")
    except requests.RequestException as erro:
        arq_s = saida / "emissores_setor_cvm.csv.gz"
        setor = pd.read_csv(arq_s, dtype=str).fillna("") if arq_s.exists() else pd.DataFrame(columns=["cnpj", "setor"])
        fontes["cvm_cad_cia_aberta"] = {**pman.get("fontes", {}).get("cvm_cad_cia_aberta", {}), "erro": repr(erro)}
    d = aplica_setor(d, setor)
    arq_g = saida / "emissores_grupo_setor.csv.gz"          # opcional (build_emissores.py): setor do grupo, taxonomia do painel
    if arq_g.exists():
        g = pd.read_csv(arq_g, dtype=str, keep_default_na=False, encoding="utf-8", encoding_errors="replace")
        g = g[g.setor.ne("")].drop_duplicates("cnpj_emissor").set_index("cnpj_emissor")
        d["setor_grupo"] = d.cnpj_emissor.map(g.setor).fillna("")
        d["setor_grupo_fonte"] = d.cnpj_emissor.map(g.fonte_setor).fillna("").where(d.setor_grupo.ne(""), "")

    # 6) ANBIMA: ultima data em que o papel apareceu no arquivo diario
    ja = "" if prev is None else max(prev.anbima_ultima_data.max() or "", "")
    try:
        dia, cods, meta = baixa_anbima(hoje, ja)
    except requests.RequestException as erro:
        dia, cods, meta = None, set(), None
        log.append(f"ANBIMA indisponivel: {erro!r}")
    d["anbima_ultima_data"] = "" if prev is None else d.codigo.map(prev.set_index("codigo").anbima_ultima_data).fillna("")
    if dia:
        fontes["anbima_db"] = meta
        d.loc[d.codigo.isin(cods), "anbima_ultima_data"] = dia
    else:
        fontes["anbima_db"] = pman.get("fontes", {}).get("anbima_db", {})

    # 7) visto_em / alterado_em  (deteccao de emissoes novas e mudancas)
    for c in COLS:
        if c not in d:
            d[c] = ""
    d = d[COLS].copy()
    for c in d.columns:
        d[c] = d[c].map(lambda v: "" if pd.isna(v) else (f"{v:.15g}" if isinstance(v, float) else str(v)))
    hoje_s = hoje.isoformat()
    if prev is None:
        d["visto_em"], d["alterado_em"] = hoje_s, hoje_s
        novos, mudados = d.codigo.tolist(), []
    else:
        p = prev.set_index("codigo")
        d["visto_em"] = d.codigo.map(p.visto_em).fillna(hoje_s)
        chave = lambda x: x[NUCLEO].astype(str).agg("|".join, axis=1)
        antes = chave(p.reindex(d.codigo).fillna("")).to_numpy()
        agora = chave(d).to_numpy()
        mud = (antes != agora) & d.codigo.isin(p.index).to_numpy()
        d["alterado_em"] = d.codigo.map(p.alterado_em).fillna(hoje_s)
        d.loc[mud, "alterado_em"] = hoje_s
        novos, mudados = sorted(set(d.codigo) - set(p.index)), d.codigo[mud].tolist()
    d = d.sort_values("codigo").reset_index(drop=True)

    # 8) grava
    saida.mkdir(parents=True, exist_ok=True)
    with open(arq, "wb") as bruto, gzip.GzipFile(fileobj=bruto, mode="wb", mtime=0) as gz:   # mtime fixo: mesmo conteudo = mesmos bytes
        gz.write(d.to_csv(index=False).encode("utf-8"))
    conf = pd.DataFrame(conflitos, columns=["codigo", "tipo", "valores", "escolhido"])
    if not meses and prev is not None and (saida / "debentures_conflitos.csv").exists():    # CDA nao relida: mantem os conflitos dela
        velhos = pd.read_csv(saida / "debentures_conflitos.csv", dtype=str, keep_default_na=False)
        conf = pd.concat([conf, velhos[velhos.tipo.str.startswith("CDA:")]], ignore_index=True)
    conf = conf.sort_values(["tipo", "codigo"])
    conf.to_csv(saida / "debentures_conflitos.csv", index=False, encoding="utf-8")
    vol = pd.to_numeric(d.volume_emissao, errors="coerce")
    resumo = {
        "gerado_em": datetime.now().isoformat(timespec="seconds"), "janela_excluidos_desde": f"{hoje.year - JANELA_ANOS}-01-01",
        "linhas": int(len(d)), "registrados": int(d.situacao.str.startswith("Registrado").sum()),
        "excluidos_na_janela": int(d.situacao.str.startswith("Exclu").sum()), "so_cda": int(d.fonte_registro.eq("CVM CDA").sum()),
        "emissores_cnpj": int(d.cnpj_emissor[d.cnpj_emissor.ne("")].nunique()),
        "cnpj_confianca": d.cnpj_confianca.value_counts().to_dict(),
        "com_isin": int(d["isin"].ne("").sum()), "com_setor": int(d.setor.ne("").sum()),
        "volume_com_setor_pct": round(float(vol[d.setor.ne("")].sum() / vol.sum() * 100), 1) if vol.sum() else None,
        "volume_com_setor_ou_grupo_pct": round(float(vol[d.setor.ne("") | d.setor_grupo.ne("")].sum() / vol.sum() * 100), 1) if vol.sum() else None,
        "conflitos": conf.tipo.value_counts().to_dict(), "novos_nesta_rodada": len(novos) if prev is not None else None,
        "alterados_nesta_rodada": len(mudados), "novos_exemplo": novos[:30] if prev is not None else [], "log": log,
    }
    man = {"versao": 1, "arquivo": arq.name, "colunas": COLS, "fontes": fontes, "resumo": resumo}
    man_arq.write_text(json.dumps(man, ensure_ascii=False, indent=1), encoding="utf-8")
    return d, conf, man


def le_snd_cols():
    return ["codigo", "isin", "emissor", "cnpj_emissor", "indexador", "percentual_indexador", "taxa_juros", "remuneracao",
            "data_emissao", "vencimento", "vencimento_atual", "volume_emissao", "qtd_emitida", "qtd_mercado", "vn_emissao",
            "vn_atual", "incentivada", "garantia", "emissao", "serie", "registro_cvm", "situacao", "data_saida", "motivo_saida",
            "tipo_oferta"]


def carrega(pasta=AQUI):
    """Leitura rapida para os paineis: DataFrame de str, indexado por codigo."""
    return pd.read_csv(Path(pasta) / "debentures.csv.gz", dtype=str, keep_default_na=False).set_index("codigo")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--full", action="store_true")
    ap.add_argument("--cda", nargs="*", default=[])
    ap.add_argument("--saida", default=str(AQUI))
    a = ap.parse_args()
    d, conf, man = build(Path(a.saida), a.full, a.cda)
    print(json.dumps(man["resumo"], ensure_ascii=False, indent=1))
