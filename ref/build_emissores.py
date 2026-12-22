"""Referencia publica dos emissores de debentures: alavancagem (CVM DFP/ITR), grupo economico e setor.

    python ref/build_emissores.py            # incremental (so reprocessa empresas com DFP/ITR novo ou nova versao)
    python ref/build_emissores.py --forcar   # recalcula tudo

Saidas (nesta pasta):  emissores_financeiros.csv.gz   1 linha por CNPJ emissor x periodo (ultimos 8 trimestres)
                       emissores_grupo_setor.csv.gz   1 linha por CNPJ emissor: controlador, grupo, setor (fonte + confianca)
                       emissores_manifest.json        arquivos/versoes usados, cobertura, assinaturas por empresa
Cache (fora do repo):  %LOCALAPPDATA%/cvm_cache/emissores  (ou variavel EMISSORES_CACHE)
Fontes: CVM dados abertos (CIA_ABERTA DFP/ITR/FRE/FCA/CAD) e SND (debentures.com.br, caracteristicas). Regras em REGRAS_emissores.md.
"""
import hashlib, io, json, os, re, sys, time, unicodedata, warnings, zipfile
from datetime import date, datetime
from pathlib import Path
import numpy as np
import pandas as pd
import requests
warnings.filterwarnings("ignore", message="This pattern is interpreted as a regular expression")

REGRAS = 5                                  # muda = recalcula tudo (regra de conta, LTM ou mapeamento mudou)
REF = Path(__file__).resolve().parent
CACHE = Path(os.environ.get("EMISSORES_CACHE", Path(os.environ.get("LOCALAPPDATA", Path.home())) / "cvm_cache" / "emissores"))
CVM = "https://dados.cvm.gov.br/dados/CIA_ABERTA/"
PASTAS = {"dfp": "DOC/DFP/DADOS/", "itr": "DOC/ITR/DADOS/", "fre": "DOC/FRE/DADOS/", "fca": "DOC/FCA/DADOS/", "cad": "CAD/DADOS/"}
SND = ("https://www.debentures.com.br/exploreosnd/consultaadados/emissoesdedebentures/"
       "caracteristicas_e.asp?tip_deb=publicas&ativo=&op_exc=False")
UA = {"User-Agent": "paineis-credito/ref (dados publicos)"}
CSV = dict(sep=";", encoding="latin-1", dtype=str)
STMTS = ["BPA", "BPP", "DRE", "DFC_MI", "DFC_MD", "DVA"]
N_TRI = 8
HOJE = date.today()
ANOS_ITR = range(HOJE.year - 2, HOJE.year + 1)
ANOS_DFP = range(HOJE.year - 3, HOJE.year + 1)
D1 = pd.Timedelta(days=1)

raiz = lambda s: re.sub(r"\D", "", str(s)).zfill(14)[:8] if re.sub(r"\D", "", str(s)).strip("0") else ""   # CNPJ zerado (estrangeiro) = vazio
cnpj14 = lambda s: re.sub(r"\D", "", str(s)).zfill(14)
norm = lambda s: " ".join(unicodedata.normalize("NFKD", str(s)).encode("ascii", "ignore").decode().upper().split())
log = lambda *a: print(datetime.now().strftime("%H:%M:%S"), *a, flush=True)


# ============================== downloads (sequenciais, educados) ==============================
def get(url, **kw):
    for tentativa in range(3):
        try:
            r = requests.get(url, headers=UA, timeout=(15, 300), **kw); r.raise_for_status(); return r
        except requests.RequestException as e:
            if tentativa == 2: raise
            log("  nova tentativa:", url, type(e).__name__); time.sleep(5 * (tentativa + 1))

def listagem(pasta):
    """{arquivo: 'dd-Mon-aaaa hh:mm tamanho'} da pagina de indice da CVM (carimbo usado para decidir se baixa de novo)"""
    html = get(CVM + PASTAS[pasta]).text
    return {n: f"{d} {s}" for n, d, s in re.findall(r'href="([^"/]+\.(?:zip|csv))">[^<]*</a>\s+(\S+ \S+)\s+(\S+)', html)}

def baixa(pasta, nome, carimbo, man):
    p = CACHE / nome
    if p.exists() and man.get("arquivos", {}).get(nome) == carimbo: return p, False
    log("  baixando", nome, carimbo)
    tmp = p.with_suffix(p.suffix + ".part")
    with get(CVM + PASTAS[pasta] + nome, stream=True) as r, open(tmp, "wb") as f:
        for b in r.iter_content(1 << 20): f.write(b)
    if nome.endswith(".zip"): zipfile.ZipFile(tmp).testzip()
    tmp.replace(p); man.setdefault("arquivos", {})[nome] = carimbo
    time.sleep(1)
    return p, True


# ============================== SND: universo de emissores ==============================
def snd():
    """Cadastro SND (debentures ativas): codigo, emissor, CNPJ, volume em mercado (qtd em mercado x VN atual). 1x por dia."""
    f = CACHE / f"snd_caracteristicas_{HOJE}.txt"
    if not f.exists():
        log("baixando SND (caracteristicas, ativas)")
        f.write_bytes(get(SND).content)
        for v in CACHE.glob("snd_caracteristicas_*.txt"):
            if v != f: v.unlink()
    t = f.read_bytes().decode("latin1").splitlines()
    i = next(j for j, l in enumerate(t) if l.startswith("Codigo do Ativo"))
    a = pd.read_csv(io.StringIO("\n".join(t[i:])), sep="\t", dtype=str, quoting=3)
    a.columns = a.columns.str.strip(); a = a.apply(lambda s: s.str.strip())
    num = lambda c: pd.to_numeric(a[c].str.replace(",", "."), errors="coerce")
    s = pd.DataFrame({"codigo": a["Codigo do Ativo"], "empresa": a.Empresa, "cnpj": a.CNPJ.map(cnpj14),
                      "situacao": a.Situacao, "volume": num("Quantidade em Mercado") * num("Valor Nominal Atual")})
    s = s[s.cnpj.str.strip("0").ne("")]
    extra = REF / "debentures.csv.gz"                      # lista de debentures do repo, se existir: so acrescenta CNPJs
    if extra.exists():
        try:
            d = pd.read_csv(extra, dtype=str)
            c = next(c for c in d.columns if "cnpj" in c.lower())
            e = next((c for c in d.columns if c.lower() in ("empresa", "emissor", "nome_emissor")), None)
            if "situacao" in d: d = d[~d.situacao.fillna("").str.upper().str.startswith("EXCLU")]   # vencidas/resgatadas fora
            novos = d[~d[c].map(cnpj14).isin(s.cnpj)]
            s = pd.concat([s, pd.DataFrame({"codigo": novos.get("codigo", ""), "cnpj": novos[c].map(cnpj14),
                                            "empresa": novos[e] if e else "", "volume": np.nan})])
        except (StopIteration, ValueError) as err:
            log("aviso: debentures.csv.gz sem coluna de CNPJ utilizavel:", err)
    return s[s.cnpj.str.strip("0").ne("")]   # CNPJ vazio/zerado nunca vira raiz 00000000 (Banco do Brasil)


# ============================== CVM: indice de documentos e linhas ==============================
def le_zip(p, membro):
    z = zipfile.ZipFile(p)
    return pd.read_csv(z.open(membro), **CSV) if membro in z.namelist() else None

def indice(zips):
    out = []
    for (typ, y), p in zips.items():
        d = le_zip(p, f"{typ}_cia_aberta_{y}.csv")
        if d is None: continue
        d["root"] = d.CNPJ_CIA.map(raiz); d["typ"] = typ
        out.append(d[["root", "CNPJ_CIA", "DENOM_CIA", "typ", "DT_REFER", "VERSAO", "DT_RECEB", "CD_CVM"]])
    I = pd.concat(out)
    I["ref"] = pd.to_datetime(I.DT_REFER); I["versao"] = I.VERSAO.astype(int)
    return I.sort_values(["root", "typ", "ref", "versao"])

def assinaturas(I):
    I = I.drop_duplicates(["root", "typ", "ref"], keep="last")
    k = I.typ + "|" + I.DT_REFER + "|" + I.VERSAO
    return k.groupby(I.root).agg(lambda x: hashlib.sha1("\n".join(sorted(x)).encode()).hexdigest()[:16]).to_dict()

def linhas(zips, roots):
    out = []
    for (typ, y), p in zips.items():
        z = zipfile.ZipFile(p)
        for st in STMTS:
            for b in ("con", "ind"):
                n = f"{typ}_cia_aberta_{st}_{b}_{y}.csv"
                if n not in z.namelist(): continue
                for c in pd.read_csv(z.open(n), chunksize=400_000, **CSV):
                    c["root"] = c.CNPJ_CIA.map(raiz)
                    c = c[c.root.isin(roots) & (c.CD_CONTA.str.count(r"\.") <= (4 if st in ("BPA", "BPP") else 3))]
                    if len(c): out.append(c.assign(typ=typ, stmt=st, con=b == "con"))
    if not out: return pd.DataFrame()
    L = pd.concat(out, ignore_index=True)
    L["v"] = pd.to_numeric(L.VL_CONTA) * L.ESCALA_MOEDA.map({"MIL": 1e3, "UNIDADE": 1.0})
    for c, n in (("DT_REFER", "ref"), ("DT_INI_EXERC", "ini"), ("DT_FIM_EXERC", "fim")): L[n] = pd.to_datetime(L[c])
    L["ult"] = L.ORDEM_EXERC.map(norm).str.startswith("ULT")
    L["versao"] = L.VERSAO.astype(int)
    L["d"] = L.DS_CONTA.map(lambda x: norm(x).lower())
    L = L.rename(columns={"CD_CONTA": "cd"})
    L = L[L.versao == L.groupby(["root", "typ", "ref"]).versao.transform("max")]       # so a ultima versao
    return L[["root", "typ", "ref", "versao", "con", "stmt", "ult", "ini", "fim", "cd", "d", "v", "ESCALA_MOEDA"]]


# ============================== contas (mesmas regras do estudo cinco-grupos, validadas) ==============================
K = ["root", "typ", "ref", "versao", "con"]
LEASE_RX = r"arrend|leasing|direito de uso"
LEASE_NAO = r"litigio|concess|letras de|adiantament|receb"
DEBT_RX = r"emprest|financiam|debent|notas? promis|notas? comerc|\bcri\b|\bbonds?\b"
DEBT_NAO = (r"seguri|seguradi|cofins|refinanc|impost|incentiv|tribut|compulsori|valor justo|hedge|derivativ|participativ|recursos de deb|recuros|"
            r"fornece|fornecimento|mantidos para venda|adiantament|relac|ligadas|acionista|controlad|mutuo|subven|compra de ativos|credores por")
INV_RX = r"titulos (e|de) valores|aplicac\w+ financeira|investimentos de curto"
INV_NAO = r"restrit|vinculad|retid|reserva|garantia|derivativ|irrf|relacionad|convenio"
DA_RX = r"deprec|amortiz|exaust|deple"
DA_NAO = (r"custos? (de |da |do |com |das |dos )?(capta|transa|emiss|empr|deb|finan|obten|editor)|capta|transac|emprest|financiament|debent|encargo|juros|divida|"
          r"antecipad|receita|premio|estoque|comiss|subven|swap|hedge|insufic|superven|diferid|ativo financeiro|contas a receber|indeniza|custo editorial|pagamento")

def sem_pai(x, chave):
    """remove a linha cujo pai (conta acima) tambem casou: nao soma duas vezes"""
    if x.empty: return x
    key = x[chave].astype(str).agg("|".join, axis=1) + "|"
    s = set(key + x.cd)
    par = [any(k + ".".join(p[:i]) in s for i in range(2, len(p))) for k, p in zip(key, x.cd.str.split("."))]
    return x[~np.array(par, dtype=bool)]

def balanco(L):
    B0 = L[L.ult & L.stmt.isin(["BPA", "BPP"])]
    acc = lambda st, cd: B0[(B0.stmt == st) & (B0.cd == cd)].groupby(K).v.first()
    lab = lambda st, cd: B0[(B0.stmt == st) & (B0.cd == cd)].groupby(K).d.first()
    B = pd.DataFrame({"ativo_total": acc("BPA", "1"), "c1": acc("BPA", "1.01.01"), "c2": acc("BPA", "1.01.02"), "pl": acc("BPP", "2.03"),
                      "ds": acc("BPP", "2.01.04"), "dl": acc("BPP", "2.02.01"), "ls": acc("BPP", "2.01.04.03"), "ll": acc("BPP", "2.02.01.03"),
                      "lab_emp": lab("BPP", "2.01.04"), "lab_pl": lab("BPP", "2.03")})
    B["plano_padrao"] = B.lab_emp.eq("emprestimos e financiamentos") & B.lab_pl.fillna("").str.startswith("patrimonio liquido")
    has = lambda p: B0.d.str.contains(p, regex=True)
    outro = (B0.stmt == "BPP") & B0.cd.str.match(r"2\.0[12]\.") & ~B0.cd.str.match(r"2\.01\.0[47]|2\.02\.(01|05|06)")
    LEASE = has(LEASE_RX) & ~has(LEASE_NAO)
    DEBT = has(DEBT_RX) & ~LEASE & ~has(DEBT_NAO)
    INV = (B0.stmt == "BPA") & B0.cd.str.match(r"1\.01\.0[378]") & has(INV_RX) & ~has(INV_NAO)
    cs = B0.cd.str.startswith("2.01")
    g = lambda m: sem_pai(B0[m & (B0.v != 0)], K).groupby(K).v.sum()
    X = pd.DataFrame({"lo_s": g(outro & LEASE & cs), "lo_l": g(outro & LEASE & ~cs), "do_s": g(outro & DEBT & cs),
                      "do_l": g(outro & DEBT & ~cs), "inv": g(INV)}).reindex(B.index).fillna(0)
    B["caixa"] = B.c1.fillna(0) + B.c2.fillna(0) + X.inv
    B["arrendamentos"] = B.ls.fillna(0) + B.ll.fillna(0) + X.lo_s + X.lo_l
    B["divida_cp"] = (B.ds.fillna(0) + X.do_s + X.lo_s).clip(lower=0)
    B["divida_lp"] = (B.dl.fillna(0) + X.do_l + X.lo_l).clip(lower=0)
    B["divida_fora_conta_emprestimos"] = X.do_s + X.do_l + X.lo_s + X.lo_l
    B = B[B.ativo_total > 0]
    w = B.ativo_total.unstack("con")                         # "consolidado" vazio entregue ao lado do individual real
    if True in w and False in w:
        w = w[w[True] < .01 * w[False]].index
        B = B.drop(index=[(*i, True) for i in w], errors="ignore")
    return B.drop(columns=["lab_emp", "lab_pl", "c1", "c2", "ds", "dl", "ls", "ll"])

def fluxos(X):
    """1 linha por documento: periodo mais longo da coluna (acumulado no ano no ITR; ano cheio no DFP)"""
    if X.empty: return pd.DataFrame()
    F = X.copy(); F["grp"] = F.stmt.str[:3]
    F = F[F.ini == F.groupby(K + ["grp"]).ini.transform("min")]
    fh = lambda p: F.d.str.contains(p, regex=True)
    A = lambda st, cd: F[(F.grp == st) & (F.cd == cd)].groupby(K).v.first()
    DA = (F.stmt == "DFC_MI") & F.cd.str.startswith("6.01") & (F.v != 0) & fh(DA_RX) & ~fh(DA_NAO)
    ini = lambda g_: F[F.grp == g_].groupby(K).ini.first()
    Q = pd.DataFrame({"ini_dre": ini("DRE"), "ini_dfc": ini("DFC"), "ini_dva": ini("DVA"),
                      "receita": A("DRE", "3.01"), "ebit": A("DRE", "3.05"), "lucro": A("DRE", "3.11"),
                      "desp_fin": -A("DRE", "3.06.02"), "descont": A("DRE", "3.10").fillna(0), "equiv": A("DRE", "3.04.06").fillna(0),
                      "da_dfc": sem_pai(F[DA], K).groupby(K).v.sum(), "da_dva": A("DVA", "7.04.01").abs()})
    Q.loc[~(Q.da_dfc > 0), "da_dfc"] = np.nan
    Q.loc[~(Q.da_dva > 0), "da_dva"] = np.nan
    return Q

FL = {"dre": ["receita", "ebit", "lucro", "desp_fin", "descont", "equiv"], "dfc": ["da_dfc"], "dva": ["da_dva"]}

def ltm_doc(x, docs, comp):
    """LTM = acumulado do ano + ultimo DFP - mesmo acumulado do ano anterior (ITR do ano anterior; se faltar, coluna comparativa do proprio ITR)"""
    o, metodo, aviso = {}, "ano cheio (DFP)", ""
    for st, cols in FL.items():
        i = x[f"ini_{st}"]
        o.update(dict.fromkeys(cols, np.nan))
        if pd.isna(i): continue
        n = (x["ref"] - i).days
        if 350 <= n <= 380: o.update({c: x[c] for c in cols}); continue
        fy = next((d for d in docs if d["typ"] == "dfp" and abs((d["ref"] - (i - D1)).days) <= 5), None)
        if fy is None or pd.isna(fy[f"ini_{st}"]) or not 350 <= (fy["ref"] - fy[f"ini_{st}"]).days <= 380:
            if st == "dre": metodo = "sem DFP anterior"
            continue
        alvo = x["ref"] - pd.DateOffset(years=1)
        py = next((d for d in docs if d["typ"] == "itr" and abs((d["ref"] - alvo).days) <= 5
                   and pd.notna(d[f"ini_{st}"]) and abs((d[f"ini_{st}"] - (i - pd.DateOffset(years=1))).days) <= 5), None)
        if py is not None:
            prev = {c: py[c] for c in cols}
            if st == "dre": metodo = "YTD + DFP - YTD ano anterior (ITR)"
            if st == "dre" and comp is not None and pd.notna(comp.get("receita")) and pd.notna(py["receita"]) and \
                    abs(comp["receita"] - py["receita"]) > .1 * max(abs(comp["receita"]), abs(py["receita"]), 1):
                aviso = "ano anterior reapresentado >10% (receita); LTM usa a coluna comparativa"
                prev = {c: comp.get(c, np.nan) for c in cols}
        elif comp is not None and pd.notna(comp.get(f"ini_{st}")):
            prev = {c: comp.get(c, np.nan) for c in cols}
            if st == "dre": metodo = "YTD + DFP - coluna comparativa do ITR"
        else:
            if st == "dre": metodo = "sem ITR do ano anterior"
            continue
        o.update({c: x[c] + fy[c] - prev[c] for c in cols})
    a, b = o.pop("da_dfc"), o.pop("da_dva")
    if abs(o.get("descont") or 0) > .005 * abs(o.get("receita") or np.nan) and 0 < b < a / 1.2: a = np.nan   # operacao descontinuada
    o["da"], o["fonte_da"] = (a, "DFC") if a > 0 and not b > 1.2 * a else (b, "DVA 7.04.01") if b > 0 else (np.nan, "")
    o["ebitda"] = o["ebit"] + o["da"]                         # ICVM 527: inclui equivalencia patrimonial (3.04.06)
    o["ebitda_ex_equiv"] = o["ebitda"] - o["equiv"]
    o.pop("descont", None)
    return o, metodo, aviso

def calcula(L, I):
    B = balanco(L)
    U = L[L.ult & L.stmt.isin(["DRE", "DFC_MI", "DFC_MD", "DVA"]) & (L.fim == L.ref)]
    Q = fluxos(U)
    P = L[~L.ult & (L.typ == "itr") & L.stmt.isin(["DRE", "DFC_MI", "DFC_MD", "DVA"])]
    P = P[(P.fim.dt.year == P.ref.dt.year - 1) & (P.fim.dt.month == P.ref.dt.month)]
    QP = fluxos(P)
    T = B.join(Q, how="left").reset_index()
    T = T[~((T.typ == "itr") & T.set_index(["root", "ref"]).index.isin(T[T.typ == "dfp"].set_index(["root", "ref"]).index))]
    comp = {k: v for k, v in QP.to_dict("index").items()} if len(QP) else {}
    rec = I.drop_duplicates(["root", "typ", "ref"], keep="last").set_index(["root", "typ", "ref"]).DT_RECEB
    rows = []
    for (root, con), g in T.groupby(["root", "con"]):
        docs = g.sort_values("ref").to_dict("records")
        for x in docs:
            c = comp.get((x["root"], x["typ"], x["ref"], x["versao"], x["con"]))
            f, metodo, aviso = ltm_doc(x, docs, c)
            rows.append({**{k: x[k] for k in ["root", "typ", "ref", "versao", "con", "plano_padrao", "ativo_total", "pl", "caixa",
                                              "arrendamentos", "divida_cp", "divida_lp", "divida_fora_conta_emprestimos"]},
                         **f, "metodo_ltm": metodo, "aviso_ltm": aviso, "entrega": rec.get((x["root"], x["typ"], x["ref"]), "")})
    R = pd.DataFrame(rows)
    if R.empty: return R
    # consolidado se entregue naquele documento; senao individual (sinalizado)
    tem_con = set(map(tuple, R[R.con][["root", "typ", "ref"]].values))
    R = R[R.con | ~R[["root", "typ", "ref"]].apply(tuple, axis=1).isin(tem_con)]
    # escala: documento 1000x longe dos vizinhos (MIL/UNIDADE trocado na entrega) -> corrigido e sinalizado
    R = R.sort_values(["root", "ref"]).reset_index(drop=True); R["fator_escala"] = 1.0
    for root, g in R.groupby("root"):
        if len(g) < 3: continue
        lg = np.log10(g.ativo_total)
        for i in g.index:
            z = lg[i] - np.median(lg.drop(i))
            if 2.7 < abs(z) < 3.3: R.loc[i, "fator_escala"] = 1e-3 if z > 0 else 1e3
    money = ["ativo_total", "pl", "caixa", "arrendamentos", "divida_cp", "divida_lp", "divida_fora_conta_emprestimos",
             "receita", "ebit", "lucro", "desp_fin", "da", "ebitda", "equiv", "ebitda_ex_equiv"]
    R[money] = R[money].mul(R.fator_escala, axis=0)
    return R


# ============================== controlador, grupo e setor ==============================
SETOR_CVM = {  # SETOR_ATIV da CVM (sem o prefixo "Emp. Adm. Part. -", normalizado) -> setor do painel
    "ENERGIA ELETRICA": "Energia", "PETROLEO E GAS": "Energia", "SANEAMENTO, SERV. AGUA E GAS": "Saneamento",
    "SECURITIZACAO DE RECEBIVEIS": "Estruturados", "CREDITO IMOBILIARIO": "Estruturados", "FACTORING": "Estruturados",
    "BANCOS": "Instituições Financeiras", "ARRENDAMENTO MERCANTIL": "Instituições Financeiras", "INTERMEDIACAO FINANCEIRA": "Instituições Financeiras",
    "SEGURADORAS E CORRETORAS": "Instituições Financeiras", "BOLSAS DE VALORES/MERCADORIAS E FUTUROS": "Instituições Financeiras",
    "TELECOMUNICACOES": "Telecom", "COMUNICACAO E INFORMATICA": "Serviços", "SERVICOS MEDICOS": "Saúde", "FARMACEUTICO E HIGIENE": "Saúde",
    "EDUCACAO": "Educação", "CONSTRUCAO CIVIL, MAT. CONSTR. E DECORACAO": "Real Estate", "CONST. CIVIL, MAT. CONST. E DECORACAO": "Real Estate",
    "AGRICULTURA (ACUCAR, ALCOOL E CANA)": "Agronegócio", "ALIMENTOS": "Agronegócio", "PESCA": "Agronegócio", "REFLORESTAMENTO": "Agronegócio",
    "METALURGIA E SIDERURGIA": "M&M", "EXTRACAO MINERAL": "M&M", "PAPEL E CELULOSE": "M&M", "PETROQUIMICOS E BORRACHA": "M&M",
    "COMERCIO (ATACADO E VAREJO)": "Varejo", "TEXTIL E VESTUARIO": "Varejo", "BEBIDAS E FUMO": "Varejo", "HOSPEDAGEM E TURISMO": "Varejo",
    "BRINQUEDOS E LAZER": "Varejo", "COMERCIO EXTERIOR": "Varejo", "SERVICOS TRANSPORTE E LOGISTICA": "Transporte",
    "MAQUINAS, EQUIPAMENTOS, VEICULOS E PECAS": "Indústrias", "MAQS., EQUIP., VEIC. E PECAS": "Indústrias", "EMBALAGENS": "Indústrias",
    "OUTRAS ATIVIDADES INDUSTRIAIS": "Indústrias", "GRAFICAS E EDITORAS": "Indústrias", "SERVICOS DIVERSOS": "Serviços", "SERVICOS EM GERAL": "Serviços",
}
INFRA_NOME = r"RODOVI|CONCESS|AUTOPISTA|AEROPORT|PORTO|PORTUAR|TERMINA|\bVIA\b|\bVIAS\b|ECOVIA|ARTERIS|METRO|\bVLT\b|MOBILIDADE"

def setor_cvm(sc, nome):
    """(setor, holding?) a partir do SETOR_ATIV; ajustes por nome: concessao de transporte -> Infraestrutura, gas canalizado -> Energia"""
    t = norm(sc) if isinstance(sc, str) else ""
    hold = t.startswith("EMP. ADM. PART")
    t = re.sub(r"^EMP\. ADM\. PART\.\s*-\s*", "", t)
    s = SETOR_CVM.get(t, "")
    n = norm(nome)
    if s == "Transporte" and re.search(INFRA_NOME, n): s = "Infraestrutura"
    if s == "Saneamento" and re.search(r"\bGAS\b|COMGAS|GASMIG|SULGAS|BAHIAGAS|NATURGY|POTIGAS|GASBRASILIANO", n): s = "Energia"
    return s, hold

SETOR_NOME = [  # palavras do nome do emissor -> setor (confianca baixa). Ordem importa: o mais especifico primeiro
    (r"SECURITIZ|CREDITOS FINANCEIROS|\bFIDC\b", "Estruturados"),
    (r"\bBANCO\b|\bBCO\b|LEASING|ARRENDAMENTO MERCANTIL|FINANCEIRA|CREDITO,? FINANCIAMENTO|CAPITALIZACAO|SEGURO|PAGAMENTOS?\b|CARTOES", "Instituições Financeiras"),
    (r"SANEAMENTO|\bAGUAS?\b|ESGOTO|AMBIENTAL|SABESP|COPASA|SANEPAR|AEGEA|\bIGUA\b|SANEAGO|CORSAN|CASAN|EMBASA", "Saneamento"),
    (r"ENERGI|ELETRIC|ELETRO|TRANSMISS|GERAC|GERADORA|EOLIC|\bSOLAR|\bUFV\b|\bPCH\b|\bUHE\b|\bUTE\b|HIDREL|TERMEL|POWER|WIND|PETROL|\bGAS\b|COMBUST|\bOLEO|BIOGAS|RENOVAV", "Energia"),
    (r"RODOVI|CONCESSION|AUTOPISTA|\bVIA\b|\bVIAS\b|ECOVIA|ARTERIS|PORTO|PORTUAR|TERMINA|AEROPORT|FERROV|METRO|MOBILIDADE|INFRAESTRUTURA|\bVLT\b", "Infraestrutura"),
    (r"TELECOM|TELEFON|FIBRA|INTERNET|TORRES|TOWERS|DATA ?CENTER|\bTELE\b|CONECTIVIDADE|BANDA LARGA", "Telecom"),
    (r"HOSPITA|SAUDE|MEDIC|FARMA|DROGA|DIAGNOS|LABORAT|ODONTO|CLINICA|ONCOLOG", "Saúde"),
    (r"EDUCAC|ENSINO|UNIVERSID|FACULDADE|ESCOLA|EDUCACIONAL", "Educação"),
    (r"IMOBILI|INCORPORA|SHOPPING|CONSTRUTORA|URBANISMO|LOTEAMENTO|PROPERTIES|REALTY|EMPREENDIMENTOS", "Real Estate"),
    (r"AGRO|AGRICOL|USINA|ACUCAR|ALCOOL|BIOENERG|SEMENTE|GRAOS|CEREAL|PECUAR|FRIGORIF|ALIMENTOS|CARNES|ETANOL", "Agronegócio"),
    (r"MINERA|MINERIO|SIDERUR|METALUR|\bACO\b|MINING|CIMENTO|PAPEL|CELULOSE|QUIMIC|PETROQ|FERTILIZ", "M&M"),
    (r"LOCAC|LOCADORA|RENT ?A ?CAR|LOGISTIC|TRANSPORT|LINHAS AEREAS|NAVEGAC|FROTA|CAMINH|ARMAZEN", "Transporte"),
    (r"COMERCIO|VAREJ|LOJAS|MAGAZINE|SUPERMERC|ATACAD|RESTAURANT|CALCAD|MODA|CONSUMO|COSMETIC|ACADEMIA|HOTEL|BEBIDAS", "Varejo"),
    (r"INDUSTRIA|FABRICA|MAQUINAS|EQUIPAMENT|AUTOPECAS|MANUFAT|TEXTIL|PLAST|EMBALAG|METAL", "Indústrias"),
    (r"SERVICOS|TECNOLOGIA|SOFTWARE|SISTEMAS|CONSULTORIA|SEGURANCA|MARKETING|DIGITAL", "Serviços"),
]
GENERICO = set("S A SA S/A LTDA SPE CIA COMPANHIA HOLDING HOLDINGS PARTICIPACOES PARTICIPACAO EMPREENDIMENTOS E DE DO DA DOS DAS BRASIL BRASILEIRA "
               "BR ENERGIA GERACAO TRANSMISSORA TRANSMISSAO ENERGETICA ELETRICA RENOVAVEL RENOVAVEIS SERVICOS INVESTIMENTOS NORTE SUL LESTE OESTE "
               "NORDESTE CENTRO GRUPO NOVA NOVO SAO SANTA SANTO CONCESSIONARIA RODOVIA RODOVIAS SOLAR EOLICA COMERCIO INDUSTRIA AGUAS AMBIENTAL "
               "SANEAMENTO LOGISTICA TERMINAL PORTO I II III IV V VI VII VIII IX X 1 2 3 4 5 6 7 8 9 10 11 12".split())

def setor_por(regras, texto):
    t = norm(texto)
    return next((s for rx, s in regras if re.search(rx, t)), "")

def nome_grupo(nome):
    t = re.sub(r"[^A-Z0-9 ]", " ", norm(nome)).split()
    t = [w for w in t if w not in GENERICO and len(w) > 2]
    return t[0] if t else ""

def fre_tabelas(zips_fre):
    P, H = [], []
    for y, p in sorted(zips_fre.items()):
        a = le_zip(p, f"fre_cia_aberta_participacao_sociedade_{y}.csv")
        b = le_zip(p, f"fre_cia_aberta_posicao_acionaria_{y}.csv")
        if a is not None: P.append(a.assign(ano=y))
        if b is not None: H.append(b.assign(ano=y))
    P, H = pd.concat(P), pd.concat(H)
    for d in (P, H):
        d["root_cia"] = d.CNPJ_Companhia.map(raiz); d["dt"] = pd.to_datetime(d.Data_Referencia, errors="coerce"); d["ver"] = d.Versao.astype(int)
    # so o FRE mais recente de cada companhia
    P = P[P.dt == P.groupby("root_cia").dt.transform("max")]; P = P[P.ver == P.groupby("root_cia").ver.transform("max")]
    H = H[H.dt == H.groupby("root_cia").dt.transform("max")]; H = H[H.ver == H.groupby("root_cia").ver.transform("max")]
    P["root_sub"] = P.CNPJ.map(raiz); P["pct"] = pd.to_numeric(P.Participacao_Emissor, errors="coerce")
    H = H[H.ID_Acionista_Relacionado.isna() & H.Acionista_Relacionado.isna()]     # so acionistas diretos (as outras linhas abrem a cadeia acima)
    H["root_ac"] = H.CPF_CNPJ_Acionista.map(raiz)
    H["pct"] = pd.to_numeric(H.Percentual_Total_Acoes_Circulacao, errors="coerce")
    H["pct_on"] = pd.to_numeric(H.Percentual_Acao_Ordinaria_Circulacao, errors="coerce")
    return P, H[(H.Tipo_Pessoa_Acionista == "PJ") & H.root_ac.ne("")]

def grupos(emis, fin_roots, cad, listadas, P, H, curado, tick):
    """controlador com demonstracoes publicas e grupo economico (controlador listado mais alto) por raiz de CNPJ"""
    nome_cad = cad.drop_duplicates("root").set_index("root").DENOM_SOCIAL.to_dict()
    setor_cad = cad.drop_duplicates("root").set_index("root").SETOR_ATIV.to_dict()
    subs = P[P.pct >= 50].sort_values("pct", ascending=False)
    pai_fre = {}                                                       # sub -> (pai, pct) preferindo pai que entrega DFP/ITR e listado
    for sub, g in subs.groupby("root_sub"):
        g = g.assign(f=g.root_cia.isin(fin_roots), l=g.root_cia.isin(listadas)).sort_values(["pct", "f", "l"], ascending=False)
        pai_fre[sub] = (g.root_cia.iloc[0], g.pct.iloc[0], g.Nome_Companhia.iloc[0])
    ctrl = H[(H.Acionista_Controlador == "S") & ((H.pct_on > 50) | (H.pct > 50))].sort_values("pct_on", ascending=False).drop_duplicates("root_cia")
    ctrl = ctrl.set_index("root_cia")[["root_ac", "pct_on", "Acionista"]].to_dict("index")

    def sobe(r, limite=6):
        """sobe pelos controladores registrados (>50% ON) enquanto o controlador for listado; devolve o mais alto listado"""
        top, vistos = (r if r in listadas else ""), {r}
        for _ in range(limite):
            c = ctrl.get(r)
            if not c or c["root_ac"] in vistos: break
            r = c["root_ac"]; vistos.add(r)
            if r in listadas: top = r
        return top

    out = []
    for e in emis.itertuples():
        r = e.root; nome = e.empresa
        o = dict(cnpj_emissor=e.cnpj, raiz=r, emissor=nome, cvm_registrada=r in nome_cad, demonstracoes_proprias=r in fin_roots,
                 cnpj_demonstracoes="", nome_demonstracoes="", usa_demonstracoes_controlador=False, relacao="", participacao_pct=np.nan,
                 fonte_controlador="", grupo_economico="", raiz_grupo="", fonte_grupo="", confianca_grupo="",
                 setor="", setor_cvm="", fonte_setor="", confianca_setor="")
        if r in fin_roots:
            o.update(cnpj_demonstracoes=r, nome_demonstracoes=nome_cad.get(r, nome), relacao="propria")
        else:
            cand = []
            if r in curado: cand.append((curado[r]["parent_root"], np.nan, "curado (FRE/IPE, estudo cinco-grupos): " + curado[r]["relation"]))
            if r in pai_fre: cand.append((pai_fre[r][0], pai_fre[r][1], "FRE participacao_sociedade do controlador"))
            for p, pct, fonte in cand:
                q, cadeia = p, 0
                while q not in fin_roots and q in pai_fre and cadeia < 4: q = pai_fre[q][0]; cadeia += 1
                if q in fin_roots:
                    o.update(cnpj_demonstracoes=q, nome_demonstracoes=nome_cad.get(q, ""), usa_demonstracoes_controlador=True,
                             relacao="controlada" + (" indireta" if cadeia else ""), participacao_pct=pct, fonte_controlador=fonte)
                    break
        # grupo economico
        base = o["cnpj_demonstracoes"] or r
        top = sobe(base) or (sobe(curado[r]["parent_root"]) if r in curado else "")
        if top:
            o.update(raiz_grupo=top, grupo_economico=nome_grupo_listada(nome_cad.get(top, "")), fonte_grupo="FRE controlador listado (cadeia >50% ON)",
                     confianca_grupo="alta" if (top == base or o["fonte_controlador"]) else "media")
        elif o["usa_demonstracoes_controlador"] or base in nome_cad:
            o.update(raiz_grupo=base, grupo_economico=nome_grupo_listada(nome_cad.get(base, nome)), fonte_grupo="CVM: propria companhia/controlador registrado",
                     confianca_grupo="media")
        else:
            o.update(grupo_economico=nome_grupo(nome), fonte_grupo="regra de nome (1a palavra distintiva)", confianca_grupo="baixa")
        # setor
        for rr, fonte, conf in ((r, "CVM cadastro SETOR_ATIV (emissor)", "alta"), (o["cnpj_demonstracoes"], "CVM cadastro SETOR_ATIV (controlador)", "media"),
                                (o["raiz_grupo"], "CVM cadastro SETOR_ATIV (grupo)", "media")):
            sc = setor_cad.get(rr, "") if rr else ""
            s, hold = setor_cvm(sc, nome_cad.get(rr, nome))
            if s: o.update(setor=s, setor_cvm=sc, fonte_setor=fonte, confianca_setor="media" if hold else conf); break
        sn = setor_por(SETOR_NOME, nome)
        if o["setor"] and o["fonte_setor"] != "CVM cadastro SETOR_ATIV (emissor)" and sn and sn != o["setor"] and sn not in ("Serviços", "Indústrias", "Varejo"):
            o.update(setor=sn, fonte_setor="regra de nome do emissor (controlador em outro setor: " + o["setor"] + ")", confianca_setor="media")
        if not o["setor"]:
            s = sn
            if s: o.update(setor=s, fonte_setor="regra de nome do emissor", confianca_setor="baixa")
        # holding/participacoes: setor do nome manda sobre "Emp. Adm. Part."
        if not o["relacao"]: o["relacao"] = "sem demonstracoes"
        o["ticker_grupo"] = tick.get(o["raiz_grupo"], "")
        out.append(o)
    return pd.DataFrame(out)

def nome_grupo_listada(nome):
    t = norm(nome).replace(".", " ")
    m = re.search(r" - ([A-Z0-9&']{3,})\s*$", t)                     # "ENERG MINAS GERAIS - CEMIG" -> CEMIG
    if m and not re.match(r"EM (RECUPERACAO|LIQUIDACAO)", m[1]): return m[1]
    t = re.sub(r"\s*-?\s*EM (RECUPERACAO JUDICIAL|LIQUIDACAO.*)$", "", t)
    t = re.sub(r"\b(S ?A|S/A|LTDA|HOLDING|PARTICIPACOES|PARTICIPACAO|INVESTIMENTOS)\b", " ", t)
    t = re.sub(r"^(CIA|COMPANHIA)\b\s*(DE|DO|DA)?\b", " ", t.strip())
    t = re.sub(r"(\s+(E|DE|DO|DA|-))+\s*$", "", " ".join(t.split()))
    return t.strip(" -") or norm(nome)


# ============================== principal ==============================
def main(forcar=False):
    CACHE.mkdir(parents=True, exist_ok=True)
    fman = REF / "emissores_manifest.json"
    man = json.loads(fman.read_text(encoding="utf-8")) if fman.exists() else {}
    if man.get("regras") != REGRAS: forcar = True
    log("cache:", CACHE)
    zips = {}
    for typ, anos in (("dfp", ANOS_DFP), ("itr", ANOS_ITR)):
        lst = listagem(typ)
        for y in anos:
            n = f"{typ}_cia_aberta_{y}.zip"
            if n in lst: zips[(typ, y)] = baixa(typ, n, lst[n], man)[0]
    lst = listagem("fre"); fre = {}
    for y in (HOJE.year - 1, HOJE.year):
        n = f"fre_cia_aberta_{y}.zip"
        if n in lst: fre[y] = baixa("fre", n, lst[n], man)[0]
    lst = listagem("fca"); fca = {}
    for y in (HOJE.year - 1, HOJE.year):
        n = f"fca_cia_aberta_{y}.zip"
        if n in lst: fca[y] = baixa("fca", n, lst[n], man)[0]
    cadp = baixa("cad", "cad_cia_aberta.csv", listagem("cad")["cad_cia_aberta.csv"], man)[0]

    s = snd(); s["root"] = s.cnpj.str[:8]
    emis = (s.groupby("cnpj").agg(empresa=("empresa", "first"), n_codigos=("codigo", "nunique"), volume=("volume", "sum"))
            .reset_index().assign(root=lambda d: d.cnpj.str[:8]))
    log("SND:", len(s), "codigos,", len(emis), "CNPJs emissores")

    cad = pd.read_csv(cadp, **CSV); cad["root"] = cad.CNPJ_CIA.map(raiz)
    cad = cad.sort_values("SIT").drop_duplicates("root", keep="first") if "SIT" in cad else cad
    F = pd.concat(le_zip(p, f"fca_cia_aberta_valor_mobiliario_{y}.csv") for y, p in fca.items())
    F["root"] = F.CNPJ_Companhia.map(raiz)
    listadas = set(F[F.Codigo_Negociacao.fillna("").str.strip().ne("") & F.Valor_Mobiliario.fillna("").str.contains("A[cç]", regex=True)].root)
    listadas |= set(F[F.Codigo_Negociacao.fillna("").str.match(r"^[A-Z]{4}(3|4|5|6|11)$")].root)
    tk = F[F.Codigo_Negociacao.fillna("").str.match(r"^[A-Z]{4}\d{1,2}$")]
    tick = tk.sort_values("Codigo_Negociacao").groupby("root").Codigo_Negociacao.first().to_dict()
    P, H = fre_tabelas(fre)
    cur = REF / "emissores_controlador_curado.csv"
    curado = pd.read_csv(cur, dtype=str).drop_duplicates("issuer_root").set_index("issuer_root").to_dict("index") if cur.exists() else {}

    I = indice(zips)
    I = I[I.ref >= pd.Timestamp(HOJE.year - 3, 1, 1)]
    sig = assinaturas(I)
    fin_roots = set(I.root)
    # universo: emissores + quem pode emprestar demonstracoes (controladores no FRE e no mapa curado)
    alvo = set(emis.root) | {v["parent_root"] for v in curado.values()} | set(P[P.root_sub.isin(emis.root)].root_cia)
    for _ in range(4): alvo |= set(P[P.root_sub.isin(alvo) & (P.pct >= 50)].root_cia)
    alvo &= fin_roots
    antigo = man.get("assinaturas", {})
    base_ant = pd.read_parquet(CACHE / "_base.parquet") if (CACHE / "_base.parquet").exists() and not forcar else pd.DataFrame()
    todo = {r for r in alvo if forcar or antigo.get(r) != sig.get(r) or base_ant.empty or r not in set(base_ant.root)}
    log(f"empresas com demonstracoes no universo: {len(alvo)}; a reprocessar: {len(todo)}")
    if todo:
        L = linhas(zips, todo); log("linhas lidas:", len(L))
        novo = calcula(L, I)
        base = pd.concat([base_ant[~base_ant.root.isin(todo)] if len(base_ant) else None, novo], ignore_index=True)
    else:
        base = base_ant
    base = base[base.root.isin(alvo)]
    base.to_parquet(CACHE / "_base.parquet")

    # --- razoes e ultimos 8 trimestres ---
    b = base.copy()
    b["divida_bruta"] = b.divida_cp + b.divida_lp
    b["divida_liquida"] = b.divida_bruta - b.caixa
    b["ebitda_negativo"] = b.ebitda <= 0
    b["ebitda_incompleto"] = b.ebitda.isna()
    b["dl_ebitda"] = np.where(b.ebitda > 0, b.divida_liquida / b.ebitda, np.nan)
    b["divida_liquida_ex_arrend"] = b.divida_liquida - b.arrendamentos
    b["dl_ebitda_ex_equiv"] = np.where(b.ebitda_ex_equiv > 0, b.divida_liquida / b.ebitda_ex_equiv, np.nan)
    b["dl_ex_arrend_ebitda"] = np.where(b.ebitda > 0, b.divida_liquida_ex_arrend / b.ebitda, np.nan)
    b["dl_pl"] = np.where(b.pl > 0, b.divida_liquida / b.pl, np.nan)
    b["base"] = np.where(b.con, "consolidado", "individual (sem consolidado)")
    b = b.sort_values(["root", "ref"])
    b = b.groupby("root").tail(N_TRI)

    G = grupos(emis, set(base.root), cad, listadas, P, H, curado, tick)
    G = G.merge(emis[["cnpj", "n_codigos", "volume"]].rename(columns={"cnpj": "cnpj_emissor", "volume": "volume_mercado_snd"}), on="cnpj_emissor")
    ult = b.groupby("root").ref.max()
    fin_plano = b.groupby("root").plano_padrao.last()
    G["plano_contas_padrao"] = G.cnpj_demonstracoes.map(fin_plano)
    G["ultimo_periodo"] = G.cnpj_demonstracoes.map(ult).dt.strftime("%Y-%m-%d")
    G["confianca_setor"] = G.confianca_setor.fillna("")

    cols_g = ["cnpj_emissor", "emissor", "n_codigos", "volume_mercado_snd", "cvm_registrada", "demonstracoes_proprias", "usa_demonstracoes_controlador",
              "cnpj_demonstracoes", "nome_demonstracoes", "relacao", "participacao_pct", "fonte_controlador", "plano_contas_padrao", "ultimo_periodo",
              "grupo_economico", "ticker_grupo", "raiz_grupo", "fonte_grupo", "confianca_grupo", "setor", "setor_cvm", "fonte_setor", "confianca_setor"]
    G[cols_g].sort_values("volume_mercado_snd", ascending=False).to_csv(REF / "emissores_grupo_setor.csv.gz", index=False, encoding="utf-8")

    m = G[G.cnpj_demonstracoes.ne("")][["cnpj_emissor", "emissor", "cnpj_demonstracoes", "nome_demonstracoes", "usa_demonstracoes_controlador"]]
    Fo = m.merge(b, left_on="cnpj_demonstracoes", right_on="root")
    Fo["periodo"] = Fo.ref.dt.strftime("%Y-%m-%d"); Fo["documento"] = Fo.typ.str.upper()
    Fo["avisos"] = (np.where(Fo.usa_demonstracoes_controlador, "usa demonstracoes do controlador; ", "")
                    + np.where(~Fo.con, "individual (sem consolidado); ", "")
                    + np.where(~Fo.plano_padrao, "plano de contas nao padrao (banco/seguradora/securitizadora): DL/EBITDA nao se aplica; ", "")
                    + np.where(Fo.ebitda_negativo, "EBITDA LTM negativo; ", "")
                    + np.where(Fo.ebitda_incompleto, "EBITDA LTM incompleto (" + Fo.metodo_ltm + ("/sem D&A" ) + "); ", "")
                    + np.where(Fo.fator_escala != 1, "escala MIL/UNIDADE corrigida; ", "")
                    + Fo.aviso_ltm.fillna("")).str.strip("; ")
    cols = ["cnpj_emissor", "emissor", "cnpj_demonstracoes", "nome_demonstracoes", "usa_demonstracoes_controlador", "periodo", "documento", "versao",
            "entrega", "base", "divida_bruta", "arrendamentos", "caixa", "divida_liquida", "divida_liquida_ex_arrend", "ebit", "da", "fonte_da", "ebitda", "dl_ebitda", "dl_ex_arrend_ebitda", "equiv", "ebitda_ex_equiv", "dl_ebitda_ex_equiv",
            "receita", "lucro", "pl", "dl_pl", "desp_fin", "ativo_total", "metodo_ltm", "ebitda_negativo", "plano_padrao", "avisos"]
    Fo = Fo.rename(columns={"ebit": "ebit_ltm", "da": "da_ltm", "ebitda": "ebitda_ltm", "receita": "receita_ltm", "lucro": "lucro_ltm",
                            "desp_fin": "despesa_financeira_ltm", "equiv": "equivalencia_ltm", "ebitda_ex_equiv": "ebitda_ex_equivalencia_ltm", "dl_ebitda_ex_equiv": "dl_ebitda_ex_equivalencia"})
    cols = [{"ebit": "ebit_ltm", "da": "da_ltm", "ebitda": "ebitda_ltm", "receita": "receita_ltm", "lucro": "lucro_ltm",
             "desp_fin": "despesa_financeira_ltm", "equiv": "equivalencia_ltm", "ebitda_ex_equiv": "ebitda_ex_equivalencia_ltm", "dl_ebitda_ex_equiv": "dl_ebitda_ex_equivalencia"}.get(c, c) for c in cols]
    Fo = Fo[cols].sort_values(["cnpj_emissor", "periodo"])
    for c in ["divida_bruta", "arrendamentos", "caixa", "divida_liquida", "divida_liquida_ex_arrend", "ebit_ltm", "da_ltm", "ebitda_ltm", "receita_ltm", "lucro_ltm", "pl",
              "despesa_financeira_ltm", "ativo_total", "equivalencia_ltm", "ebitda_ex_equivalencia_ltm"]: Fo[c] = Fo[c].round(0)
    for c in ["dl_ebitda", "dl_ex_arrend_ebitda", "dl_pl", "dl_ebitda_ex_equivalencia"]: Fo[c] = Fo[c].round(3)
    Fo.to_csv(REF / "emissores_financeiros.csv.gz", index=False, encoding="utf-8")

    # --- cobertura ---
    ul = Fo.sort_values("periodo").groupby("cnpj_emissor").tail(1).set_index("cnpj_emissor")
    G = G.set_index("cnpj_emissor")
    vol = G.volume_mercado_snd.fillna(0); tot = vol.sum()
    nfin = G.setor.eq("Instituições Financeiras") | G.setor.eq("Estruturados") | G.plano_contas_padrao.eq(False)
    tem = G.index.isin(ul.index); tem_dl = G.index.isin(ul[ul.dl_ebitda.notna()].index)
    recente = G.index.isin(ul[ul.periodo >= (pd.Timestamp(HOJE) - pd.DateOffset(months=9)).strftime("%Y-%m-%d")].index)
    pc = lambda m_: round(100 * vol[m_].sum() / tot, 1) if tot else None
    cob = {"emissores_snd": int(len(G)), "codigos_snd": int(s.codigo.nunique()), "volume_snd_brl": round(float(tot)),
           "emissores_com_demonstracoes": int(tem.sum()), "  proprias": int((tem & G.demonstracoes_proprias).sum()),
           "  do_controlador": int((tem & G.usa_demonstracoes_controlador).sum()),
           "emissores_com_dl_ebitda_ultimo_periodo": int(tem_dl.sum()),
           "pct_volume_com_demonstracoes": pc(tem), "pct_volume_com_dl_ebitda": pc(tem_dl),
           "pct_volume_demonstracoes_ate_9m": pc(tem & recente),
           "pct_volume_nao_financeiro_com_dl_ebitda": round(100 * vol[tem_dl & ~nfin].sum() / vol[~nfin].sum(), 1),
           "emissores_com_grupo_por_confianca": G.confianca_grupo.value_counts().to_dict(),
           "emissores_com_setor_por_confianca": G.confianca_setor.replace("", "sem setor").value_counts().to_dict(),
           "pct_volume_por_setor_confianca": {k: pc(G.confianca_setor.replace("", "sem setor").eq(k)) for k in ["alta", "media", "baixa", "sem setor"]}}
    log("cobertura:", json.dumps(cob, ensure_ascii=False, indent=1))
    man.update(regras=REGRAS, gerado_em=datetime.now().isoformat(timespec="seconds"), cache="%LOCALAPPDATA%/cvm_cache/emissores (ou EMISSORES_CACHE)",
               fontes={"cvm": CVM, "snd": SND.split("?")[0]}, anos={"dfp": list(ANOS_DFP), "itr": list(ANOS_ITR)},
               assinaturas={r: sig[r] for r in sorted(alvo) if r in sig}, cobertura=cob,
               reprocessadas=len(todo), linhas={"financeiros": int(len(Fo)), "grupo_setor": int(len(G))})
    fman.write_text(json.dumps(man, ensure_ascii=False, indent=1), encoding="utf-8")
    return Fo, G


if __name__ == "__main__":
    main(forcar="--forcar" in sys.argv)
