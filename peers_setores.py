r"""
Peers/mercado inteiro x nossos fundos em debentures, por setor / grupo economico / ativo -> um HTML unico, sem servidor.
monta(base) -> dict `dados`; grava_pagina() injeta os dados na pagina (constante HTML, no fim do arquivo).
Precisa so do sql_func.py ao lado.

  * Peers: CVM/CDA com look-through e complemento SND; meses nao confidenciais.
  * Mercado: FICs oficiais e masters FIF investidos por FICs, com debentures e look-through ate 15 niveis.
  * Nossos: VW_FUNDOS_POSICAO_EXPLODIDA_DOWN (DEB + DEBIN), diario (perc_nav em fracao).
  * Setor / grupo: FUNDOS_CADASTRO_ATIVOS + CNPJ do emissor na SND + harmonizacao por grupo.
  * Mercado: ANBIMA (tbhh3003; taxa pode vir NULL) -> VIEW_FUNDOS_DADOS_ATIVOS -> taxa de emissao SND.
    Spread sempre CDI+. Duration em dias uteis / 252.
  * Desempenho: peers FICs no cadastro CVM atual; VL_QUOTA diario do INF_DIARIO. Nossos pela mesma fonte se
    houver fundos_cnpj.json; CDI de FUNDOS_DADOS_INDICES (mesma serie do attribution).
  * DL/EBITDA por CNPJ do emissor a partir dos DFP/ITR publicos da CVM.
  * Referencia publica ref/ (ao lado do script; ref/atualizar_referencia.py): codigo -> CNPJ do emissor (SND x B3),
    DL/EBITDA e grupo/setor dos emissores (CVM), universo de fundos de credito e retornos (CVM). O painel so le; a
    checagem diaria (1 request, em segundo plano, no maximo 1x por dia) dispara o atualizador incremental, que grava o
    delta em <cache>/ref. Os JSONs manuais (emissores_confirmados, classificacao_ativos_usuario) continuam mandando.
SQL somente leitura e sempre filtrado por data. Offline somente por falha de conexao/timeout, com manifesto e aviso
explicito no log e no HTML.

Pastas (CE_DADOS_DIR; sem a variavel, "Cache Scripts" ao lado deste arquivo):
  <dados>\peers\configuracoes\  peers_grupos.json (obrigatorio), ativos_monitorados.json,
                                emissores_confirmados.json e classificacao_ativos_usuario.json (opcionais: sem eles, ref/),
                                fundos_cnpj.json (opcional: {"Dual": "CNPJ da classe", ...})  [PEERS_CONFIG_DIR]
  <dados>\peers\cache\          CDA, INF_DIARIO, SND, cadastro, posicoes, DFP/ITR             [PEERS_CACHE_DIR]
  <dados>\peers\saida\          tabelas de grupos/setores; HTML em CE_LOCAL_DIR\saida
  ZIPs de DFP/ITR: PEERS_CREDITO_DOCUMENTOS (padrao <cache>\cvm_demonstracoes).

Uso:  python peers_setores.py                       (data base = D-1 util ANBIMA)
      python peers_setores.py 2026-11-11
      python peers_setores.py --importar-classificacao caminho.csv
      python peers_setores.py --importar-peers "Tabela_de_Peers_de_Mercado.xlsx"
Peers gerais = uniao por CNPJ de Dual, Precision e Prev, sem fundos Mesa=1/CDI.
"""
import base64
import csv
import gzip
import hashlib
import html
import io
import json
import math
import os
import pickle
import re
import sys
import time
import unicodedata
import webbrowser
import xml.etree.ElementTree as ET
import zipfile
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from copy import deepcopy
from dataclasses import dataclass, field as _field
from datetime import date, timedelta
from functools import lru_cache
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

import numpy as np
import pandas as pd
import requests
from bizdays import Calendar
from scipy import sparse
from scipy.optimize import brentq
from sql_func import try_retry

# ============================== CAMINHOS ==============================
PASTA = Path(__file__).resolve().parent
DADOS = Path(os.environ.get("CE_DADOS_DIR") or PASTA / "Cache Scripts")
PEERS_DIR = DADOS / "peers"
CONFIG_DIR = Path(os.environ.get("PEERS_CONFIG_DIR") or PEERS_DIR / "configuracoes")
CACHE = Path(os.environ.get("PEERS_CACHE_DIR") or PEERS_DIR / "cache")
CACHE_CVM, CACHE_COTAS = CACHE / "cvm", CACHE / "cotas"
CACHE_DOCUMENTOS = Path(os.environ.get("PEERS_CREDITO_DOCUMENTOS") or CACHE / "cvm_demonstracoes")
SAIDA = PEERS_DIR / "saida"
CLASSIFICACAO_USUARIO = CONFIG_DIR / "classificacao_ativos_usuario.json"
PEERS_GRUPOS = CONFIG_DIR / "peers_grupos.json"
ATIVOS_MONITORADOS = CONFIG_DIR / "ativos_monitorados.json"
EMISSORES_CONFIRMADOS = CONFIG_DIR / "emissores_confirmados.json"
FUNDOS_CNPJ = CONFIG_DIR / "fundos_cnpj.json"     # opcional: {"Dual": "CNPJ da classe", ...} -> cotas INF_DIARIO dos nossos
REF_DIR = Path(os.environ.get("PEERS_REF_DIR") or PASTA / "ref")   # referencia publica (vai no repo, ao lado do script)
REF_LOCAL = CACHE / "ref"                                         # delta da checagem diaria (fora do repo)
REF_ESTADO = CACHE / "ref_estado.json"                            # ultima foto lida + resultado da checagem do dia


# ============================== ESCRITA / LEITURA ==============================
def log(m):
    print(m, flush=True)


def grava(path, conteudo):
    """Escrita atomica (bytes, str ou funcao(arquivo)); repete se o Windows travar o destino."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    try:
        with open(tmp, "wb") as f:
            if callable(conteudo):
                conteudo(f)
            else:
                f.write(conteudo.encode("utf-8") if isinstance(conteudo, str) else conteudo)
            f.flush()
            os.fsync(f.fileno())
        for i in range(8):
            try:
                os.replace(tmp, path)
                return path
            except PermissionError as e:
                if getattr(e, "winerror", None) not in (5, 32, 33) or i == 7:
                    raise
                time.sleep(min(0.1 * 2 ** i, 2.0))
    finally:
        tmp.unlink(missing_ok=True)


def save_json_atomic(path, value):
    grava(path, json.dumps(value, ensure_ascii=False, indent=2))


def grava_pickle(path, value):
    """.gz no nome = pickle comprimido (gzip nivel 1)."""
    if str(path).endswith(".gz"):
        grava(path, gzip.compress(pickle.dumps(value, pickle.HIGHEST_PROTOCOL), compresslevel=1, mtime=0))
    else:
        grava(path, lambda f: pickle.dump(value, f, pickle.HIGHEST_PROTOCOL))


def le_pickle(path):
    with (gzip.open if str(path).endswith(".gz") else open)(path, "rb") as f:
        return pickle.load(f)


def le_json(path):
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
        return payload if isinstance(payload, dict) else {}
    except (OSError, ValueError):
        return {}


def publicar(origem, nome):
    """Copia o HTML para DASHBOARD_PUBLISH_DIR de forma atomica."""
    pasta = os.environ.get("DASHBOARD_PUBLISH_DIR")
    if not pasta:
        raise RuntimeError("DASHBOARD_PUBLISH_DIR nao configurado")
    origem = Path(origem)
    if not origem.is_file() or origem.stat().st_size == 0:
        raise RuntimeError(f"Dashboard ausente ou vazio: {origem}")
    destino = grava(Path(pasta) / nome, origem.read_bytes())
    log(f"Dashboard publicado: {destino}")
    return destino


def identidade_cache(path):
    stat = Path(path).stat()
    return [str(Path(path).resolve()), stat.st_size, stat.st_mtime_ns]


def chave_cache(contexto):
    return hashlib.sha256(json.dumps(contexto, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


@lru_cache(maxsize=None)
def _sha(path, size, mtime_ns):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while bloco := f.read(1 << 20):
            h.update(bloco)
    return h.hexdigest()


def sha_arquivo(path):
    """sha256 do arquivo, calculado uma vez por (caminho, tamanho, mtime) na execucao."""
    st = Path(path).stat()
    return _sha(str(path), st.st_size, st.st_mtime_ns)


# ============================== TEXTO / CNPJ ==============================
def normalized_token(value):
    if value is None or pd.isna(value):
        return ""
    return unicodedata.normalize("NFKD", str(value)).encode("ascii", "ignore").decode().casefold().strip()


@lru_cache(maxsize=None)
def _cnpj_txt(text):
    text = text.strip()
    if re.fullmatch(r"\d{14}\.0", text):
        text = text[:-2]
    if not re.fullmatch(r"[\d./\-\s]+", text):
        return ""
    digits = re.sub(r"\D", "", text)
    return digits if len(digits) == 14 else ""


def canonical_cnpj(value):
    if isinstance(value, str):
        return _cnpj_txt(value)
    if value is None or pd.isna(value):
        return ""
    return _cnpj_txt(str(value))


def cnpj_cda(value):
    c = canonical_cnpj(value)
    return f"{c[:2]}.{c[2:5]}.{c[5:8]}/{c[8:12]}-{c[12:]}" if c else value


def formata_cnpj(cnpj):
    if not canonical_cnpj(cnpj):
        raise ValueError(f"CNPJ invalido: {cnpj!r}")
    return cnpj_cda(cnpj)


@lru_cache(maxsize=None)
def _digitos(value):
    return re.sub(r"\D", "", value)


def txt(v):
    s = "" if v is None else str(v).strip()
    return "" if s in ("None", "nan", "NaN", "NULL", "NaT") else s


def chave_nome(s):
    s = unicodedata.normalize("NFKD", txt(s)).encode("ascii", "ignore").decode()
    return re.sub(r"\s+", " ", s).strip().upper()


def num(v):
    """numero vindo do SQL/Excel: aceita float, '0,931', '1.077,0079', '1,1%'."""
    if v is None:
        return np.nan
    if isinstance(v, (int, float, np.number)):
        return float(v)
    s = str(v).replace("%", "").strip()
    if "," in s:
        s = s.replace(".", "").replace(",", ".")
    try:
        return float(s)
    except ValueError:
        return np.nan


def num_col(s):
    """num() em uma coluna; coluna ja numerica vai direto."""
    return s.astype(float) if pd.api.types.is_numeric_dtype(s) and not pd.api.types.is_bool_dtype(s) else s.map(num)


def rnd(v, n):
    return None if v is None or (isinstance(v, float) and not math.isfinite(v)) else round(float(v), n)


def sql_data(d):
    return pd.Timestamp(d).strftime("%Y-%m-%d")


# ============================== CADASTRO CVM (classes / cotas) ==============================
@dataclass
class CadastroCVM:
    records: dict
    fingerprint: str
    metadata: dict


def parse_fic_flag(value):
    token = normalized_token(value)
    return True if token in {"s", "sim", "true"} else False if token in {"n", "nao", "false"} else None


def _column(value):
    return re.sub(r"[\W_]+", "", normalized_token(value))


@lru_cache(maxsize=None)
def _family(text):
    token = _column(text).removeprefix("classesdecotasdefundos")
    if token in {"fi", "fif", "classesfif", "fiffapi"}:
        return "FIF"
    if token in {"fip", "fipfmiee", "fidc", "fii", "fiagro", "fiim", "ficart", "funcine", "classesfip", "classesfidc",
                 "classesfii", "classesfiagro"}:
        return "OUTFAMILY"
    return "PENDING"


def family_status(value):
    return _family(value if isinstance(value, str) else "" if value is None or pd.isna(value) else str(value))


def _decoded(payload):
    try:
        return payload.decode("utf-8-sig")
    except UnicodeDecodeError:
        return payload.decode("latin1")


def load_registration(path):
    """Cadastro CVM local (ZIP ou CSV oficial), sem baixar nem alterar. Lido uma vez por arquivo na execucao."""
    st = Path(path).stat()
    return deepcopy(_registro(str(path), st.st_size, st.st_mtime_ns))


@lru_cache(maxsize=4)
def _registro(path, size, mtime_ns):
    """RCVM175: CNPJ_Classe / Tipo_Classe / Classe_Cotas (aliases legados so como campos explicitos).
    Flags duplicadas inconsistentes ou desconhecidas ficam sem resolver."""
    source = Path(path)
    payload = source.read_bytes()
    fingerprint = hashlib.sha256(payload).hexdigest()
    if source.suffix.casefold() == ".zip":
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            members = [(name, archive.read(name)) for name in sorted(archive.namelist())
                       if name.casefold().endswith(".csv") and "subclasse" not in name.casefold()]
    else:
        members = [(source.name, payload)]
    grouped, headers, domains, schemas = {}, {}, {}, {}
    invalid_ids = matched = 0
    for member, contents in members:
        reader = csv.DictReader(io.StringIO(_decoded(contents)), delimiter=";")
        raw_headers = reader.fieldnames or []
        headers[member] = raw_headers
        columns = {_column(name): name for name in raw_headers}
        acha = lambda aliases: next((columns[k] for k in aliases if k in columns), None)
        id_col = acha(("cnpjclasse", "cnpjfundoclasse", "cnpjfundo"))
        flag_col = acha(("classecotas", "fundocotas"))
        family_col = acha(("tipoclasse", "tpfundoclasse", "tpfundo", "tipofundo"))
        # registro_fundo.csv e tabela de ligacao, nao o indicador de cotas da classe
        if ("cnpjclasse" in columns or "classecotas" in columns or Path(member).name.casefold() == "registro_classe.csv") \
                and not (id_col and flag_col and family_col):
            raise ValueError(f"Cadastro CVM {member}: colunas obrigatorias ausentes; esperadas CNPJ_Classe, Tipo_Classe, "
                             "Classe_Cotas (ou aliases oficiais CNPJ_FUNDO_CLASSE/CNPJ_FUNDO, TP_FUNDO, FUNDO_COTAS). "
                             f"Colunas encontradas: {raw_headers}")
        if not id_col or not flag_col:
            continue
        matched += 1
        schemas[member] = {"cnpj": id_col, "family": family_col, "fic_flag": flag_col}
        flag_counts, family_counts = Counter(), Counter()
        for row in reader:
            flag = row.get(flag_col) or ""
            family = (row.get(family_col) or "") if family_col else ""
            flag_counts[flag] += 1
            family_counts[family] += 1
            key = canonical_cnpj(row.get(id_col))
            if not key:
                invalid_ids += 1
                continue
            entry = grouped.setdefault(key, {"flags": [], "families": [], "sources": set()})
            entry["flags"].append(flag)
            entry["families"].append(family)
            entry["sources"].add(member)
        domains[member] = {"Classe_Cotas": dict(flag_counts), "Tipo_Classe": dict(family_counts)}
    if not matched:
        raise ValueError("Cadastro CVM sem tabela oficial de classes/cotas: esperadas CNPJ_Classe, Tipo_Classe e "
                         f"Classe_Cotas (ou aliases legados FUNDO_COTAS). Colunas encontradas: {headers}")
    records = {}
    counts = Counter({k: 0 for k in ("records", "flag_conflicts", "family_conflicts", "pending_flags",
                                     "pending_family", "outfamily", "pending", "invalid_cnpj_rows")})
    for key, entry in grouped.items():
        flags = {parse_fic_flag(v) for v in entry["flags"]}
        families = {normalized_token(v) for v in entry["families"]}
        statuses = {family_status(v) for v in entry["families"]}
        flag_conflict = True in flags and False in flags
        family_conflict = len(statuses) > 1 or ("PENDING" in statuses and len(families) > 1)
        fic = next(iter(flags)) if len(flags) == 1 else None
        family = entry["families"][0] if not family_conflict else ""
        status = family_status(family)
        records[key] = {"family": family, "fic": fic, "family_status": status,
                        "flags_raw": sorted(set(entry["flags"])), "family_raw": sorted(set(entry["families"])),
                        "sources": sorted(entry["sources"]),
                        "conflicts": {"fic": flag_conflict, "family": family_conflict}}
        counts["records"] += 1
        counts["flag_conflicts"] += int(flag_conflict)
        counts["family_conflicts"] += int(family_conflict)
        counts["pending_flags"] += int(fic is None)
        counts["pending_family"] += int(status == "PENDING")
        counts["outfamily"] += int(status == "OUTFAMILY")
        counts["pending"] += int(fic is None or status == "PENDING")
    counts["invalid_cnpj_rows"] = invalid_ids
    metadata = {
        "sourcepath": str(source.resolve()), "hash": fingerprint, "source_hash": fingerprint,
        "snapshot": "CURRENT_NOT_HISTORICAL", "snapshot_date": pd.Timestamp(source.stat().st_mtime, unit="s").isoformat(),
        "snapshot_date_basis": "local_file_mtime_not_official_effective_date",
        "warning": "Cadastro atual nao comprova classificacao historica do mes do CDA.",
        "schema": schemas, "headers": headers, "raw_value_counts": domains, "counts": dict(counts),
        "conflicts": {k: r["conflicts"] for k, r in records.items() if any(r["conflicts"].values())},
    }
    return CadastroCVM(records=records, fingerprint=fingerprint, metadata=metadata)


def roles_from_holdings(cota, cadastro):
    """FICs oficiais elegiveis e masters FIF confirmados por cotas positivas de um FIC."""
    if not {"pai", "filho", "v"}.issubset(cota.columns):
        raise ValueError("Relacoes de cotas exigem colunas pai, filho e v")
    rec = cadastro.records
    roles = {k: "FIC" for k, r in rec.items() if family_status(r.get("family")) == "FIF" and r.get("fic") is True}
    pai, filho = cota.pai.map(canonical_cnpj), cota.filho.map(canonical_cnpj)
    v = pd.to_numeric(cota.v, errors="coerce")
    ok = pai.ne("") & filho.ne("") & pai.ne(filho) & np.isfinite(v) & v.gt(0) & pai.map(roles).eq("FIC")
    for child in pd.unique(filho[ok]):
        r = rec.get(child, {})
        if family_status(r.get("family")) == "FIF" and r.get("fic") is False:
            roles[child] = "MASTER"
    return roles


def classifica_peers_cotas(cnpjs, cadastro):
    """Abstem-se com cadastro ausente/conflitante; nunca infere pelo nome."""
    result = {}
    for cnpj in sorted({canonical_cnpj(c) for c in cnpjs} - {""}):
        r = cadastro.records.get(cnpj) if cadastro is not None else None
        result[cnpj] = ("sem cadastro" if r is None else
                        "cadastro conflitante" if any(r.get("conflicts", {}).values()) else
                        "não FIC (excluído)" if r.get("fic") is False else
                        "classificação desconhecida" if r.get("fic") is not True
                        or family_status(r.get("family")) == "PENDING" else
                        "fora da família FIF (excluído)" if family_status(r.get("family")) != "FIF" else "FIC")
    return result
# ============== reguas financeiras por setor ==============
@dataclass(frozen=True)
class Regua:
    nome: str
    margem: tuple[float, float, float] | None
    alavancagem: tuple[float, float, float | None, float] | None
    cobertura: tuple[float, float, float] | None
    liquidez: tuple[float, float | None, float] | None
    regime: str = "padrao"


# Lower-is-worse: (alert below, inclusive attention upper bound, positive above).
# Leverage: (attention lower bound, alert above, positive below, YoY trigger).
# Margin thresholds are percentages here, converted to fractions on evaluation.
REGUAS: dict[str, Regua] = {
    "academias": Regua("Academias e serviços B2C", (20, 25, 38), (2.5, 3.5, 1.5, .20), (1.3, 1.8, 3.5), (.6, .8, 1.0)),
    "acucar_etanol": Regua("Açúcar, etanol e bioenergia", (20, 28, 40), (2.5, 3.5, 1.5, .30), (1.2, 1.5, 3), (.9, 1.1, 2), "ciclico"),
    "aeroportos": Regua("Aeroportos (concessão)", (20, 30, 45), (4.5, 5.5, 3, .25), (1, 1.3, 2.5), (.8, 1, 2), "estavel"),
    "insumos_agricolas": Regua("Agronegócio – insumos, revenda e produção", (6, 9, 15), (2.5, 3.5, 1.5, .30), (1.2, 1.5, 3), (1, 1.1, 1.5), "ciclico"),
    "educacao": Regua("Educação", (20, 25, 38), (2.5, 3.5, 1.5, .20), (1.3, 1.8, 3.5), (.8, 1, 2)),
    "energia_distribuicao": Regua("Energia – distribuição", (12, 15, 27), (3.5, 4.5, 2.5, .25), (1, 1.4, 3), (.7, .9, 1.8), "estavel"),
    "energia_geracao": Regua("Energia – geração", (30, 40, 55), (3.5, 4.5, 2.5, .25), (1, 1.4, 3), (.8, 1, 2), "estavel"),
    "energia_transmissao": Regua("Energia – transmissão", (40, 50, 75), (4, 5, 3, .25), (1, 1.4, 3), (.8, 1, 2), "estavel"),
    "ferrovias": Regua("Ferrovias e logística", (30, 38, 55), (2.5, 3.5, 1.5, .20), (1.3, 1.8, 3.5), (.8, 1, 2)),
    "financeiro": Regua("Financeiro, meios de pagamento e bancos", (15, 20, 35), None, None, None),
    "gas_regulado": Regua("Gás natural – transporte e distribuição (regulado)", (20, 25, 40), (3.5, 4.5, 2.5, .25), (1.3, 1.8, 3.5), (.7, .9, 1.8), "estavel"),
    "geral": Regua("Geral (sem régua específica)", (10, 12, 30), (2.5, 3, None, .20), (1, 1.5, 2), (1, None, 1.5)),
    "residuos": Regua("Gestão de resíduos e serviços ambientais", (20, 25, 35), (3, 4, 2, .25), (1.2, 1.5, 3), (.8, 1, 1.5), "estavel"),
    "holding": Regua("Holding diversificada", (10, 15, 25), (3.5, 4.5, 2, .20), (1, 1.3, 2.5), (.9, 1, 1.5)),
    "imobiliario_renda": Regua("Imobiliário – renda (shoppings, lajes)", (55, 62, 72), (3, 4, 2, .25), (1.3, 1.8, 3.5), (.8, 1, 1.5), "estavel"),
    "autopecas": Regua("Indústria – bens de capital e autopeças", (7, 9, 13), (2.5, 3, 1.5, .30), (1.3, 1.8, 3.5), (1, 1.2, 1.8), "ciclico"),
    "locacao_equipamentos": Regua("Locação de equipamentos", (25, 32, 50), (2.5, 3.5, 1.5, .20), (1.3, 1.8, 3.5), (1, 1.2, 2.2)),
    "locacao_pesados": Regua("Locação de pesados e máquinas", (30, 38, 60), (3.5, 4.5, 2.5, .20), (1.1, 1.3, 2), (.8, 1, 2)),
    "locacao_leves": Regua("Locação de veículos leves", (25, 30, 45), (3.5, 4, 2.5, .20), (1.1, 1.3, 2), (.6, .8, 1.5)),
    "mobilidade": Regua("Mobilidade urbana (metrô, trens)", (20, 30, 45), (3.5, 4.5, 2.5, .25), (1, 1.3, 2.5), (.7, .9, 2), "estavel"),
    "oleo_gas_ep": Regua("Óleo e gás – E&P", (25, 35, 50), (2, 3, 1, .30), (1.5, 2, 5), (.8, 1, 2), "ciclico"),
    "papel_celulose": Regua("Papel e celulose", (20, 30, 45), (3, 4, 2, .30), (1.5, 2, 4), (1, 1.2, 2.5), "ciclico"),
    "quimicos": Regua("Química, petroquímica e embalagens", (10, 14, 22), (2.5, 3.5, 1.5, .30), (1.5, 2, 4), (1, 1.2, 2.5), "ciclico"),
    "rodovias": Regua("Rodovias (concessão)", (35, 45, 60), (4, 5, 2.5, .25), (1, 1.3, 2.5), (.7, .9, 2), "estavel"),
    "saneamento": Regua("Saneamento", (25, 32, 45), (3.5, 4.5, 2.5, .25), (1, 1.3, 2.5), (.7, .9, 2), "estavel"),   # foto: "estável" (KeyError em REGIMES)
    "saude": Regua("Saúde – hospitais, laboratórios e farma", (12, 16, 25), (3, 4, 2, .20), (1.2, 1.5, 3), (1, 1.2, 2.5)),
    "securitizadora": Regua("Securitizadora / veículo", None, None, None, None, "excluido"),
    "servicos": Regua("Serviços (consumo/indústria leve)", (10, 14, 22), (2.5, 3.5, 1.5, .20), (1.5, 2, 4), (1, 1.2, 1.8)),
    "maritimos": Regua("Serviços marítimos e offshore", (20, 25, 35), (3, 3.5, 2, .20), (1.3, 1.8, 3.5), (.9, 1.1, 1.5)),
    "tecnologia": Regua("Tecnologia e software", (12, 18, 25), (2, 3, 1, .20), (1.5, 2, 5), (1, 1.2, 2)),
    "telecom": Regua("Telecom e provedores de fibra", (30, 38, 52), (2.5, 3.5, 1.5, .20), (1.2, 1.5, 3), (.7, .9, 2)),
    "torres": Regua("Torres e infraestrutura passiva de telecom", (60, 70, 85), (5, 6, 3.5, .25), (1.1, 1.3, 2.5), (.6, .8, 1.5), "estavel"),
    "varejo_alimentar": Regua("Varejo alimentar (atacarejo/supermercados)", (6, 7, 10), (2.5, 3, 1.5, .20), (1.2, 1.5, 3), (.8, .9, 1.3)),
    "vestuario": Regua("Varejo de moda e vestuário", (8, 12, 18), (2, 3, 1, .20), (1.5, 2, 4), (1, 1.2, 1.8)),
    "varejo": Regua("Varejo não alimentar (farma, especialidades)", (6, 8, 12), (2, 3, 1, .20), (1.5, 2, 4), (1, 1.1, 1.5)),
    "incorporacao": Regua("Imobiliário – incorporação", (8, 13, 20), (2, 3, 1, .30), (1.5, 2, 4), (1.3, 1.6, 2.5), "ciclico"),
    "proteina": Regua("Proteína animal (aves, bovinos, suínos)", (5, 7, 12), (2.5, 3.5, 1.5, .30), (1.5, 2, 4), (1, 1.2, 1.8), "ciclico"),
}

# (ROL negative, ROL positive, debt increase, expense QoQ increase, profit fall).
REGIMES = {
    "padrao": (.20, .20, .20, .10, .20),
    "ciclico": (.25, .30, .25, .20, .35),
    "estavel": (.10, .15, .25, .15, .25),
}


def _normal(value):
    return " ".join("".join(
        char for char in unicodedata.normalize("NFD", str(value).strip().lower())
        if unicodedata.category(char) != "Mn").split())


# Only unambiguous explicit sector/subsector pairs. Ambiguous pairs below never
# silently select a dominant business, a holding or a securitization vehicle.
MAPA_SETOR_REGUAS = {
    ("consumo e varejo", "academia"): "academias",
    ("infraestrutura", "aeroportos"): "aeroportos",
    ("agronegocio", "insumos agricolas"): "insumos_agricolas",
    ("consumo e varejo", "educacao"): "educacao",
    ("energia", "geracao"): "energia_geracao",
    ("energia", "transmissao"): "energia_transmissao",
    ("infraestrutura", "ferrovias"): "ferrovias",
    ("financeiro", "arranjo de pagamentos"): "financeiro",
    ("industrias", "gestao de residuos"): "residuos",
    ("imobiliario", "shoppings"): "imobiliario_renda",
    ("industrias", "autopecas"): "autopecas",
    ("locacao", "equipamentos"): "locacao_equipamentos",
    ("locacao", "pesados"): "locacao_pesados",
    ("locacao", "leves"): "locacao_leves",
    ("infraestrutura", "mobilidade urbana"): "mobilidade",
    ("commodities", "papel e celulose"): "papel_celulose",
    ("commodities", "quimicos e embalagens"): "quimicos",
    ("infraestrutura", "rodovias"): "rodovias",
    ("infraestrutura", "saneamento"): "saneamento",
    ("saude", "hospital e laboratorio"): "saude",
    ("industrias", "servicos maritimos"): "maritimos",
    ("consumo e varejo", "mercado"): "varejo_alimentar",
    ("consumo e varejo", "vestuario"): "vestuario",
    ("consumo e varejo", "varejo"): "varejo",
}
PARES_AMBIGUOS = {
    ("energia", "distribuicao"), ("commodities", "oleo e gas"),
    ("infraestrutura", "provedores"), ("agronegocio", "acucar e etanol"),
    ("consumo e varejo", "servicos"), ("imobiliario", "incorporacao"),
    ("agronegocio", "avicultura"), ("agronegocio", "frigorifico"),
    ("sem setor", "sem subsetor"), ("-", "-"),
}


def seleciona_regua(setor="", subsetor="", regua=None, cnpj=None, overrides=None):
    """Resolve explicit ruler > verified exact-CNPJ override > unique CAD pair."""
    diagnostics = []
    normalized_cnpj = re.sub(r"\D", "", str(cnpj or ""))
    override = None
    if len(normalized_cnpj) == 14:
        override = next((value for key, value in (overrides or {}).items()
                         if re.sub(r"\D", "", str(key)) == normalized_cnpj), None)
    chosen = regua or override
    if chosen:
        for key, rule in REGUAS.items():
            if _normal(chosen) in (_normal(key), _normal(rule.nome)):
                return key, diagnostics
        diagnostics.append(f"Régua explícita desconhecida: {chosen}; usada régua geral.")
        return "geral", diagnostics
    pair = (_normal(setor), _normal(subsetor))
    if pair in MAPA_SETOR_REGUAS:
        return MAPA_SETOR_REGUAS[pair], diagnostics
    if pair in PARES_AMBIGUOS:
        diagnostics.append("Setor/subsetor ambíguo: informar régua explícita ou exceção por CNPJ verificado; usada régua geral.")
    else:
        diagnostics.append("Sem régua específica para o setor/subsetor; usada régua geral.")
    return "geral", diagnostics


def resolve_metadados(metadata):
    """Resolve scalar/set-valued CAD fields, abstaining on conflicting values.

    GICS labels are not interchangeable with the supplied CAD sector taxonomy.
    Explicit ruler/CNPJ inputs to ``avalia_emissor`` take precedence over these
    optional metadata fields.
    """
    metadata = {_normal(key): value for key, value in (metadata or {}).items()}
    diagnostics = []
    conflict = False

    def select(fields):
        nonlocal conflict
        candidates = {}
        for field in fields:
            raw = metadata.get(field)
            values = raw if isinstance(raw, (set, frozenset, list, tuple)) else [raw]
            for value in values:
                if value is None or _normal(value) in ("", "nan", "none", "null"):
                    continue
                normalized = (re.sub(r"\D", "", str(value))
                              if field in ("cnpj", "cnpj_emissor") else _normal(value))
                candidates.setdefault(normalized, str(value).strip())
        if len(candidates) > 1:
            conflict = True
            diagnostics.append(f"Cadastro conflitante em {'/'.join(fields)}; classificação não inferida.")
            return ""
        return next(iter(candidates.values()), "")

    result = {
        "setor": select(("setor_iam_ce", "setor_iam", "setor")),
        "subsetor": select(("subsetor_iam_ce", "subsetor_iam", "subsetor")),
        "regua": select(("regua_credito", "regua_financeira", "regua")),
        "cnpj": select(("cnpj", "cnpj_emissor")),
    }
    if not result["setor"] and metadata.get("gics_sector_name"):
        diagnostics.append("GICS não determina a régua CAD; informar setor/subsetor CAD ou régua explícita.")
    return {**result, "diagnostics": diagnostics, "conflict": conflict}


def _finite(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _ge(value, threshold):
    return value > threshold or math.isclose(value, threshold, rel_tol=1e-12, abs_tol=1e-12)


def _gt(value, threshold):
    return value > threshold and not math.isclose(value, threshold, rel_tol=1e-12, abs_tol=1e-12)


def _level(value, bounds):
    if bounds is None:
        return "nao_avaliado"
    if not _finite(value):
        return "indisponivel"
    low, attention, high = bounds
    if _gt(low, value):
        return "alerta"
    if _gt(value, high):
        return "positivo"
    if attention is not None and _ge(attention, value):
        return "atencao"
    return "neutro"


def _alert_text(name, status, metrics, variations, rule):
    labels = {
        "margem_ebitda": "Margem EBITDA trimestral",
        "cobertura_juros": "EBITDA/Despesas Financeiras trimestral",
        "liquidez_corrente": "Liquidez corrente",
        "dl_ebitda": "Dívida Líquida/EBITDA LTM",
        "rol_ltm_aa": "ROL LTM a/a",
        "divida_liquida_aa": "Dívida Líquida a/a",
        "despesas_financeiras_tt": "Despesas Financeiras t/t",
        "lucro_liquido_ltm_aa": "Lucro Líquido LTM a/a",
    }

    def number(value, suffix="x"):
        return f"{value:.2f}".replace(".", ",") + suffix

    if name in variations:
        value = number(variations[name] * 100, "%")
        fall, _, debt_rise, expense_rise, profit_fall = REGIMES[rule.regime]
        threshold = {"rol_ltm_aa": -fall, "divida_liquida_aa": debt_rise,
                     "despesas_financeiras_tt": expense_rise,
                     "lucro_liquido_ltm_aa": -profit_fall}[name]
        limits = f"alerta {'≤' if threshold < 0 else '≥'} {number(threshold * 100, '%')}"
    elif name == "dl_ebitda":
        value = number(metrics[name])
        low, high, _, trigger = rule.alavancagem
        limits = (f"alerta > {number(high)} ou alta a/a ≥ {number(trigger * 100, '%')} "
                  f"com índice > {number(low)}; atenção {number(low)}–{number(high)}")
        change = variations.get("dl_ebitda_aa")
        if _finite(change):
            value += f"; variação a/a {number(change * 100, '%')}"
    else:
        bounds = {"margem_ebitda": rule.margem,
                  "cobertura_juros": rule.cobertura,
                  "liquidez_corrente": rule.liquidez}[name]
        low, attention, _ = bounds
        suffix = "%" if name == "margem_ebitda" else "x"
        value = number(metrics[name] * (100 if suffix == "%" else 1), suffix)
        limits = f"alerta < {number(low, suffix)}"
        if attention is not None:
            limits += f"; atenção {number(low, suffix)}–{number(attention, suffix)}"
    level = "ALERTA" if status == "alerta" else "ATENÇÃO"
    return f"{level} — {rule.nome}: {labels[name]} = {value} ({limits})."


def avalia_emissor(record, setor="", subsetor="", regua=None, cnpj=None, overrides=None,
                   metadata=None):
    """Enrich an issuer record without mutating it.

    PL/EBIT/EBITDA have no supplied standalone threshold, so remain unassessed.
    Explicit ruler names or REGUAS keys resolve ambiguous CAD classifications.
    """
    resolved = resolve_metadados(metadata)
    explicit = resolve_metadados({"setor": setor, "subsetor": subsetor,
                                  "regua": regua, "cnpj": cnpj})
    setor = explicit["setor"] or resolved["setor"]
    subsetor = explicit["subsetor"] or resolved["subsetor"]
    regua = explicit["regua"] or resolved["regua"]
    cnpj = explicit["cnpj"] or resolved["cnpj"]
    key, diagnostics = seleciona_regua(setor, subsetor, regua, cnpj, overrides)
    selection_resolved = not diagnostics
    metadata_diagnostics = explicit["diagnostics"] + resolved["diagnostics"]
    if explicit["conflict"] or resolved["conflict"]:
        # A known explicit ruler or verified issuer override can resolve sector
        # conflicts, but an automatically chosen CAD pair cannot.
        explicit_key, explicit_diagnostics = seleciona_regua(regua=regua, cnpj=cnpj,
                                                             overrides=overrides)
        if not explicit_diagnostics:
            key, selection_resolved = explicit_key, True
        else:
            key, selection_resolved = "geral", False
    diagnostics = metadata_diagnostics + diagnostics
    rule = REGUAS[key]
    metrics, variations = record.get("metrics", {}), record.get("variations", {})
    signals = {
        "margem_ebitda": _level(metrics.get("margem_ebitda"),
                                tuple(value / 100 for value in rule.margem) if rule.margem else None),
        "cobertura_juros": _level(metrics.get("cobertura_juros"), rule.cobertura),
        "liquidez_corrente": _level(metrics.get("liquidez_corrente"), rule.liquidez),
    }
    leverage, change = metrics.get("dl_ebitda"), variations.get("dl_ebitda_aa")
    if rule.alavancagem is None:
        signals["dl_ebitda"] = "nao_avaliado"
    elif not _finite(leverage) or not _finite(metrics.get("ebitda_ltm")) or metrics["ebitda_ltm"] <= 0:
        signals["dl_ebitda"] = "indisponivel"
    else:
        attention, high, positive, trigger = rule.alavancagem
        if _gt(leverage, high) or (_finite(change) and _ge(change, trigger) and _gt(leverage, attention)):
            signals["dl_ebitda"] = "alerta"
        elif ((positive is not None and _gt(positive, leverage))
              or (_finite(change) and _ge(-change, trigger) and _ge(high, leverage))):
            signals["dl_ebitda"] = "positivo"
        elif _ge(leverage, attention) and _ge(high, leverage):
            signals["dl_ebitda"] = "atencao"
        else:
            signals["dl_ebitda"] = "neutro"
    for metric in ("rol_ltm", "despesas_financeiras_ltm", "lucro_liquido_ltm", "divida_liquida", "pl", "ebit_ltm", "ebitda_ltm"):
        signals[metric] = "nao_avaliado"
    variation_signals = {}
    if rule.regime != "excluido":
        fall, rise, debt_rise, expense_rise, profit_fall = REGIMES[rule.regime]
        for name, negative, positive, direction in (
            ("rol_ltm_aa", fall, rise, -1),
            ("divida_liquida_aa", debt_rise, None, 1),
            ("despesas_financeiras_tt", expense_rise, None, 1),
            ("lucro_liquido_ltm_aa", profit_fall, None, -1),
        ):
            value = variations.get(name)
            status = "indisponivel" if not _finite(value) else "neutro"
            if _finite(value):
                if _ge(value * direction, negative):
                    status = "alerta"
                elif positive is not None and _ge(value, positive):
                    status = "positivo"
            variation_signals[name] = status
    else:
        variation_signals = {name: "nao_avaliado" for name in variations}
    variation_signals["pl_aa"] = "nao_avaliado"
    if not selection_resolved:
        signals = {name: "nao_avaliado" for name in signals}
        variation_signals = {name: "nao_avaliado" for name in variation_signals}
    previous_alerts = record.get("financial_alerts", [])
    previous_classification = record.get("classification_alerts", [])
    alerts = [alert for alert in record.get("alerts", [])
              if alert not in previous_alerts and alert not in previous_classification]
    classification_alerts = ([f"Régua não avaliada: {message}" for message in diagnostics]
                             if not selection_resolved else [])
    financial_alerts = []
    for name, status in {**signals, **variation_signals}.items():
        if status in ("alerta", "atencao"):
            financial_alerts.append(_alert_text(name, status, metrics, variations, rule))
    return {**record, "ruler": key, "ruler_name": rule.nome,
            "ruler_status": "resolved" if selection_resolved else "unresolved",
            "signals": signals, "variation_signals": variation_signals,
            "alerts": alerts + financial_alerts + classification_alerts,
            "financial_alerts": financial_alerts,
            "classification_alerts": classification_alerts,
            "diagnostics": diagnostics}



# ============== DL/EBITDA direto DFP/ITR (CVM) ==============
BASE = "https://dados.cvm.gov.br/dados/CIA_ABERTA/DOC/{kind}/DADOS/{stem}.zip"
COLS = {
    "CNPJ_CIA", "DT_REFER", "VERSAO", "DT_RECEB", "DT_INI_EXERC",
    "DT_FIM_EXERC", "CD_CONTA", "DS_CONTA", "VL_CONTA", "ESCALA_MOEDA",
    "MOEDA", "ORDEM_EXERC",
}


def _text(value):
    return "".join(c for c in unicodedata.normalize("NFD", str(value).lower())
                   if unicodedata.category(c) != "Mn")


def _day(value):
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _version(value):
    try:
        number = float(value)
        return int(number) if math.isfinite(number) and number.is_integer() else None
    except (ValueError, TypeError):
        return None

VERSAO_DFP = 1                        # muda = rele as tabelas dos ZIPs DFP/ITR


def _download(url, path, headers):
    """Download publico condicional: uma tentativa, 8s de socket e 30s no total. None = 304."""
    started = time.monotonic()
    try:
        with urlopen(Request(url, headers=headers), timeout=8) as response, path.open("wb") as stream:
            while True:
                if time.monotonic() - started > 30:
                    raise TimeoutError("limite total de download excedido")
                if not (chunk := response.read(1024 * 1024)):
                    break
                stream.write(chunk)
            return dict(response.headers)
    except HTTPError as error:
        if error.code == 304:
            return None
        raise


def _zip_ok(path, member):
    try:
        with zipfile.ZipFile(path) as archive:
            return member in archive.namelist()
    except (OSError, ValueError, zipfile.BadZipFile):
        return False


def _archive(cache, kind, year, warnings):
    """ZIP DFP/ITR do ano: anos passados nao sao reverificados; o resto no maximo 1x por dia (ETag)."""
    stem = f"{kind}_cia_aberta_{year}"
    path = cache / f"{stem}.zip"
    manifest_path = path.with_suffix(".zip.public.json")
    manifest, today = le_json(manifest_path), date.today()
    exists = path.is_file() and _zip_ok(path, f"{stem}.csv")
    checked = manifest.get("checked_at") == today.isoformat()
    if exists and (year < today.year - 1 or checked):
        if manifest.get("error"):
            warnings.append(f"CVM pública {stem}: cache preservado; atualização falhou: {manifest['error']}.")
        return path
    if checked and not exists:
        warnings.append(f"CVM pública {stem}: indisponível na verificação de hoje; {manifest.get('error', 'sem arquivo')}.")
        return None
    if exists and date.fromtimestamp(path.stat().st_mtime) == today:     # baixado hoje (inclusive por outro processo)
        return path
    partial = path.with_name(path.name + "." + uuid4().hex + ".part")
    updated = {"checked_at": today.isoformat()}
    headers = {k: manifest[m] for k, m in (("If-None-Match", "etag"), ("If-Modified-Since", "last_modified"))
               if exists and manifest.get(m)}
    try:
        cache.mkdir(parents=True, exist_ok=True)
        response = _download(BASE.format(kind=kind.upper(), stem=stem), partial, headers)
        if response is not None:
            with zipfile.ZipFile(partial) as archive:
                if f"{stem}.csv" not in archive.namelist():
                    raise ValueError("metadados ausentes no ZIP")
            os.replace(partial, path)
            exists = True
            response = {k.lower(): v for k, v in response.items()}
            updated.update(etag=response.get("etag"), last_modified=response.get("last-modified"))
        elif not exists:
            raise ValueError("resposta 304 sem cache válido")
        else:
            updated.update(etag=manifest.get("etag"), last_modified=manifest.get("last_modified"))
    except (OSError, ValueError, URLError, zipfile.BadZipFile) as error:
        updated["error"] = type(error).__name__
        warnings.append(f"CVM pública {stem}: falha de download ({type(error).__name__}); "
                        + ("cache anterior preservado." if exists else "sem cache disponível."))
    finally:
        with suppress(OSError):
            partial.unlink(missing_ok=True)
        try:
            grava(manifest_path, json.dumps(updated))
        except OSError:
            warnings.append(f"CVM pública {stem}: não foi possível persistir verificação diária.")
    return path if exists else None


def _read(archive, member, wanted):
    frames = []
    with archive.open(member) as stream:
        for frame in pd.read_csv(stream, sep=";", encoding="latin-1", dtype=str,
                                 usecols=lambda col: col in COLS, chunksize=50000):
            if "CNPJ_CIA" not in frame:
                raise ValueError("CNPJ_CIA ausente")
            frame["CNPJ_CIA"] = frame["CNPJ_CIA"].str.replace(r"\D", "", regex=True)
            frames.append(frame[frame["CNPJ_CIA"].isin(wanted)])
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def _tabelas(path, wanted):
    """Gera (tabela, frame) do ZIP, so dos emissores pedidos: primeiro os metadados (tabela None), depois
    BPA/BPP/DRE/DFC_MI con/ind. Guardado ao lado do ZIP, chave = (tamanho, mtime, emissores)."""
    st = path.stat()
    chave = [VERSAO_DFP, st.st_size, st.st_mtime_ns, sorted(wanted)]
    lidos = path.with_suffix(".lidos.pkl.gz")
    salvo = None
    with suppress(Exception):
        salvo = le_pickle(lidos) if lidos.exists() else None
    if salvo and salvo.get("chave") == chave:
        yield from salvo["partes"]
        return
    partes = []
    with zipfile.ZipFile(path) as archive:
        partes.append((None, _read(archive, path.stem + ".csv", wanted)))
        yield partes[-1]
        for member in archive.namelist():
            match = re.search(r"_(BPA|BPP|DRE|DFC_MI)_(con|ind)_\d{4}\.csv$", member)
            if match:
                partes.append(((match[1], match[2]), _read(archive, member, wanted)))
                yield partes[-1]
    with suppress(OSError):
        grava_pickle(lidos, {"chave": chave, "partes": partes})


def _load(paths, wanted, cutoff, warnings):
    """A identidade da entrega (emissor, referencia, versao, tipo) vale para as quatro demonstracoes."""
    documents = {}
    for kind, path in paths:
        try:
            partes = _tabelas(path, wanted)
            receipts, unknown = {}, 0
            for row in next(partes)[1].to_dict("records"):
                reference, received = _day(row.get("DT_REFER")), _day(row.get("DT_RECEB"))
                version = _version(row.get("VERSAO"))
                if reference and received and version is not None and reference <= received <= cutoff:
                    receipts.setdefault((row["CNPJ_CIA"], reference, version), set()).add(received)
                elif reference and reference <= cutoff and (received is None or received < reference):
                    unknown += 1
            if unknown:
                warnings.append(f"CVM pública {path.name}: {unknown} documento(s) sem DT_RECEB "
                                "comprovado/inconsistente; DT_REFER não comprova divulgação.")
            local = {}
            for key, values in receipts.items():
                if len(values) != 1:
                    warnings.append(f"CVM pública {path.name}: entrega conflitante para "
                                    f"{key[0]} em {key[1]}, versão {key[2]}; documento ignorado.")
                    continue
                local[key] = documents.setdefault((*key, kind), {
                    "issuer": key[0], "reference": key[1], "version": key[2], "kind": kind,
                    "received": next(iter(values)), "path": str(path), "tables": {}})
            for tabela, frame in partes:
                for row in frame.to_dict("records"):
                    document = local.get((row["CNPJ_CIA"], _day(row.get("DT_REFER")), _version(row.get("VERSAO"))))
                    if document is not None:
                        document["tables"].setdefault(tabela, []).append(row)
        except (OSError, KeyError, ValueError, zipfile.BadZipFile, EOFError) as error:
            warnings.append(f"CVM pública {path.name}: leitura incompleta ({type(error).__name__}); "
                            "documentos identificados permanecem sem indicador quando incompletos.")
    return list(documents.values())

def _rank(document):
    return (document["reference"], document["version"], document["received"],
            document["kind"] == "dfp")


def _number(row):
    try:
        value = float(row.get("VL_CONTA"))
    except (ValueError, TypeError):
        return None
    scale = _text(row.get("ESCALA_MOEDA", "")).strip()
    currency = _text(row.get("MOEDA", "real")).strip()
    if scale not in ("mil", "unidade") or currency not in ("real", "reais", "r$"):
        return None
    value *= 1000 if scale == "mil" else 1
    return value if math.isfinite(value) else None


def _one(rows, code):
    selected = [row for row in rows if row.get("CD_CONTA") == code]
    values = {_number(row) for row in selected}
    return next(iter(values)) if len(values) == 1 and None not in values else None


def _flow(document, basis, start, end, diagnostics=None):
    def unavailable(reason):
        if diagnostics is not None:
            diagnostics.append(f"{start}..{end}: {reason}")
        return None

    def period(statement):
        return [row for row in document["tables"].get((statement, basis), [])
                if _day(row.get("DT_INI_EXERC")) == start
                and _day(row.get("DT_FIM_EXERC")) == end]
    dre, dfc = period("DRE"), period("DFC_MI")
    ebit = _one(dre, "3.05")
    if ebit is None:
        return unavailable("DRE 3.05 ausente, conflitante ou com escala/moeda invalida")
    da = []
    for row in dfc:
        code = str(row.get("CD_CONTA", ""))
        description = _text(row.get("DS_CONTA", ""))
        if (not re.fullmatch(r"6\.01\.01(?:\.\d+)*", code)
                or not re.search(r"deprecia|amortiza|exaust", description)):
            continue
        if re.search(r"impai|recuperab|provis|perda|baixa", description):
            return unavailable(
                f"DFC {code}: D&A agregado a perdas/provisoes; valor isolado nao informado")
        financing_description = re.sub(r"\bnao\s+financeir[oa]s?\b", "", description)
        if re.search(
                r"juros|custo.*transa|desagio|agio|financ|emprestimo|debentur|capta|"
                r"(?:custo|despesa|gasto).*(?:emis|coloca)", financing_description):
            continue
        da.append(row)
    codes = {row["CD_CONTA"] for row in da}
    # A reported D&A parent replaces its descendants, never adds to them.
    leaves = {code for code in codes if not any(code.startswith(parent + ".") for parent in codes)}
    selected = [row for row in da if row["CD_CONTA"] in leaves]
    rou_only = (r"^\s*(?:depreciacao|amortizacao)(?:\s+e\s+(?:depreciacao|amortizacao))?"
                r"\s+(?:de\s+)?(?:ativos?\s+(?:de\s+)?)?(?:direitos?\s+de\s+uso|arrendamento)")
    if selected and all(re.search(rou_only, _text(row.get("DS_CONTA", ""))) for row in selected):
        # ROU-only disclosures do not establish total operating depreciation.
        return unavailable("DFC informa somente D&A de direito de uso, sem D&A operacional total")
    amounts = [_one(da, code) for code in leaves]
    if not amounts:
        return unavailable("D&A operacional ausente na DFC 6.01.01.xx do periodo")
    if any(value is None for value in amounts):
        return unavailable("D&A conflitante ou com valor/escala/moeda invalida na DFC")
    depreciation = sum(amounts)
    if depreciation < 0:
        return unavailable("D&A operacional negativo na DFC")
    return ebit, depreciation


def _month_after(start, months):
    month = start.year * 12 + start.month - 1 + months
    return date(month // 12, month % 12 + 1, 1)


def _fiscal_start(document, documents, basis, *, validate_annual=True):
    reference = document["reference"]
    starts = {_day(row.get("DT_INI_EXERC"))
              for row in document["tables"].get(("DRE", basis), [])
              if row.get("CD_CONTA") == "3.05"
              and _day(row.get("DT_FIM_EXERC")) == reference
              and _text(row.get("ORDEM_EXERC")) == "ultimo"}
    if not starts or None in starts:
        return None
    start = min(starts)
    if start.day != 1 or start > reference:
        return None
    if document["kind"] == "dfp":
        return start if _month_after(start, 12) - timedelta(days=1) == reference else None
    annuals = [doc for doc in documents if doc["issuer"] == document["issuer"]
               and doc["kind"] == "dfp" and doc["reference"] < reference]
    if annuals:
        annual = max(annuals, key=_rank)
        expected = annual["reference"] + timedelta(days=1)
        if start != expected or reference >= _month_after(start, 12):
            return None
        # A newer incomplete annual revision must not be repaired from an older one.
        if validate_annual and _fiscal_start(annual, [], basis) is None:
            return None
    elif start != date(reference.year, 1, 1):
        return None
    return start


def _calculate(latest, documents, basis, details=None):
    documents = [doc for doc in documents if doc["issuer"] == latest["issuer"]]
    if _year_basis(documents, latest["reference"].year) != basis:
        return None, "base incompatível com a escolha anual consolidado/individual"
    reference = latest["reference"]
    tables = latest["tables"]
    def trace(document, start, end, flow, label):
        if details is not None:
            details.setdefault("bridge_sources", []).append(
                f"{label} {start}..{end}: {document['kind'].upper()} "
                f"ref={document['reference']}, entrega={document['received']}, "
                f"versão={document['version']}, BASE_DF={basis}, "
                f"EBIT={flow[0]:.2f} BRL, D&A={flow[1]:.2f} BRL, "
                f"cache={document['path']}"
            )
    def balance(statement):
        return [row for row in tables.get((statement, basis), [])
                if _text(row.get("ORDEM_EXERC")) == "ultimo"
                and _day(row.get("DT_FIM_EXERC")) == reference]
    bpa, bpp = balance("BPA"), balance("BPP")
    accounts = [_one(bpp, "2.01.04"), _one(bpp, "2.02.01"),
                _one(bpa, "1.01.01")]
    if any(value is None for value in accounts):
        return None, "contas de dívida/caixa ausentes, conflitantes ou escala/moeda não suportada"
    if details is not None:
        details.update(divida_bruta=accounts[0] + accounts[1], caixa=accounts[2])
        details["divida_liquida"] = details["divida_bruta"] - details["caixa"]
    start = _fiscal_start(latest, documents, basis)
    if start is None:
        return None, "exercício não-calendário ou período YTD não comprovado"
    flow_errors = []
    current = _flow(latest, basis, start, reference, flow_errors)
    if current is None:
        return None, "EBIT/D&A YTD incompleto: " + "; ".join(flow_errors)
    trace(latest, start, reference, current, "YTD atual (+)")
    if latest["kind"] == "dfp":
        ebit, da = current
    else:
        previous_start = start.replace(year=start.year - 1)
        try:
            previous_end = reference.replace(year=reference.year - 1)
        except ValueError:
            return None, "limites de exercício não suportados"
        def historical(end, annual=False):
            if _year_basis(documents, end.year) != basis:
                flow_errors.append(f"{previous_start}..{end}: base consolidado/individual incompativel")
                return None
            candidates = []
            for doc in documents:
                if annual and (doc["kind"] != "dfp" or doc["reference"] != end):
                    continue
                rows = doc["tables"].get(("DRE", basis), [])
                if doc["reference"] == end or any(
                        _day(row.get("DT_INI_EXERC")) == previous_start
                        and _day(row.get("DT_FIM_EXERC")) == end for row in rows):
                    candidates.append(doc)
            if not candidates:
                flow_errors.append(f"{previous_start}..{end}: demonstracao historica ausente")
                return None
            selected = max(candidates, key=_rank)
            flow = _flow(selected, basis, previous_start, end, flow_errors)
            if flow is not None:
                trace(selected, previous_start, end, flow,
                      "FY anterior (+)" if annual else "YTD anterior (−)")
            return flow
        fy = historical(start - timedelta(days=1), annual=True)
        previous = historical(previous_end)
        if fy is None or previous is None:
            return None, ("EBIT/D&A LTM incompleto (YTD + exercício anterior − YTD anterior): "
                          + "; ".join(flow_errors))
        ebit = current[0] + fy[0] - previous[0]
        da = current[1] + fy[1] - previous[1]
    ebitda = ebit + da
    if details is not None and all(math.isfinite(value) for value in (ebit, da, ebitda)):
        details.update(ebit_ltm=ebit, da_ltm=da, ebitda_ltm=ebitda)
    if not math.isfinite(ebitda) or ebitda <= 0 or da < 0:
        return None, "EBITDA LTM não positivo/incompleto"
    value = (accounts[0] + accounts[1] - accounts[2]) / ebitda
    return (value, None) if math.isfinite(value) else (None, "razão não finita")


def _year_basis(documents, year):
    """A single basis for the entire fiscal year, not a per-filing fallback."""
    return "con" if any(doc["reference"].year == year
                        and any(key[1] == "con" and rows
                                for key, rows in doc["tables"].items())
                        for doc in documents) else "ind"


def calcula_indicadores(latest, documents):
    """Return BRL metrics, quarter ratios and strict LTM from delivered filings.

    ``documents`` must already be filtered to the requested disclosure cutoff
    (as in ``le_cvm_direto``). All history belongs to this exact CNPJ. No older
    filing repairs missing accounts of a newer filing.
    """
    documents = [doc for doc in documents if doc["issuer"] == latest["issuer"]
                 and doc["reference"] <= latest["reference"]]
    reference = latest["reference"]
    basis = _year_basis(documents, reference.year)
    reasons = {}

    def period(doc, start, end):
        chosen = _year_basis(documents, end.year)
        if chosen != basis:
            return {}
        dre = [row for row in doc["tables"].get(("DRE", basis), [])
               if _day(row.get("DT_INI_EXERC")) == start
               and _day(row.get("DT_FIM_EXERC")) == end]
        starts = {_day(row.get("DT_INI_EXERC"))
                  for row in doc["tables"].get(("DRE", basis), [])
                  if _day(row.get("DT_FIM_EXERC")) == end
                  and _text(row.get("ORDEM_EXERC")) == "ultimo"}
        if start.month == 1 and starts and (None in starts or min(starts) != start):
            return {}
        flow = _flow(doc, basis, start, end)
        result = {name: _one(dre, code) for name, code in (
            ("ebit", "3.05"), ("rol", "3.01"), ("despesas_financeiras", "3.06.02"),
            ("lucro_liquido", "3.11"))}
        result["ebitda"] = sum(flow) if flow else None
        result["da"] = flow[1] if flow else None
        return {key: value if value is None or math.isfinite(value) else None
                for key, value in result.items()}

    def at(end):
        candidates = [doc for doc in documents if doc["reference"] == end]
        return max(candidates, key=_rank) if candidates else None

    def flow_at(start, end, annual=False):
        candidates = [
            doc for doc in documents
            if (not annual or (doc["kind"] == "dfp" and doc["reference"] == end))
            and (doc["reference"] == end or any(
                _day(row.get("DT_INI_EXERC")) == start
                and _day(row.get("DT_FIM_EXERC")) == end
                for row in doc["tables"].get(("DRE", basis), [])))]
        return period(max(candidates, key=_rank), start, end) if candidates else {}

    def combine(parts, signs):
        keys = ("ebit", "ebitda", "da", "rol", "despesas_financeiras", "lucro_liquido")
        return {key: (sum(part[key] * sign for part, sign in zip(parts, signs))
                      if all(part.get(key) is not None for part in parts) else None)
                for key in keys}

    def snapshot(end, doc=None):
        doc = doc or at(end)
        if doc is None or _year_basis(documents, end.year) != basis:
            return {}
        start = _fiscal_start(doc, documents, basis, validate_annual=False)
        if start is None:
            return {}
        months = (end.year - start.year) * 12 + end.month - start.month + 1
        if months not in (3, 6, 9, 12) or end != _month_after(start, months) - timedelta(days=1):
            return {}
        current = period(doc, start, end)
        if months == 3:
            quarter = current
        else:
            quarter_start = _month_after(start, months - 3)
            previous_end = quarter_start - timedelta(days=1)
            prior = flow_at(start, previous_end)
            quarter = combine([current, prior], [1, -1])
            if current and doc["kind"] != "dfp":
                direct = period(doc, quarter_start, end)
                quarter = {key: direct.get(key) if direct.get(key) is not None else value
                           for key, value in quarter.items()}
        if doc["kind"] == "dfp":
            ltm = current
        elif _fiscal_start(doc, documents, basis) is not None:
            prior_end = end.replace(year=end.year - 1)
            annual_end = start - timedelta(days=1)
            prior_start = start.replace(year=start.year - 1)
            annual_flow = flow_at(prior_start, annual_end, annual=True)
            prior_flow = flow_at(prior_start, prior_end)
            ltm = combine([current, annual_flow, prior_flow], [1, 1, -1])
        else:
            ltm = {}
        result = {key + "_ltm": value for key, value in ltm.items()}
        result.update({key + "_trimestre": value for key, value in quarter.items()})

        def balance(statement, code):
            rows = [row for row in doc["tables"].get((statement, basis), [])
                    if _day(row.get("DT_FIM_EXERC")) == end
                    and _text(row.get("ORDEM_EXERC")) == "ultimo"]
            return _one(rows, code)

        cp, lp, cash = (balance("BPP", "2.01.04"), balance("BPP", "2.02.01"),
                        balance("BPA", "1.01.01"))
        result.update(caixa=cash, divida_bruta=cp + lp if cp is not None and lp is not None else None,
                      pl=balance("BPP", "2.03"))
        result["divida_liquida"] = (cp + lp - cash
                                    if all(v is not None for v in (cp, lp, cash)) else None)

        def ratio(numerator, denominator):
            if (numerator is None or denominator is None or denominator <= 0
                    or not math.isfinite(numerator) or not math.isfinite(denominator)):
                return None
            return numerator / denominator

        result["liquidez_corrente"] = ratio(balance("BPA", "1.01"), balance("BPP", "2.01"))
        result["margem_ebitda"] = ratio(quarter.get("ebitda"), quarter.get("rol"))
        expense = quarter.get("despesas_financeiras")
        result["cobertura_juros"] = ratio(quarter.get("ebitda"), abs(expense) if expense is not None else None)
        result["dl_ebitda"] = ratio(result["divida_liquida"], ltm.get("ebitda"))
        for key in ("ebitda", "da"):
            if ltm.get("da") is not None and ltm["da"] < 0:
                result[key + "_ltm"] = None
                result["dl_ebitda"] = None
            if quarter.get("da") is not None and quarter["da"] < 0:
                result[key + "_trimestre"] = None
                result["margem_ebitda"] = result["cobertura_juros"] = None
        return {key: value if value is None or math.isfinite(value) else None
                for key, value in result.items()}

    metric_names = (
        "ebit", "ebitda", "da", "rol", "despesas_financeiras", "lucro_liquido")
    metrics = {name + suffix: None for name in metric_names
               for suffix in ("_ltm", "_trimestre")}
    metrics.update({name: None for name in (
        "caixa", "divida_bruta", "pl", "divida_liquida", "liquidez_corrente",
        "margem_ebitda", "cobertura_juros", "dl_ebitda")})
    metrics.update(snapshot(reference, latest))
    previous_year = snapshot(reference.replace(year=reference.year - 1))
    quarter_start = date(reference.year, ((reference.month - 1) // 3) * 3 + 1, 1)
    previous_quarter = snapshot(date.fromordinal(quarter_start.toordinal() - 1))
    variations = {}
    for key in ("rol_ltm", "pl", "divida_liquida", "lucro_liquido_ltm", "dl_ebitda"):
        current, previous = metrics.get(key), previous_year.get(key)
        variations[key + "_aa"] = ((current / previous - 1)
                                   if current is not None and previous is not None and previous > 0 else None)
    current = metrics.get("despesas_financeiras_trimestre")
    previous = previous_quarter.get("despesas_financeiras_trimestre")
    variations["despesas_financeiras_tt"] = (abs(current) / abs(previous) - 1
                                             if current is not None and previous is not None and previous != 0 else None)
    variations = {key: value if value is None or math.isfinite(value) else None
                  for key, value in variations.items()}
    for key, value in metrics.items():
        if value is None:
            reasons[key] = "contas/períodos incompletos, base anual incompatível ou denominador não positivo"
    alerts = (["Demonstrações individuais: não há consolidado entregue para o exercício inteiro."]
              if basis == "ind" else [])
    return {"metrics": metrics, "variations": variations, "basis": basis,
            "alerts": alerts, "metric_reasons": reasons}


def le_cvm_direto(wanted, cutoff, cache):
    warnings, paths = [], []
    # anos extras sustentam a comparacao LTM a/a, inclusive antes da entrega do anual mais recente
    for kind, years in (("itr", range(cutoff.year, cutoff.year - 3, -1)), ("dfp", range(cutoff.year, cutoff.year - 4, -1))):
        for year in years:
            try:
                path = _archive(cache, kind, year, warnings)
            except OSError as error:
                warnings.append(f"CVM pública {kind}/{year}: cache inacessível "
                                f"({type(error).__name__}); sem inferência de dívida zero.")
                path = None
            if path is not None:
                paths.append((kind, path))
    por_emissor = defaultdict(list)
    for doc in _load(paths, wanted, cutoff, warnings):
        por_emissor[doc["issuer"]].append(doc)
    issuers = {}
    for issuer in sorted(wanted):
        docs = [doc for doc in por_emissor[issuer] if doc["received"] <= cutoff]
        if not docs:
            continue
        latest = max(docs, key=_rank)
        details = {}
        basis = _year_basis(docs, latest["reference"].year)
        value, reason = (_calculate(latest, docs, basis, details) if latest["tables"]
                         else (None, "demonstrações da última entrega ausentes"))
        if reason:
            warnings.append(f"{issuer}: CVM pública {latest['reference']}: {reason}; sem backfill.")
        components = "; ".join(
            f"{label}={details[key]:.2f} BRL" if key in details else f"{label}=indisponível"
            for key, label in (("divida_bruta", "dívida bruta"), ("caixa", "caixa"), ("ebit_ltm", "EBIT LTM"),
                               ("da_ltm", "D&A LTM"), ("ebitda_ltm", "EBITDA LTM")))
        issuers[issuer] = {
            **calcula_indicadores(latest, docs), "reason": reason,
            "value": value, "date": latest["reference"].isoformat(),
            "source": ("CVM pública DFP/ITR direta | "
                       + BASE.format(kind=latest["kind"].upper(),
                                     stem=f"{latest['kind']}_cia_aberta_{latest['reference'].year}")
                       + f" (cache {latest['path']}) | BASE_DF={basis}; "
                       f"entrega={latest['received']}; versão={latest['version']} | "
                       "DL=(2.01.04 + 2.02.01 - 1.01.01); EBITDA LTM=DRE 3.05 + D&A DFC_MI 6.01.01.xx"
                       + " | " + components
                       + (" | ponte LTM: " + " / ".join(details["bridge_sources"]) if details.get("bridge_sources") else "")
                       + (f" | indisponível: {reason}" if reason else "")),
        }
    return {"issuers": issuers, "warnings": warnings}


def _cnpj14(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9./\-\s]+", value.strip()):
        return None
    d = _digitos(value.strip())
    return d if len(d) == 14 and set(d) != {"0"} else None


def le_alavancagem_emissores(cnpjs, base):
    """{'issuers': {cnpj: {value, date, source, ...}}, 'warnings': []} so pelo calculo direto CVM DFP/ITR:
    (2.01.04 + 2.02.01 - 1.01.01) / (3.05 + D&A LTM), entregas ate `base` inclusive."""
    cutoff = pd.Timestamp(base).date()
    ids = [_cnpj14(c) for c in cnpjs]
    wanted = set(ids) - {None}
    warnings = [f"{ids.count(None)} CNPJ(s) de emissor inválido(s) ignorado(s)."] if None in ids else []
    result = {"issuers": {}, "warnings": warnings}
    if not wanted:
        return result
    direct = le_cvm_direto(wanted, cutoff, CACHE_DOCUMENTOS)
    result["issuers"].update(direct["issuers"])
    warnings.extend(direct["warnings"])
    faltam = wanted - direct["issuers"].keys()
    if faltam:
        warnings.append(f"{len(faltam)} emissor(es) sem demonstracoes CVM com entrega comprovada; "
                        "sem indicador alternativo de metodologia diferente da formula "
                        "(2.01.04 + 2.02.01 - 1.01.01) / (3.05 + D&A LTM).")
    return result


# ============================== REFERENCIA PUBLICA (ref/) ==============================
# Tabelas publicas geradas por ref/atualizar_referencia.py (SND, B3, CVM, ANBIMA): universo de debentures com o CNPJ do
# emissor, DL/EBITDA dos emissores (CVM DFP/ITR), grupo/setor e o universo de fundos de credito com retornos.
# O painel so LE estes arquivos. A checagem diaria (no maximo 1 request por dia, em segundo plano) so dispara o
# atualizador incremental, que grava o delta em <cache>/ref (nunca no repo) para a proxima execucao.
REF_ARQS = {"deb": "debentures.csv.gz", "fin": "emissores_financeiros.csv.gz", "gs": "emissores_grupo_setor.csv.gz",
            "fu": "fundos_universo.csv.gz", "fr": "fundos_retornos.csv.gz"}
REF_COLS = {
    "deb": ("codigo", "emissor", "cnpj_emissor", "cnpj_confianca", "setor_grupo", "visto_em"),
    "fin": ("cnpj_emissor", "emissor", "periodo", "entrega", "dl_ebitda", "ebitda_negativo", "plano_padrao",
            "usa_demonstracoes_controlador", "nome_demonstracoes"),
    "gs": ("cnpj_emissor", "grupo_economico", "setor", "confianca_grupo", "confianca_setor"),
    "fu": ("cnpj_classe", "nome", "gestor", "pl", "previdencia", "pct_credito_privado"),
    "fr": ("cnpj_classe", "data_base", "ret_1m", "ret_3m", "ret_6m", "ret_12m", "ret_24m", "vol_12m",
           "max_drawdown_12m", "salto_cota_24m"),
}
REF_MANIF = {"deb": "debentures_manifest.json", "fin": "emissores_manifest.json", "fu": "fundos_manifest.json"}
REF_URL_CHECK = "https://dados.cvm.gov.br/dados/CIA_ABERTA/DOC/{}/DADOS/"   # listagem DFP/ITR (datas dos zips)
REF_LEV_MUDOU = 0.1                    # |delta DL/EBITDA| (x) que entra na lista "DL/EBITDA alterados"
REF_CHECK = {}                         # resultado da checagem em segundo plano (thread)


def _ref_gravando():
    """Atualizador em segundo plano gravando no delta local (trava com menos de 3 h)."""
    trava = REF_LOCAL / ".atualizando"
    return trava.exists() and time.time() - trava.stat().st_mtime < 3 * 3600


def ref_arquivo(nome):
    """Copia mais nova entre o repo (ref/) e o delta local (<cache>/ref). Atualizador gravando no delta: usa o repo."""
    gravando = _ref_gravando()
    cands = [p for p in (REF_LOCAL / nome, REF_DIR / nome) if p.exists() and not (gravando and p.parent == REF_LOCAL)]
    return max(cands, key=lambda p: p.stat().st_mtime_ns) if cands else None


def le_referencia():
    """{chave: DataFrame de str} das tabelas de ref/ + manifestos. Sem a pasta: {} e o painel segue como antes."""
    t0 = time.perf_counter()
    ref = {"tabelas": {}, "manifestos": {}, "origem": {}}
    for k, nome in REF_ARQS.items():
        p = ref_arquivo(nome)
        if p is None:
            continue
        cols = set(REF_COLS[k])
        try:
            ref["tabelas"][k] = pd.read_csv(p, dtype=str, keep_default_na=False, usecols=lambda c: c in cols)
        except (OSError, ValueError, EOFError, zipfile.BadZipFile, gzip.BadGzipFile) as erro:
            log(f"ATENCAO: referencia {p} ilegivel ({type(erro).__name__}: {erro}); " + ("usando a do repo." if p.parent == REF_LOCAL and (REF_DIR / nome).exists() else "ignorada."))
            if p.parent != REF_LOCAL or not (REF_DIR / nome).exists():
                continue
            p = REF_DIR / nome                                    # delta local quebrado (atualizador interrompido): repo
            with suppress(OSError, ValueError, EOFError, zipfile.BadZipFile, gzip.BadGzipFile):
                ref["tabelas"][k] = pd.read_csv(p, dtype=str, keep_default_na=False, usecols=lambda c: c in cols)
            if k not in ref["tabelas"]:
                continue
        ref["origem"][nome] = ("local " if p.parent == REF_LOCAL else "repo ") + date.fromtimestamp(p.stat().st_mtime).isoformat()
    for k, nome in REF_MANIF.items():
        p = ref_arquivo(nome)
        with suppress(OSError, ValueError, AttributeError):
            if p is not None:
                ref["manifestos"][k] = json.loads(p.read_text(encoding="utf-8"))
    if ref["tabelas"]:
        log(f"Referencia ref/: {', '.join(f'{k} {len(v):,}' for k, v in ref['tabelas'].items())} linhas "
            f"({time.perf_counter() - t0:.2f}s)")
    else:
        log(f"ATENCAO: sem referencia publica em {REF_DIR}; visoes de risco por emissor/fundo do mercado ficam vazias.")
    return ref


def ref_emissores(ref, confiancas=("alta", "media")):
    """codigo -> CNPJ do emissor (SND x B3) com a confianca pedida."""
    d = ref["tabelas"].get("deb")
    if d is None:
        return {}
    d = d[d.cnpj_confianca.isin(confiancas) & d.cnpj_emissor.str.fullmatch(r"\d{14}")]
    return dict(zip(d.codigo.str.upper(), d.cnpj_emissor))


def ref_alavancagem(ref):
    """CNPJ -> [DL/EBITDA ultimo, periodo, DL/EBITDA anterior, periodo anterior, nome, avisos]. EBITDA negativo e
    banco/seguradora (plano de contas nao padrao): valor None e aviso. Calculado 1x por leitura (memo em ref)."""
    if "_lev" in ref:
        return ref["_lev"]
    f = ref["tabelas"].get("fin")
    if f is None or f.empty:
        ref["_lev"] = {}
        return {}
    v = pd.to_numeric(f.dl_ebitda, errors="coerce")
    f = f.assign(v=v.where(f.ebitda_negativo.ne("True") & f.plano_padrao.ne("False") & np.isfinite(v)).round(3))
    f = f.sort_values(["cnpj_emissor", "periodo"], kind="stable")
    u = f.drop_duplicates("cnpj_emissor", keep="last")
    p0 = f.drop(u.index).drop_duplicates("cnpj_emissor", keep="last").set_index("cnpj_emissor")
    av = (np.where(u.ebitda_negativo.eq("True"), "EBITDA negativo; ", "")
          + np.where(u.plano_padrao.eq("False"), "plano de contas nao padrao (banco/seguradora); ", "")
          + np.where(u.usa_demonstracoes_controlador.eq("True"), "demonstracoes do controlador: " + u.nome_demonstracoes, ""))
    nn = lambda x: None if x != x else float(x)
    v0, per0 = p0.v.to_dict(), p0.periodo.to_dict()
    ref["_lev"] = {c: [nn(x), per, nn(v0.get(c, np.nan)), per0.get(c, ""), nome, a.strip("; ")]
                   for c, x, per, nome, a in zip(u.cnpj_emissor, u.v, u.periodo, u.emissor, av)}
    return ref["_lev"]


def aplica_referencia_classificacao(cad, cods, ref):
    """Preenche grupo/setor vazios pelo CNPJ do emissor na referencia (grupo/setor CVM). Nao troca o que o cadastro
    ja tem; o JSON do usuario (classificacao_ativos_usuario.json), aplicado depois, continua mandando."""
    em, gs = ref_emissores(ref, ("alta", "media", "conflito", "baixa")), ref["tabelas"].get("gs")
    if not em or gs is None:
        return 0
    gs = gs.set_index("cnpj_emissor")
    deb = ref["tabelas"]["deb"].set_index("codigo")
    n = 0
    for codigo in sorted(set(cods)):
        if tipo_codigo(codigo) != "ok":
            continue
        cnpj = em.get(codigo.upper())
        if not cnpj:
            continue
        k = cad.get(codigo)
        if k is None:
            k = cad[codigo] = {"raw": {}, "grupo": "", "setor": "", "fg": "", "fs": ""}
        g = gs.loc[cnpj] if cnpj in gs.index else None
        grupo = txt(g.grupo_economico) if g is not None else ""
        setor = (txt(g.setor) if g is not None else "") or (txt(deb.at[codigo, "setor_grupo"]) if codigo in deb.index else "")
        mudou = False
        if not k.get("grupo") and grupo:
            k["grupo"], k["fg"], mudou = grupo, "ref CVM", True
        if not k.get("setor") and setor:
            k["setor"], k["fs"], mudou = setor, "ref CVM", True
        n += mudou
    if n:
        log(f"  referencia: grupo/setor preenchidos em {n} codigos sem classificacao no cadastro")
    return n


def _fundos_ref(ref, cnpjs):
    """Retornos (fracao -> %) e cadastro do universo de fundos de credito da referencia, so dos CNPJs pedidos."""
    fr, fu = ref["tabelas"].get("fr"), ref["tabelas"].get("fu")
    cnpjs = {canonical_cnpj(c) for c in cnpjs} - {""}
    out_r, out_u, data = {}, {}, ""
    if fr is not None and not fr.empty:
        fr = fr.assign(c=fr.cnpj_classe.map(canonical_cnpj))
        fr = fr[fr.c.isin(cnpjs)]
        pct = lambda v: rnd(num(v) * 100, 4) if np.isfinite(num(v)) else None
        for r in fr.itertuples(index=False):
            out_r[r.c] = [pct(r.ret_1m), pct(r.ret_3m), pct(r.ret_6m), pct(r.ret_12m), pct(r.ret_24m), pct(r.vol_12m),
                          pct(r.max_drawdown_12m), r.salto_cota_24m == "True"]
        data = max(fr.data_base, default="")
    if fu is not None and not fu.empty:
        fu = fu.assign(c=fu.cnpj_classe.map(canonical_cnpj))
        for r in fu[fu.c.isin(cnpjs)].itertuples(index=False):
            out_u[r.c] = [r.nome, r.gestor, rnd(num(r.pl) / 1e6, 1) if np.isfinite(num(r.pl)) else None,
                          r.previdencia == "True", rnd(num(r.pct_credito_privado) * 100, 1) if np.isfinite(num(r.pct_credito_privado)) else None]
    return out_r, out_u, data


def payload_risco(ref, codigos, cnpjs_fundos, credito):
    """Chave aditiva RK: DL/EBITDA da referencia por emissor, codigo -> CNPJ quando o painel nao tem, retornos dos fundos."""
    em = ref_emissores(ref)
    lev = ref_alavancagem(ref)
    ac = {}
    for c in codigos:
        if tipo_codigo(c) not in ("ok", "comp") or c in credito.get("assets", {}):
            continue
        ids = {em.get(p.strip().upper()) for p in c.split("/")}
        if len(ids) == 1 and None not in ids:
            ac[c] = ids.pop()
    usados = set(ac.values()) | set(credito.get("assets", {}).values())
    fr, fu, data = _fundos_ref(ref, cnpjs_fundos)
    return {"lev": {c: v for c, v in lev.items() if c in usados}, "ac": ac, "fr": fr, "fu": fu, "dt": data}


def _ref_assinatura():
    return {n: [p.stat().st_size, p.stat().st_mtime_ns] for n in REF_ARQS.values() if (p := ref_arquivo(n))}


def _checa_listagem():
    """Thread: 1 GET curto na listagem DFP/ITR da CVM (datas dos zips do ano). Sem rede: anota e sai."""
    ano = date.today().year
    try:
        sig = {}
        for kind in ("ITR", "DFP"):
            r = requests.get(REF_URL_CHECK.format(kind), timeout=(3, 5), headers={"User-Agent": "paineis-credito/ref"})
            r.raise_for_status()
            sig[kind] = re.findall(rf"{kind.lower()}_cia_aberta_{ano}\.zip</a>\s+(\d{{2}}-\w{{3}}-\d{{4}} \d{{2}}:\d{{2}})", r.text)[:1]
        REF_CHECK.update(ok=True, sig=sig)
    except Exception as erro:                                     # noqa: BLE001 (checagem opcional; nunca derruba)
        REF_CHECK.update(ok=False, erro=type(erro).__name__ + (f" {erro.response.status_code}" if getattr(erro, "response", None) is not None else ""))


def ref_inicia_checagem():
    """No maximo 1x por dia (marcada no inicio); PEERS_REF_AUTO=0 desliga. Nao espera: roda em thread daemon."""
    import threading
    REF_CHECK.clear()
    estado = le_json(REF_ESTADO) if REF_ESTADO.exists() else {}
    hoje = date.today().isoformat()
    if os.environ.get("PEERS_REF_AUTO", "1") == "0":
        REF_CHECK.update(pulada="desligada (PEERS_REF_AUTO=0)")
    elif estado.get("checagem", {}).get("dia") == hoje:
        REF_CHECK.update(pulada=f"já feita hoje ({estado['checagem'].get('resultado', '')})")
    else:
        t = threading.Thread(target=_checa_listagem, daemon=True, name="ref-checagem")
        t.start()
        REF_CHECK["thread"] = t
    return estado


def _dispara_atualizador(partes):
    """Atualizador incremental em processo separado (nao espera); grava o delta em <cache>/ref."""
    script = REF_DIR / "atualizar_referencia.py"
    if not script.exists():
        return "atualizar_referencia.py ausente"
    REF_LOCAL.mkdir(parents=True, exist_ok=True)
    trava = REF_LOCAL / ".atualizando"
    if trava.exists() and time.time() - trava.stat().st_mtime < 3 * 3600:
        return "atualizador já em andamento"
    import subprocess
    flags = (getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)) if os.name == "nt" else 0
    with open(REF_LOCAL / "atualizacao.log", "ab") as saida:
        subprocess.Popen([sys.executable, str(script), "--saida", str(REF_LOCAL), "--so", ",".join(partes)],
                         stdout=saida, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, close_fds=True,
                         creationflags=flags, start_new_session=os.name != "nt")
    return "atualizador incremental disparado em segundo plano (" + ", ".join(partes) + ")"


def ref_finaliza(ref, estado, snd_codigos, mes_cda):
    """Mudancas desde a ultima leitura (local, sem rede) + resultado da checagem diaria. Grava o estado e devolve a
    chave aditiva REF do payload. Nunca espera a thread: se ainda nao voltou, fica para amanha."""
    hoje = date.today().isoformat()
    deb, lev = ref["tabelas"].get("deb"), ref_alavancagem(ref)
    codigos = sorted(deb.codigo.str.upper()) if deb is not None else []
    assinatura = _ref_assinatura()
    foto = estado.get("foto")
    mud = estado.get("mudancas") or {}
    if codigos and not _ref_gravando() and (foto is None or foto.get("assinatura") != assinatura):   # gravando: foto fica p/ depois
        if foto is not None:
            antes = set(foto.get("codigos", []))
            novas = [c for c in codigos if c not in antes]
            nomes = dict(zip(deb.codigo.str.upper(), deb.emissor)) if deb is not None else {}
            alt = []
            for cnpj, v in lev.items():
                v0 = foto.get("lev", {}).get(cnpj)
                if v0 is None:
                    continue
                if (v0[0] is None) != (v[0] is None) or (v[0] is not None and abs(v[0] - v0[0]) >= REF_LEV_MUDOU):
                    alt.append([cnpj, v[4], v0[0], v0[1], v[0], v[1]])
            alt.sort(key=lambda r: -abs((r[4] or 0) - (r[2] or 0)))
            mud = {"data": hoje, "anterior": foto.get("data", ""), "novas": [[c, nomes.get(c, "")] for c in novas[:300]],
                   "n_novas": len(novas), "n_saiu": len(antes - set(codigos)), "lev": alt[:300], "n_lev": len(alt)}
        estado["foto"] = {"data": hoje, "assinatura": assinatura, "codigos": codigos,
                          "lev": {c: [v[0], v[1]] for c, v in lev.items()}}
        estado["mudancas"] = mud
    # checagem diaria: so compara se a thread ja voltou; o delta vem de graca do que o painel ja leu (SND, indice CDA)
    t = REF_CHECK.pop("thread", None)
    chk = dict(estado.get("checagem") or {})
    if t is not None:
        if t.is_alive():
            chk = {"dia": chk.get("dia", ""), "resultado": "checagem em andamento; resultado na próxima execução"}
        else:
            ant = estado.get("vistos", {})
            # SND ativo (vencimento futuro) fora da referencia e ainda nao pedido antes (evita repetir todo dia)
            novos_snd = sorted(set(snd_codigos) - set(codigos) - set(ant.get("snd_pedidos", []))) if codigos else []
            partes = []
            if novos_snd:
                partes.append("debentures")
            if REF_CHECK.get("ok") and ant.get("listagem") and REF_CHECK.get("sig") != ant.get("listagem"):
                partes.append("emissores")
            if mes_cda and ant.get("mes_cda") and mes_cda > ant["mes_cda"]:
                partes.append("fundos")
            if not REF_CHECK.get("ok"):
                res = "sem rede ou fonte indisponível (" + REF_CHECK.get("erro", "") + "); referência local mantida"
            elif partes:
                res = f"{len(novos_snd)} debenture(s) nova(s) no SND; " if novos_snd else ""
                res += _dispara_atualizador(partes)
            else:
                res = "nada novo na CVM/SND"
            ok_ = REF_CHECK.get("ok")                       # offline: nada e marcado como visto (tenta de novo amanha)
            estado["vistos"] = {"listagem": REF_CHECK.get("sig") if ok_ else ant.get("listagem"),
                                "mes_cda": max(mes_cda or "", ant.get("mes_cda", "")) if ok_ else ant.get("mes_cda", ""),
                                "snd_pedidos": sorted(set(ant.get("snd_pedidos", [])) | (set(novos_snd) if ok_ else set()))[-2000:]}
            chk = {"dia": hoje, "resultado": res, "novas_snd": novos_snd[:50]}
    elif REF_CHECK.get("pulada"):
        chk = {**chk, "pulada": REF_CHECK["pulada"]}
    if t is not None or "checagem" not in estado:
        estado["checagem"] = {k: v for k, v in chk.items() if k != "pulada"} or {"dia": "", "resultado": ""}
    with suppress(OSError):
        save_json_atomic(REF_ESTADO, estado)
    log("Referencia: " + (f"checagem {chk['pulada']}" if chk.get("pulada") else chk.get("resultado") or "sem checagem")
        + (f"; mudancas de {mud['data']}: {mud['n_novas']} novas debentures, {mud['n_lev']} DL/EBITDA alterados" if mud else ""))
    man = ref["manifestos"]
    datas = {"debentures": man.get("deb", {}).get("resumo", {}).get("gerado_em", ""),
             "emissores": man.get("fin", {}).get("gerado_em", ""), "fundos": man.get("fu", {}).get("gerado_em", ""),
             "cotas_fundos": man.get("fu", {}).get("data_base_cotas", ""), "cda_fundos": man.get("fu", {}).get("mes_cda", "")}
    return {"origem": ref["origem"], "datas": datas, "mudancas": mud, "checagem": chk,
            "n": {k: len(v) for k, v in ref["tabelas"].items()}}


# ============================== CONFIG ==============================
FUNDOS = {
    'FICFI54347': 'Dual', 'FICFI58573': 'Dual Global', 'FICFI57848': 'Dual Prev',
    'FLEFIM59015': 'Dual Prev Dist', 'FICFI56462': 'Prev', 'ITADFIM57826': 'Prev BB',
    'FICFI54079': 'Precision', 'FUJIFI59181': 'Fuji',
}
PEERS_DO_FUNDO = {            # nosso fundo -> grupo de peers (CONFIRMAR); None = peers gerais
    'Dual': 'Dual', 'Dual Global': 'Dual', 'Dual Prev': 'Prev', 'Dual Prev Dist': 'Prev',
    'Prev': 'Prev', 'Prev BB': 'Prev', 'Precision': 'Precision', 'Fuji': None,
}
ATIVOS_NOSSOS = ("DEB", "DEBIN")      # CVM nao separa incentivada: os peers vem com as duas
DB_POS = None                         # None = database padrao do try_retry
DB_CAD = None
from config_local import DB_PRINCIPAL
DB_MERCADO = DB_PRINCIPAL                # ANBIMA, fluxo e curvas (igual a calculadora)
DB_VIEW = None                        # VIEW_FUNDOS_DADOS_ATIVOS
VERSAO = 1                            # muda = refaz o cache de posicoes
CACHE_DIAS_UTEIS = 7                  # dias ÚTEIS que voltam ao SQL; o resto do mes vem do cache
JANELA_ANBIMA = 90                    # dias corridos para tras procurando a ultima marcacao (velha vira aviso)
LOTE = 900                            # tamanho do IN (...)
SPREAD_ALERTA = 10                    # CDI+ acima disso (% a.a.) vira aviso
MESES_PEERS = 12
VERSAO_CVM = 4                        # resumo mensal CDA (PL, cotas, debentures, emissores, nomes)
VERSAO_MERCADO = 3                    # carteiras do mercado por mes (look-through)
VERSAO_UNIVERSO = 1                   # FICs/masters do mes (nomes e papeis; a carteira vem do cache do mercado)
VERSAO_COTAS = 2                      # cotas INF_DIARIO por mes
SECURITIZADORAS = ("VERT", "RBRA", "TSSA", "OPEA", "ISEC", "TRVC", "BRTR")   # prefixo B3 usado por varios grupos
EXTRA_CAMPOS = ("issuer", "emissor", "issuer_cnpj", "indexador",
                "subsetor_iam", "subsetor_iam_ce", "regua_credito")
EMIS_CVM = []                         # emissor/CNPJ por codigo, vindo da CVM (preenchido em le_peers)
FONTES_AVISOS = {}
CVM_FONTES = {}
SUFIXOS = r"\b(S\.?A\.?|S/A|LTDA|SPE|PARTICIPACOES|PARTICIPACAO|HOLDING|CIA|COMPANHIA)\b\.?"
GRUPOS_PEERS = ("Dual", "Precision", "Prev")
CAL = Calendar.load('ANBIMA')
SEM_CLASS = "Sem classificação"
URL_CVM = "https://dados.cvm.gov.br/dados/FI/DOC/CDA/DADOS/"
URL_COTAS = "https://dados.cvm.gov.br/dados/FI/DOC/INF_DIARIO/DADOS/"
CADASTRO_URL = "https://dados.cvm.gov.br/dados/FI/CAD/DADOS/registro_fundo_classe.zip"
URL_SND = ("https://www.debentures.com.br/exploreosnd/consultaadados/"
           "emissoesdedebentures/caracteristicas_e.asp?tip_deb=publicas&ativo=&op_exc=")
REN_CVM = {"CNPJ_FUNDO": "CNPJ_FUNDO_CLASSE", "CNPJ_FUNDO_COTA": "CNPJ_FUNDO_CLASSE_COTA"}

GRUPO_CAMPOS = ("grupo_economico_iam", "grupo_economico", "grupo_economico_ce")   # ordem de prioridade
SETOR_CAMPOS = ("setor_iam", "setor_iam_ce", "gics_sector_name")
MAPA_GRUPO = {          # chaves/valores em MAIUSCULO sem acento (grafia ja normalizada antes)
    "CORSAN": "AEGEA", "VERO": "AMERICA NET", "PETRO RIO": "PRIO", "SENEAGO": "SANEAGO",
    "IOCHPE": "IOCHPE MAXION", "ATHON": "ATHON ENERGIA", "HELEXIA S.A.": "HELEXIA", "V.TAL": "VTAL",
    "METRO RIO": "MTRJ", "WDC": "WDC NETWORKS", "USINA SAO DOMINGOS": "SAO DOMINGOS",
    "CEEE-G": "CSN", "CSN MINERACAO S.A.": "CSN", "EDF RENOVAVEIS": "EDF",
    "VIBRA ENERGIA": "COMERC", "PRS AEROPORTOS": "PAX AEROPORTOS",
    # SPEs / variantes vindas do nome do emissor
    "AXS ENERGIA UFV GOIAS": "AXS", "AXS ENERGIA UNIDADE 01": "AXS", "AXS ENERGIA UNIDADE 05": "AXS",
    "AXS ENERGIA UNIDADE 06": "AXS", "AXS ENERGIA UNIDADE 10": "AXS", "AXS ENERGIA UNIDADE 11": "AXS",
    "ORIZON VALORIZACAO DE RESIDUOS": "ORIZON", "EPR LITORAL PIONEIRO": "EPR", "EPR VIA MINEIRA": "EPR",
    "BRK AMBIENTAL - SUMARE": "BRK AMBIENTAL", "BRK AMBIENTAL - URUGUAIANA": "BRK AMBIENTAL",
    "RIALMA ENERGIA": "RIALMA", "ECORODOVIAS INFRAESTRUTURA E LOGISTICA": "ECORODOVIAS",
    "SELF IT ACADEMIAS": "SELFIT", "SECURITIZADORA DE CREDITOS FINANCEIROS VERT PROVI": "VERT CAPITAL",
    "SPRS PLATAO CAPITAL II": "PLATAO CAPITAL", "BRAZIL GREEN OPPORTUNITIES II": "BRAZIL GREEN OPPORTUNITIES",
    "ELECTRA HYDRA PART SOC": "ELECTRA", "ELECTRA PCH BURITI": "ELECTRA",
}
MAPA_SETOR = {          # taxonomia _ce / GICS -> setor_iam
    "Locacao": "Transporte", "Industrias": "Indústrias", "Saude": "Saúde", "Agronegocio": "Agronegócio",
    "Imobiliario": "Real Estate", "Infraestrtura": "Infraestrutura", "Financeiro": "Instituições Financeiras",
    "Consumo e Varejo": "Varejo", "Consumo Discricionario": "Varejo", "Industrials": "Indústrias",
    "Health Care": "Saúde", "Utilities": "Energia", "Energy": "Energia", "Materials": "M&M",
    "Information Technology": "Serviços", "Consumer Discretionary": "Varejo", "Consumer Staples": "Varejo",
    "Communication Services": "Telecom", "Financials": "Instituições Financeiras",
}
SETOR_POR_GRUPO = {     # grupo -> setor unico (moda errada, cadastro errado ou SPE sem setor)
    "VIVARA": "Varejo", "TRAVESSIA JIVE": "Estruturados", "VIA APPIA": "Infraestrutura", "HIGHLINE": "Telecom",
    "AZZAS 2154": "Varejo", "MADERO INDUSTRIA E COMERCIO": "Varejo", "VENTOS DE SAO JORGE": "Energia",
    "EMPRESA BAIANA DE AGUAS E SANEAMENTO": "Saneamento", "SELFIT": "Varejo",
    **{g: "Energia" for g in (
        "AXS", "BONFIM GERACAO E COMERCIO DE ENERGIA", "CANTA GERACAO E COMERCIO DE ENERGIA",
        "PAU RAINHA GERACAO E COMERCIO DE ENERGIA", "SANTA LUZ GERACAO E COMERCIO DE ENERGIA", "ANEMUS WIND",
        "ARGO ENERGIA EMPREENDIMENTOS E", "ALMADA ENERGIA RENOVAVEL", "ALTO ENERGIA RENOVAVEL", "AURA ENERGIA 2",
        "AUTOGERACAO SOLAR", "BRAZIL GREEN OPPORTUNITIES", "DELTA GERACAO DE ENERGIA INVESTIMENTOS E",
        "DOURADOS ENERGIA", "ELECTRA", "ENSEADA ENERGIA RENOVAVEL", "FAZENDINHA ENERGIA RENOVAVEL",
        "GAMELEIRA GERADORA DE ENERGIA RENOVAVEL", "GOIAS GERADORA DE ENERGIA RENOVAVEL",
        "INTERLIGACAO ELETRICA AIMORES", "INTERLIGACAO ELETRICA PARAGUACU", "ITAMARACA TRANSMISSORA",
        "MORRO REDONDO ENERGIA RENOVAVEL", "MTX SE-CAMANDUCAIA", "NEO SOLAR",
        "OURILANDIA DO NORTE TRANSMISSORA DE ENERGIA", "PROTON ENERGY", "SUNO ENERGIAS LIMPAS PROJETOS MADUROS",
        "TRANSENERGIA RENOVAVEL S. A", "TRANSMISSORA DE ENERGIA CAMPINAS-ITATIBA", "VICOSA ENERGIA RENOVAVEL",
        "ARTEON Z TRANSMISSAO E", "BIOMETANO VERDE PAULINIA", "RIALMA")},
    **{g: "Saneamento" for g in (
        "AGUAS DE PENHA SANEAMENTO", "CONCESSIONARIA DE SANEAMENTO DO AMAPA", "DISTRIBUIDORA DE AGUA CAMACARI",
        "REUSO ITABORAI")},
    **{g: "Infraestrutura" for g in (
        "AUTOPISTA FLUMINENSE", "BRVIAS VRD", "CONCESSIONARIA DE RODOVIA NOVA 381", "CONCESSIONARIA RODOANEL NORTE",
        "CONCESSIONARIA RODOVIAS DO SUL DE MINAS", "CONCESSIONARIA DE ILUMINACAO PUBLICA CONECTA ARACAJU",
        "CONCESSIONARIA DE ILUMINACAO PUBLICA CONECTA FEIRA DE SANTANA",
        "IP SUL CONCESSIONARIA DE ILUMINACAO PUBLICA", "GUARULHOS LUZ", "NOVA MOBI PERNAMBUCO",
        "SOL DO LESTE INFRAESTRUTURA", "RESERVA NOVOS PARQUES URBANOS")},
    **{g: "Indústrias" for g in (
        "ECOURBIS AMBIENTAL", "VITAL ENGENHARIA AMBIENTAL", "ROSARIO DO CATETE AMBIENTAL SOCIEDADE ANONIMA",
        "VERDE AMBIENTAL ALAGOAS", "DE FIA. E TEC. CEDRO E CACHOEIRA", "FLORA PRODUTOS DE HIGIENE E LIMPEZA")},
    **{g: "Estruturados" for g in (
        "ARTESANAL SECURITIZADORA DE CREDITOS", "CONSIGNADOS I SECURITIZADORA DE CREDITOS FINANCEIROS",
        "FILADELFIA SECURITIZADORA", "MULTIPLIKE SECURITIZADORA", "SECURITIZADORA DE CREDITOS FINANCEIROS VERT 5",
        "SOLFACIL SECURITIZADORA CREDITO FINANCEIRO",
        "TRAVESSIA SECURITIZADORA DE CREDITOS FINANCEIROS XXXII")},
    **{g: "Agronegócio" for g in (
        "ALCOESTE BIOENERGIA FERNANDOPOLIS S A", "USINA BROMELIA", "USINA CORURIPE ACUCAR E ALCOOL")},
    **{g: "Transporte" for g in ("AGV LOGISTICA", "CS BRASIL E LOCACAO", "VIACAO AGUIA BRANCA")},
    **{g: "Serviços" for g in ("PRINER SERVICOS INDUSTRIAIS", "ALLPARK EMPREENDIMENTOS E SERVICOS", "ATLETICO MINEIRO F")},
    "GRUPO SALTA EDUCACAO": "Educação", "CORPOREOS SERVICOS TERAPEUTICOS": "Saúde",
    "GLOBAL INFRA TELECOM - GIT": "Telecom", "ACO VERDE DO BRASIL": "M&M", "DMCARD": "Instituições Financeiras",
    "URBA DESENVOLVIMENTO URBANO": "Real Estate", "DIX EMPREENDIMENTOS": "Real Estate",
}
TICKER_FIX = {          # cadastro errado no SQL: ticker -> (grupo, setor ou None = moda do grupo)
    "IGSN14": ("IGUA", None),
}

def valida_grupos_peers(data):
    if data.get("versao") != 1 or set(data.get("grupos", {})) != set(GRUPOS_PEERS):
        raise ValueError("Configuracao peers exige versao 1 e grupos Dual, Precision, Prev")
    excluidos = {canonical_cnpj(r["cnpj"]) for r in data.get("excluidos", []) if r.get("cnpj")}
    grupos = {}
    for grupo in GRUPOS_PEERS:
        registros = data["grupos"][grupo]
        if not isinstance(registros, list) or not registros:
            raise ValueError(f"Grupo de peers vazio/invalido: {grupo}")
        membros = {}
        for registro in registros:
            cnpj = canonical_cnpj(registro.get("cnpj"))
            nome = str(registro.get("nome", "")).strip()
            if not cnpj or not nome or nome.upper() == "CDI" or cnpj in excluidos:
                raise ValueError(f"Peer invalido/excluido em {grupo}: {registro!r}")
            if cnpj in membros:
                raise ValueError(f"CNPJ duplicado dentro de {grupo}: {cnpj}")
            membros[cnpj] = nome
        grupos[grupo] = membros
    return grupos


def le_grupos_peers(caminho=None):
    source = Path(caminho) if caminho is not None else PEERS_GRUPOS
    if not source.exists():
        raise FileNotFoundError(f"Configuracao peers ausente: {source}; use --importar-peers caminho.xlsx")
    return valida_grupos_peers(json.loads(source.read_text(encoding="utf-8-sig")))


def universo_peers(grupos=None):
    """Uma identidade por CNPJ mesmo quando o fundo pertence a varios grupos."""
    grupos = le_grupos_peers() if grupos is None else grupos
    universo = {}
    for grupo in GRUPOS_PEERS:
        for cnpj, nome in grupos[grupo].items():
            universo.setdefault(cnpj, f"{nome} [{formata_cnpj(cnpj)}]")
    return universo


def linhas_xlsx(caminho):
    """Primeira aba, shared/inline strings e valores numericos, sem engine externo."""
    ns = {"s": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
    with zipfile.ZipFile(caminho) as archive:
        strings = []
        if "xl/sharedStrings.xml" in archive.namelist():
            root = ET.fromstring(archive.read("xl/sharedStrings.xml"))
            strings = ["".join(t.text or "" for t in si.findall(".//s:t", ns))
                       for si in root.findall("s:si", ns)]
        workbook = ET.fromstring(archive.read("xl/workbook.xml"))
        sheet = workbook.find("s:sheets/s:sheet", ns)
        rid = sheet.get("{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id")
        relationships = ET.fromstring(archive.read("xl/_rels/workbook.xml.rels"))
        target = next(rel.get("Target") for rel in relationships if rel.get("Id") == rid)
        member = target.lstrip("/") if target.startswith("/") else "xl/" + target
        root = ET.fromstring(archive.read(member))
        for row in root.findall("s:sheetData/s:row", ns):
            values = {}
            for cell in row.findall("s:c", ns):
                col = re.sub(r"\d", "", cell.get("r", ""))
                value = cell.findtext("s:v", default="", namespaces=ns)
                if cell.get("t") == "s":
                    value = strings[int(value)]
                elif cell.get("t") == "inlineStr":
                    value = "".join(t.text or "" for t in cell.findall(".//s:t", ns))
                values[col] = value.strip()
            yield int(row.get("r")), values


def importar_peers(caminho, destino=None):
    """Nomes/CNPJs em linhas consecutivas; Mesa?=1 nunca entra no universo."""
    source = Path(caminho)
    grupos = {g: {} for g in GRUPOS_PEERS}
    grupo, nome, mesa_col = None, "", None
    excluidos = {}
    registros = {g: 0 for g in GRUPOS_PEERS}
    linhas = list(linhas_xlsx(source))
    for index, (numero, values) in enumerate(linhas):
        texto = values.get("A", "").strip()
        for col, value in values.items():
            if re.sub(r"\W", "", value).casefold() == "mesa":
                mesa_col = col
        if texto in GRUPOS_PEERS:
            grupo, nome = texto, ""
            continue
        if not texto:
            continue
        cnpj = canonical_cnpj(texto)
        if not cnpj:
            # Headers/other sections clear the active group, not a fuzzy name match.
            if texto.upper() == "CDI":
                if grupo:
                    registros[grupo] += 1
                nome = ""
            elif grupo and mesa_col and values.get(mesa_col) in ("0", "0.0", "1", "1.0"):
                raise ValueError(f"Planilha linha {numero}: CNPJ invalido: {texto!r}")
            elif grupo and index + 1 < len(linhas):
                proxima = linhas[index + 1][1]
                if canonical_cnpj(proxima.get("A")) or (
                        proxima.get("A") and mesa_col and proxima.get(mesa_col) in ("0", "0.0", "1", "1.0")):
                    nome = texto
                else:
                    grupo, nome = None, ""
            else:
                grupo, nome = None, ""
            continue
        if not grupo:
            continue
        if not nome:
            raise ValueError(f"Planilha linha {numero}: CNPJ sem nome anterior")
        flag = values.get(mesa_col, "") if mesa_col else ""
        if flag not in ("0", "0.0", "1", "1.0"):
            raise ValueError(f"Planilha linha {numero}: Mesa? precisa ser 0 ou 1")
        registros[grupo] += 1
        if flag in ("1", "1.0"):
            excluidos[cnpj] = {"cnpj": cnpj, "nome": nome, "motivo": "Mesa=1"}
        else:
            grupos[grupo].setdefault(cnpj, nome)
        nome = ""
    for membros in grupos.values():
        for cnpj in excluidos:
            membros.pop(cnpj, None)
    data = {"versao": 1, "fonte": source.name, "sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
            "grupos": {g: [{"cnpj": c, "nome": n} for c, n in membros.items()] for g, membros in grupos.items()},
            "excluidos": list(excluidos.values()), "registros_planilha": registros}
    valida_grupos_peers(data)
    target = Path(destino) if destino is not None else PEERS_GRUPOS
    target.parent.mkdir(parents=True, exist_ok=True)
    save_json_atomic(target, data)
    log("Peers importados: " + ", ".join(f"{g}={len(m)}" for g, m in grupos.items()) +
        f"; uniao={len(universo_peers(grupos))}")
    return data

SQL_POS = """
SELECT date, codigo_IAM_fundo, codigo_IAM_ativo, total_nav_moeda_fundo AS fin, perc_nav AS pct
FROM VW_FUNDOS_POSICAO_EXPLODIDA_DOWN
WHERE date >= '{ini}'
  AND date < DATEADD(DAY, 1, CAST('{fim}' AS date))
  AND ativo IN ({ativos})
  AND codigo_IAM_fundo IN ({fundos})
"""
SQL_CAD = """
SELECT codigo_IAM_ativo, campo, valor_str FROM (
    SELECT codigo_IAM_ativo, campo, valor_str,
           ROW_NUMBER() OVER (PARTITION BY codigo_IAM_ativo, campo ORDER BY date_change DESC) AS rn
    FROM FUNDOS_CADASTRO_ATIVOS
    WHERE campo IN ({campos})
      AND NULLIF(LTRIM(RTRIM(valor_str)), '') IS NOT NULL
      AND UPPER(LTRIM(RTRIM(valor_str))) NOT IN ('NULL', 'NAN', 'NONE')
      AND date_change <= '{base}'
      AND codigo_IAM_ativo IN ({cods})
) x WHERE rn = 1
"""
SQL_VIEW = """
SELECT codigo_IAM_ativo, date, vencimento, indexador, spread_cdi, macaulay_duration, fonte_taxa FROM (
    SELECT codigo_IAM_ativo, date, vencimento, indexador, spread_cdi, macaulay_duration, fonte_taxa,
           ROW_NUMBER() OVER (PARTITION BY codigo_IAM_ativo ORDER BY date DESC) AS rn
    FROM VIEW_FUNDOS_DADOS_ATIVOS
    WHERE date BETWEEN '{ini}' AND '{fim}'
      AND spread_cdi IS NOT NULL AND spread_cdi <> 0
      AND codigo_IAM_ativo IN ({cods})
) x WHERE rn = 1
"""
SQL_ANBIMA = """
SELECT codigo_ativo, data_referencia, data_vencimento, percentual_taxa, taxa_indicativa, pu, percent_pu_par, duration
FROM (
    SELECT codigo_ativo, data_referencia, data_vencimento, percentual_taxa, taxa_indicativa, pu, percent_pu_par, duration,
           ROW_NUMBER() OVER (PARTITION BY codigo_ativo ORDER BY data_referencia DESC) AS rn
    FROM tbhh3003_anbima_debenture_mercado_secundario
    WHERE data_referencia BETWEEN '{ini}' AND '{fim}'
      AND codigo_ativo IN ({cods})
) x WHERE rn = 1
"""
SQL_FLUXO = """
SELECT codigo_IAM_ativo, du, valor_futuro_fluxo
FROM FUNDOS_DADOS_ATIVOS_FIXED_INCOME_FLUXO
WHERE date = '{data}' AND fonte_preco = 'B3' AND tipo_evento = 'AGRUP' AND du > 0
  AND codigo_IAM_ativo IN ({cods})
"""
SQL_CDI = """
SELECT date, pnl_perc FROM FUNDOS_DADOS_INDICES
WHERE codigo_IAM_indice = 'CDI' AND date BETWEEN '{ini}' AND '{fim}'
ORDER BY date
"""
SQL_CURVA = """
SELECT dias_uteis_ate_vencimento AS du, taxa
FROM FUNDOS_DADOS_CURVAS
WHERE codigo_IAM_curva = 'PRE' AND date = '{data}'
"""


def lista(vals):
    return ", ".join("'" + str(v).replace("'", "''") + "'" for v in vals)


def sql(q, db=None):
    return try_retry(q) if db is None else try_retry(q, database=db)


def em_lotes(q, cods, db=None, **kw):
    cods = sorted(set(cods))
    partes = [sql(q.format(cods=lista(cods[i:i + LOTE]), **kw), db) for i in range(0, len(cods), LOTE)]
    partes = [p for p in partes if p is not None and len(p)]
    return pd.concat(partes, ignore_index=True) if partes else pd.DataFrame()

def tipo_codigo(c):
    if c.lower().startswith("sem codigo"):
        return "sem"
    if c.lower() == "(confidencial)":
        return "conf"
    return "comp" if "/" in c else "ok"


def indexador(t):
    t = txt(t).upper()
    if "IPCA" in t:
        return "IPCA+"
    if "DI" in t:
        return "DI+" if "+" in t else "%DI"
    return "PRE" if t else ""


def br_par(v):
    return f"{v:.1f}% par".replace(".", ",") if v is not None else "sem PU"



# ============================== FONTES PUBLICAS (snapshot + manifesto) ==============================
def aviso_fonte(nome, snapshot, erro):
    aviso = (f"{nome}: OFFLINE — snapshot verificado em {snapshot}; "
             f"atualizacao nao confirmada ({type(erro).__name__}).")
    FONTES_AVISOS[nome] = {"offline": True, "snapshot": snapshot, "warning": aviso}
    log("ATENCAO: " + aviso)
    return FONTES_AVISOS[nome]


def offline(erro):
    """Falha de conexao/timeout (nao SSL) = usar snapshot; o resto propaga."""
    if isinstance(erro, requests.exceptions.SSLError):
        raise erro
    return erro


def grava_manifesto(path, url):
    path = Path(path)
    save_json_atomic(path.with_suffix(path.suffix + ".json"),
                     {"schema": 1, "url": url, "file": path.name, "sha256": sha_arquivo(path),
                      "checked_at": pd.Timestamp.now(tz="UTC").isoformat()})


def valida_manifesto_snapshot(path, url):
    path = Path(path)
    manifest = path.with_suffix(path.suffix + ".json")
    if not path.exists() or not manifest.exists():
        raise RuntimeError(f"Snapshot offline sem arquivo/manifesto confiavel: {path.name}")
    data = json.loads(manifest.read_text(encoding="utf-8"))
    if data.get("schema") != 1 or data.get("url") != url or data.get("file") != path.name \
            or data.get("sha256") != sha_arquivo(path):
        raise ValueError(f"Manifesto de snapshot invalido: {path.name}")
    instante = pd.Timestamp(data["checked_at"])
    if instante.tzinfo is None or instante > pd.Timestamp.now(tz="UTC"):
        raise ValueError(f"Data de verificacao invalida: {path.name}")
    return data


def snapshot_atual(path, url):
    path = Path(path)
    if not path.exists() or not path.with_suffix(path.suffix + ".json").exists():
        return False
    manifest = valida_manifesto_snapshot(path, url)
    return date.fromtimestamp(pd.Timestamp(manifest["checked_at"]).timestamp()) == date.today()


def baixa(url, destino, **kw):
    """GET em streaming para um temporario na pasta do destino; devolve o caminho do temporario."""
    destino.parent.mkdir(parents=True, exist_ok=True)
    tmp = destino.with_name(f".{uuid4().hex}.{destino.name}")      # mesma extensao do destino
    with requests.get(url, stream=True, **kw) as r:
        r.raise_for_status()
        try:
            with open(tmp, "wb") as f:
                for chunk in r.iter_content(chunk_size=1024 * 1024):
                    f.write(chunk)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
    return tmp


# ============================== PEERS (CVM CDA + SND) ==============================
def le_cvm(z, nome, cols):
    """Membro CSV do CDA: utf-8 (com BOM) ou, se nao decodificar, latin-1; aliases antigos de CNPJ unificados."""
    def ler(encoding):
        with z.open(nome) as h:
            return pd.read_csv(h, sep=";", dtype=str, encoding=encoding,
                               usecols=lambda c: c.strip().upper() in cols or c.strip().upper() in REN_CVM)
    try:
        frame = ler("utf-8-sig")
    except UnicodeDecodeError:
        frame = ler("latin1")
    frame.columns = frame.columns.str.strip().str.upper()
    for antigo, atual in REN_CVM.items():
        if antigo in frame:
            if atual in frame:
                conflito = frame[antigo].notna() & frame[atual].notna() & (
                    frame[antigo].map(canonical_cnpj) != frame[atual].map(canonical_cnpj))
                if conflito.any():
                    raise ValueError(f"CVM {nome}: aliases de CNPJ conflitantes")
                frame[atual] = frame[atual].fillna(frame[antigo])
                frame = frame.drop(columns=antigo)
            else:
                frame = frame.rename(columns={antigo: atual})
    return frame


def junta_cvm(z, chaves, cols, required):
    membros = [n for n in z.namelist() if n.lower().endswith(".csv") and any(k in Path(n).name.upper() for k in chaves)]
    if not membros:
        raise ValueError(f"ZIP CVM sem tabela {chaves}; membros: {z.namelist()}")
    partes = []
    for nome in membros:
        frame = le_cvm(z, nome, cols)
        if not required.issubset(frame.columns):
            raise ValueError(f"CVM {nome}: colunas ausentes {sorted(required - set(frame.columns))}; "
                             f"encontradas {list(frame.columns)}")
        partes.append(frame.assign(conf="CONFID" in nome.upper()))
    return pd.concat(partes, ignore_index=True)


def valida_resumo_cvm(resumo):
    if not isinstance(resumo, (tuple, list)) or len(resumo) != 5:
        raise ValueError("Resumo CVM: esperados PL, cotas, debentures, emissores e nomes")
    pl, cota, deb, em, nomes = resumo
    if not isinstance(pl, pd.Series) or pl.empty or not isinstance(nomes, (dict, pd.Series)):
        raise ValueError("Resumo CVM sem PL/nomes validos")
    for frame, required in ((cota, {"pai", "filho", "v"}),
                            (deb, {"fundo", "codigo", "v", "cnpj_em", "venc", "cupom", "emissor"}),
                            (em, {"codigo", "cnpj", "emissor"})):
        if not isinstance(frame, pd.DataFrame) or not required.issubset(frame.columns):
            raise ValueError(f"Resumo CVM: schema invalido; esperado {sorted(required)}")
    if not all(pd.api.types.is_numeric_dtype(f.v) for f in (cota, deb)):
        raise ValueError("Resumo CVM: valores de posicao nao numericos")
    if any(ids.map(canonical_cnpj).eq("").any() for ids in (cota.pai, cota.filho, deb.fundo)):
        raise ValueError("Resumo CVM: identidade CNPJ de posicao invalida")
    if any(not canonical_cnpj(c) for c in pl.index):
        raise ValueError("Resumo CVM: CNPJ do PL invalido")
    if not pd.api.types.is_numeric_dtype(pl) or not pl.index.map(cnpj_cda).is_unique:
        raise ValueError("Resumo CVM: PL nao numerico ou CNPJ duplicado")
    return resumo


def normaliza_resumo_cvm(resumo):
    """CNPJs no formato do CDA (00.000.000/0000-00). Os resumos gravados ja saem normalizados."""
    pl, cota, deb, em, nomes = valida_resumo_cvm(resumo)
    index = pl.index.map(cnpj_cda)
    pais, filhos, fundos = cota.pai.map(cnpj_cda), cota.filho.map(cnpj_cda), deb.fundo.map(cnpj_cda)
    nomes_normalizados = {cnpj_cda(k): v for k, v in nomes.items()}
    ambiguos = pl.attrs.get("cvm_ambiguous_pl", {})
    ambiguos_normalizados = {cnpj_cda(k): v for k, v in ambiguos.items()}
    if index.equals(pl.index) and pais.equals(cota.pai) and filhos.equals(cota.filho) \
            and fundos.equals(deb.fundo) and all(cnpj_cda(k) == k for k in nomes.keys()) \
            and ambiguos_normalizados == ambiguos:
        return pl, cota, deb, em, nomes
    pl = pl.copy()
    pl.index = index
    if "cvm_ambiguous_pl" in pl.attrs:
        pl.attrs["cvm_ambiguous_pl"] = ambiguos_normalizados
    cota, deb = cota.copy(), deb.copy()
    cota["pai"], cota["filho"], deb["fundo"] = pais, filhos, fundos
    return pl, cota, deb, em, nomes_normalizados


def indice_cvm():
    destino = CACHE_CVM / "indice_cda.json"
    try:
        r = requests.get(URL_CVM, timeout=(15, 60))
        r.raise_for_status()
    except (requests.ConnectionError, requests.Timeout) as erro:
        offline(erro)
        if not destino.exists():
            raise RuntimeError("CVM offline: indice persistido ausente; nao inferir publicacoes de arquivos locais") from erro
        data = json.loads(destino.read_text(encoding="utf-8"))
        pub = data.get("publications")
        if data.get("schema") != 1 or data.get("url") != URL_CVM or not isinstance(pub, dict) or not pub \
                or any(not re.fullmatch(r"\d{4}(0[1-9]|1[0-2])", m)
                       or not re.fullmatch(r"\d{2}-[A-Za-z]{3}-\d{4} \d{2}:\d{2}", v) for m, v in pub.items()):
            raise ValueError("CVM offline: indice persistido invalido") from erro
        checked = pd.Timestamp(data["checked_at"])
        if checked.tzinfo is None or checked > pd.Timestamp.now(tz="UTC"):
            raise ValueError("CVM offline: data de verificacao do indice invalida") from erro
        for m in sorted(pub)[-MESES_PEERS:]:
            resumo = caminho_resumo_cvm(m, pub[m])
            if not resumo.exists():
                raise RuntimeError(f"CVM offline: resumo correspondente ao indice ausente: {resumo.name}") from erro
            valida_resumo_cvm(le_pickle(resumo))
        aviso_fonte("Indice CVM", data["checked_at"], erro)
        return pub, True
    pub = dict(re.findall(r"cda_fi_(\d{6})\.zip</a>\s+(\d{2}-\w{3}-\d{4} \d{2}:\d{2})", r.text))
    if not pub:
        raise ValueError("Nenhum mes CDA encontrado no indice CVM; resposta/schema nao reconhecido")
    save_json_atomic(destino, {"schema": 1, "url": URL_CVM, "publications": pub,
                               "checked_at": pd.Timestamp.now(tz="UTC").isoformat()})
    FONTES_AVISOS.pop("Indice CVM", None)
    return pub, False


def caminho_resumo_cvm(ym, publicacao):
    versao = re.sub(r"\W", "", publicacao)
    return CACHE_CVM / f"{ym}_{versao}_v{VERSAO_CVM}.pkl"


def resumo_cvm(ym, publicacao, permitir_download=True):
    """Resumo do mes (todos os fundos): PL, cotas de fundos, debentures, emissores e nomes. Baixa so se faltar."""
    f = caminho_resumo_cvm(ym, publicacao)
    if f.exists():
        return f
    if not permitir_download:
        raise FileNotFoundError(f"CVM offline: resumo ausente {f.name}; download proibido")
    log(f"  CVM {ym}: baixando fonte nova ou alterada")
    tmp = baixa(f"{URL_CVM}cda_fi_{ym}.zip", f, timeout=900)
    try:
        with zipfile.ZipFile(tmp) as z:
            resumo = _resume_cda(z, ym)
    finally:
        tmp.unlink(missing_ok=True)
    grava_pickle(f, resumo)
    for velho in CACHE_CVM.glob(f"{ym}_*_v{VERSAO_CVM}.pkl"):       # publicacao anterior do mes e derivados saem
        if velho != f:
            for g in (velho, cache_mercado(velho), cache_universo(velho)):
                g.unlink(missing_ok=True)
    return f


def _resume_cda(z, ym):
    junta = lambda chaves, cols, required: junta_cvm(z, chaves, cols, required)
    pl = junta(["_PL_"], {"CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ", "DENOM_SOCIAL", "NM_FUNDO_CLASSE",
                          "NM_FUNDO_CLASSE_SUBCLASSE"}, {"CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ"})
    pl["CNPJ_FUNDO_CLASSE"] = pl.CNPJ_FUNDO_CLASSE.map(cnpj_cda)
    pl["valor_pl"] = pd.to_numeric(pl.VL_PATRIM_LIQ.str.replace(",", "."), errors="raise")
    ambiguos = pl.groupby("CNPJ_FUNDO_CLASSE").valor_pl.nunique(dropna=False)
    ambiguos = set(ambiguos[ambiguos.gt(1)].index)
    valores_publicados = {cnpj: rows.VL_PATRIM_LIQ.fillna("").tolist()
                          for cnpj, rows in pl[pl.CNPJ_FUNDO_CLASSE.isin(ambiguos)].groupby("CNPJ_FUNDO_CLASSE")}
    if ambiguos:
        log(f"ATENCAO: CVM {ym}: {len(ambiguos)} classes com PLs publicados distintos; "
            "quarentena, sem escolher/somar PL de subclasses")
    pl = pl.drop_duplicates("CNPJ_FUNDO_CLASSE")
    nome_col = next((c for c in ("NM_FUNDO_CLASSE", "DENOM_SOCIAL", "NM_FUNDO_CLASSE_SUBCLASSE") if c in pl.columns), None)
    nomes = pl.set_index("CNPJ_FUNDO_CLASSE")[nome_col].fillna("") if nome_col else pd.Series(dtype=str)
    pl = pl.set_index("CNPJ_FUNDO_CLASSE").valor_pl.rename("VL_PATRIM_LIQ")
    pl.loc[pl.index.isin(ambiguos)] = np.nan
    pl.attrs["cvm_ambiguous_pl"] = valores_publicados
    cota = junta(["_BLC_2_"], {"CNPJ_FUNDO_CLASSE", "CNPJ_FUNDO_CLASSE_COTA", "VL_MERC_POS_FINAL"},
                 {"CNPJ_FUNDO_CLASSE", "CNPJ_FUNDO_CLASSE_COTA", "VL_MERC_POS_FINAL"}).dropna()
    cota = cota.rename(columns={"CNPJ_FUNDO_CLASSE": "pai", "CNPJ_FUNDO_CLASSE_COTA": "filho", "VL_MERC_POS_FINAL": "v"})
    d = junta(["_BLC_4_", "_BLC_6_", "_BLC_8_", "CONFID"],
              {"CNPJ_FUNDO_CLASSE", "TP_APLIC", "VL_MERC_POS_FINAL", "CD_ATIVO", "DS_ATIVO", "EMISSOR",
               "CPF_CNPJ_EMISSOR", "DT_VENC", "PR_CUPOM_POSFX"}, {"CNPJ_FUNDO_CLASSE", "TP_APLIC", "VL_MERC_POS_FINAL"})
    d = d[d.TP_APLIC.fillna("").map(chave_nome).str.startswith("DEB")].copy()
    t = lambda c: d[c].fillna("").str.strip() if c in d else pd.Series("", index=d.index)
    x = t("DS_ATIVO").str.extract(r"(\d{2}/\d{2}/\d{4}) / (\d{14})")
    d["codigo"] = t("CD_ATIVO").str.upper().where(~d.conf, "(confidencial)")
    sem = d.codigo.eq("")
    cn = t("CPF_CNPJ_EMISSOR").str.replace(r"\D", "", regex=True)
    cn = cn.where(cn != "", x[1].fillna(""))
    em = pd.DataFrame({"codigo": d.codigo, "cnpj": cn.where(cn == "", cn.str.zfill(14)), "emissor": t("EMISSOR")})
    em = em[(~d.conf) & (d.codigo != "") & ((em.cnpj != "") | (em.emissor != ""))].drop_duplicates("codigo")
    d["cnpj_em"] = t("CPF_CNPJ_EMISSOR").str.replace(r"\D", "", regex=True).where(sem, "")
    d["cnpj_em"] = d.cnpj_em.where(d.cnpj_em != "", x[1].fillna("").where(sem, ""))
    d["venc"] = pd.to_datetime(t("DT_VENC"), errors="coerce").fillna(pd.to_datetime(x[0], format="%d/%m/%Y", errors="coerce"))
    d["venc"] = d.venc.dt.strftime("%Y-%m-%d").fillna("").where(sem, "")
    d["cupom"] = pd.to_numeric(t("PR_CUPOM_POSFX").str.replace(",", "."), errors="coerce").round(4).fillna(-1).where(sem, -1)
    d["emissor"] = t("EMISSOR").where(t("EMISSOR") != "", t("DS_ATIVO")).where(sem, "")
    d = d.rename(columns={"CNPJ_FUNDO_CLASSE": "fundo", "VL_MERC_POS_FINAL": "v"})
    for y in (cota, d):
        y["v"] = pd.to_numeric(y.v.str.replace(",", "."), errors="raise")
        if y.v.isna().any() or not np.isfinite(y.v).all():
            raise ValueError(f"CVM {ym}: valor de posicao ausente/nao finito; nao substituir por zero")
    d = d.groupby(["fundo", "codigo", "cnpj_em", "venc", "cupom", "emissor"], as_index=False).v.sum()
    return normaliza_resumo_cvm((pl, cota, d, em, nomes))


@lru_cache(maxsize=1)
def _snd(dia):
    """Cadastro SND de debentures ativas/vencidas (codigo, CNPJ do emissor, vencimento, juros); 1x por dia."""
    f = CACHE_CVM / f"snd_{dia}_v2.pkl"
    if snapshot_atual(f, URL_SND):
        return valida_snd(le_pickle(f))
    partes = []
    try:
        for exc in ("False", "True"):
            r = requests.get(URL_SND + exc, headers={"User-Agent": "Mozilla/5.0"}, timeout=300)
            r.raise_for_status()
            t = r.content.decode("latin1").splitlines()
            i = next((j for j, l in enumerate(t) if l.startswith("Codigo do Ativo")), None)
            if i is None:
                raise ValueError("SND: resposta sem cabecalho Codigo do Ativo")
            partes.append(pd.read_csv(io.StringIO("\n".join(t[i:])), sep="\t", dtype=str, quoting=3))
    except (requests.ConnectionError, requests.Timeout) as erro:
        offline(erro)
        candidatos = sorted((p for p in CACHE_CVM.glob("snd_*_v2.pkl") if p.with_suffix(".pkl.json").exists()),
                            reverse=True)
        if not candidatos:
            raise RuntimeError("SND offline sem snapshot persistido com manifesto confiavel") from erro
        manifest = valida_manifesto_snapshot(candidatos[0], URL_SND)
        s = valida_snd(le_pickle(candidatos[0]))
        aviso_fonte("SND", manifest["checked_at"], erro)
        return s
    a = pd.concat(partes, ignore_index=True)
    a.columns = a.columns.str.strip()
    a = a.apply(lambda s: s.str.strip())
    emp = next((c for c in a.columns if c.lower().startswith("empresa") or "emissor" in c.lower()), None)
    s = pd.concat([pd.DataFrame({"codigo": a["Codigo do Ativo"], "cnpj_em": a.CNPJ.str.replace(r"\D", "", regex=True),
                                 "venc": pd.to_datetime(a[c], format="%d/%m/%Y", errors="coerce").dt.strftime("%Y-%m-%d"),
                                 "juros": pd.to_numeric(a["Juros Criterio Novo - Taxa"].str.replace(",", "."), errors="coerce"),
                                 "empresa": a[emp] if emp else ""})
                   for c in ("Data de Vencimento", "Data de Saida / Novo Vencimento")]).dropna(subset=["venc"]).drop_duplicates()
    valida_snd(s)
    grava_pickle(f, s)
    grava_manifesto(f, URL_SND)
    for velho in CACHE_CVM.glob("snd_*_v2.pkl"):            # so o snapshot de hoje fica
        if velho != f:
            velho.unlink(missing_ok=True)
            velho.with_suffix(".pkl.json").unlink(missing_ok=True)
    FONTES_AVISOS.pop("SND", None)
    return s


def cadastro_snd():
    CACHE_CVM.mkdir(parents=True, exist_ok=True)
    return _snd(date.today())


def valida_snd(frame):
    if not isinstance(frame, pd.DataFrame) or not {"codigo", "cnpj_em", "venc", "juros", "empresa"}.issubset(frame.columns) \
            or frame.empty or not frame.codigo.fillna("").str.strip().ne("").any():
        raise ValueError("SND: snapshot vazio ou schema invalido")
    return frame


def nomeia_cvm(deb, snd):
    """Codigo ausente na CVM -> SND por CNPJ do emissor + vencimento (empate: cupom). Varias series: 'A/B'."""
    sem = deb.codigo.eq("")
    if not sem.any():
        return deb.groupby(["fundo", "codigo"], as_index=False).v.sum()
    m = deb.loc[sem, ["cnpj_em", "venc", "cupom"]].drop_duplicates().merge(snd, on=["cnpj_em", "venc"])
    m["bate"] = (m.juros - m.cupom).abs().lt(0.01)
    m = m[m.bate | ~m.groupby(["cnpj_em", "venc", "cupom"]).bate.transform("any")]
    nome = m.groupby(["cnpj_em", "venc", "cupom"], as_index=False).codigo.agg(lambda c: "/".join(sorted(set(c))))
    achou = pd.Series(deb.loc[sem, ["cnpj_em", "venc", "cupom"]].merge(nome, how="left").codigo.values,
                      index=deb.index[sem])
    deb.loc[sem, "codigo"] = achou.fillna("sem codigo: " + (deb.emissor + " " + deb.venc).str.strip()[sem])
    return deb.groupby(["fundo", "codigo"], as_index=False).v.sum()


def _pais(holdings):
    pais = {}
    for pai, filho in zip(holdings.pai.to_numpy(), holdings.filho.to_numpy()):
        pais.setdefault(filho, set()).add(pai)
    return pais


def qualidade_cvm(pl, cota, deb):
    """Quarentena objetiva, antes de dividir; propagacao por cotas positivas reais."""
    universo = pd.Index(sorted(set(pl.index) | set(deb.fundo) | set(cota.pai)))
    validas = deb.loc[np.isfinite(deb.v), ["fundo", "v"]]
    direto = validas.groupby("fundo").v.sum()
    holdings = cota[np.isfinite(cota.v) & cota.v.gt(0) & cota.pai.ne(cota.filho)]
    material = validas.assign(v=validas.v.abs()).groupby("fundo").v.sum().add(holdings.groupby("pai").v.sum(), fill_value=0)
    ambiguos = pl.attrs.get("cvm_ambiguous_pl", {})
    valor = pl.reindex(universo).to_numpy(float)
    investimento = material.reindex(universo).fillna(0).to_numpy(float)
    amb = universo.isin(list(ambiguos))
    ruim = ~np.isfinite(valor) | (valor <= 0)
    simbolico = (valor <= .01) & (investimento >= 1)
    roots = {}
    for i in np.flatnonzero(amb | ruim | simbolico):
        cnpj = universo[i]
        roots[cnpj] = {"cnpj": cnpj,
                       "reason": ("PLs publicados distintos para mesma classe; PL de subclasses nao inferido" if amb[i]
                                  else "PL publicado ausente, nao finito ou nao positivo" if ruim[i]
                                  else "PL publicado simbolico (ate R$ 0,01) com investimento direto material"),
                       "pl": float(valor[i]) if np.isfinite(valor[i]) else None,
                       "direct_investment": float(investimento[i])}
        if amb[i]:
            roots[cnpj]["published_pl_values"] = ambiguos[cnpj]
    pais, fontes = _pais(holdings), {}
    for raiz in roots:
        pendentes, visitados = [raiz], set()
        while pendentes:
            fundo = pendentes.pop()
            if fundo in visitados:
                continue
            visitados.add(fundo)
            fontes.setdefault(fundo, set()).add(raiz)
            pendentes.extend(pais.get(fundo, ()))
    plv = pl.to_dict()
    return {cnpj: {"sources": [roots[r] for r in sorted(origens)],
                   "reason": roots[cnpj]["reason"] if cnpj in roots else "Cotas positivas de fundo em quarentena",
                   "cnpj": cnpj, "pl": float(plv[cnpj]) if cnpj in plv and np.isfinite(plv[cnpj]) else None,
                   "direct_fin": float(direto.get(cnpj, 0)), "complete_fin": None}
            for cnpj, origens in fontes.items()}


def explode_cvm(pl, cota, deb, peers):
    """Abre cotas de fundos investidos ate 10 niveis; nao abre FIDC/FII/FIAGRO sem CDA."""
    if len(peers) == 0:
        raise RuntimeError("CVM: nenhum peer presente no PL; confira identidades CNPJ/schema e cobertura do mes")
    qualidade = qualidade_cvm(pl, cota, deb)
    seguro = pl.mask(pl.index.isin(qualidade))
    cota = cota[np.isfinite(cota.v) & cota.v.gt(0) & cota.pai.ne(cota.filho)]
    front = pd.DataFrame({"peer": peers, "veic": peers, "f": 1.0})
    achou, fora = [], []
    for _ in range(10):
        if front.empty:
            break
        achou.append(front.merge(deb, left_on="veic", right_on="fundo").assign(fin=lambda x: x.v * x.f))
        nx = front.merge(cota, left_on="veic", right_on="pai")
        sem = ~nx.filho.isin(pl.index)                     # cota de fundo sem CDA (FIDC/FII/FIAGRO): nao abre
        fora.append(pd.Series((nx.f * nx.v)[sem].to_numpy(), index=nx.peer[sem].to_numpy()))
        nx["f"] = nx.f * nx.v / nx.filho.map(seguro)
        front = nx[np.isfinite(nx.f) & (nx.f > 0)].groupby(["peer", "filho"], as_index=False).f.sum() \
            .rename(columns={"filho": "veic"})
    x = pd.concat(achou, ignore_index=True).groupby(["peer", "codigo"], as_index=False).fin.sum()
    x = x[x.fin.round(2) != 0]
    x = x.assign(perc_pl=x.fin / x.peer.map(seguro) * 100)
    seguros_por_fundo = x.groupby("peer").fin.sum()
    for cnpj, q in qualidade.items():
        if cnpj in peers:
            q["safe_fin"] = float(seguros_por_fundo.get(cnpj, 0))
    x.attrs["quality"] = {cnpj: q for cnpj, q in qualidade.items() if cnpj in peers}
    fora = pd.concat(fora).groupby(level=0).sum() if fora else pd.Series(dtype=float)
    x.attrs["nao_aberto"] = (fora.reindex(peers).fillna(0) / seguro.reindex(peers) * 100).to_dict()   # % PL
    return x


def le_peers(grupos=None):
    CACHE_CVM.mkdir(parents=True, exist_ok=True)
    CVM_FONTES.clear()
    pub, sem_rede = indice_cvm()
    todos = sorted(pub)
    if not todos:
        sys.exit("Nenhum mes CDA encontrado no indice da CVM.")
    snd = cadastro_snd()
    grupos = le_grupos_peers() if grupos is None else grupos
    cnpj = universo_peers(grupos)
    fmt = {c: formata_cnpj(c) for c in cnpj}
    feitos, meses, qualidade_meses, cobertura_fundos, nao_aberto, zeros = {}, todos[-MESES_PEERS:], {}, {}, {}, {}
    log("CVM: lendo resumos locais; download somente para fontes novas/alteradas...")
    while True:
        falta = [m for m in meses if m not in feitos]
        if sem_rede:
            for m in falta:
                if not caminho_resumo_cvm(m, pub[m]).exists():
                    raise RuntimeError(f"CVM offline: janela ampliada exige resumo ausente {caminho_resumo_cvm(m, pub[m]).name}")
        with ThreadPoolExecutor(2) as ex:                    # so baixa/le o que falta; o resto ja esta no cache
            arquivos = list(ex.map(lambda m: resumo_cvm(m, pub[m], not sem_rede), falta))
        for m, f in zip(falta, arquivos):
            mes = f"{m[:4]}-{m[4:]}"
            CVM_FONTES[m] = f
            pl, cota, deb, em, _ = le_pickle(f)
            EMIS_CVM.append(em)
            presentes = [fmt[c] for c in cnpj if fmt[c] in pl.index]
            if not presentes:
                warning = f"CVM {m}: nenhum peer presente no PL; mes excluido, nao e carteira vazia"
                log("ATENCAO: " + warning)
                FONTES_AVISOS[f"Cobertura CVM {m}"] = {"warning": warning}
                feitos[m] = None, None, list(cnpj.values())
                continue
            x = explode_cvm(pl, cota, nomeia_cvm(deb, snd), presentes)
            qualidade_meses[mes] = {cnpj[canonical_cnpj(c)]: q for c, q in x.attrs["quality"].items()}
            nao_aberto[mes] = {cnpj[canonical_cnpj(c)]: v for c, v in x.attrs["nao_aberto"].items()}
            holdings = set(x.peer[x.perc_pl.notna()].map(canonical_cnpj))
            # PL valido + cotas entregues + nenhuma debenture no look-through = carteira com 0 (nao 'sem carteira')
            com_cotas = set(cota.pai[np.isfinite(cota.v) & cota.v.gt(0) & cota.pai.ne(cota.filho)])
            zeros[mes] = {n: float(pl[fmt[c]]) for c, n in cnpj.items()
                          if c not in holdings and fmt[c] in com_cotas and fmt[c] not in x.attrs["quality"]
                          and np.isfinite(pl[fmt[c]]) and pl[fmt[c]] > 0}
            cobertura_fundos[mes] = {n: ("quarantine" if fmt[c] in x.attrs["quality"] else
                                         "available" if c in holdings or n in zeros[mes] else
                                         "missing_holdings" if fmt[c] in pl.index else "missing_pl")
                                     for c, n in cnpj.items()}
            if x.empty and not x.attrs["quality"]:
                warning = f"CVM {m}: nenhuma posicao de debentures identificada dos peers; mes excluido"
                log("ATENCAO: " + warning)
                FONTES_AVISOS[f"Cobertura CVM {m}"] = {"warning": warning}
            x = x.assign(mes=mes)
            financeiro = x.fin.sum()
            conf = x.fin[x.codigo.eq("(confidencial)")].sum() / financeiro * 100 if financeiro else 0.
            feitos[m] = x, conf, [n for n, status in cobertura_fundos[mes].items() if status.startswith("missing")]
        abertos = [m for m in meses if feitos[m][0] is not None and feitos[m][1] < 20
                   and (not feitos[m][0].empty or qualidade_meses.get(f"{m[:4]}-{m[4:]}"))]
        if len(abertos) >= MESES_PEERS or meses[0] == todos[0]:
            break
        meses = todos[-(len(meses) + MESES_PEERS - len(abertos)):]
    if not abertos:
        raise RuntimeError("CVM sem meses com carteiras/PL dos peers; verificar schema/CNPJ e cobertura, nao publicar vazio")
    abertos = abertos[-MESES_PEERS:]
    df = pd.concat([feitos[m][0] for m in abertos], ignore_index=True)
    df = df.assign(fundo=df.peer.map(canonical_cnpj).map(cnpj), fin=df.fin.round(2))
    df = df[["mes", "fundo", "codigo", "fin", "perc_pl"]].rename(columns={"perc_pl": "pct"})
    df = df.dropna(subset=["mes", "fundo", "codigo"])
    df["fundo"] = df.fundo.astype(str).str.strip()
    df["codigo"] = df.codigo.astype(str).str.strip()
    ok = ~df.codigo.str.lower().str.startswith("sem codigo")
    df.loc[ok, "codigo"] = df.loc[ok, "codigo"].str.upper()
    df["fin"] = num_col(df.fin).fillna(0)
    df["pct"] = num_col(df.pct)
    df = df.groupby(["mes", "fundo", "codigo"], as_index=False)[["fin", "pct"]].sum(min_count=1)
    cobertura = []
    for m in abertos:
        mes = f"{m[:4]}-{m[4:]}"
        validas = df[df.mes.eq(mes) & df.pct.notna()]
        financeiro = validas.fin.sum()
        sem_codigo = validas.loc[validas.codigo.str.lower().str.startswith("sem codigo"), "fin"].sum()
        cobertura.append([mes, validas.fundo.nunique(), financeiro / 1e9,
                          sem_codigo / financeiro * 100 if financeiro else np.nan,
                          ", ".join(feitos[m][2]) + f" | {len(qualidade_meses.get(mes, {}))} em quarentena (excluidos)"])
    meses_df = pd.DataFrame(cobertura, columns=["mes", "peers_com_carteira", "financeiro_bi", "pct_sem_codigo",
                                                "peers_sem_carteira"]).sort_values("mes", ascending=False).round(2)
    log(f"  {len(df):,} linhas; {df.fundo.nunique()} fundos; {df.mes.nunique()} meses abertos ({df.mes.min()} a {df.mes.max()})")
    df.attrs["quality_months"] = {mes: q for mes, q in qualidade_meses.items()
                                 if mes in set(df.mes) or mes.replace("-", "") in abertos}
    df.attrs["coverage_months"] = {mes: q for mes, q in cobertura_fundos.items() if mes.replace("-", "") in abertos}
    df.attrs["peer_groups"] = grupos
    df.attrs["unopened"] = {mes: v for mes, v in nao_aberto.items() if mes.replace("-", "") in abertos}
    df.attrs["zero_pl"] = {mes: v for mes, v in zeros.items() if v and mes.replace("-", "") in abertos}
    return df, meses_df


# ============================== MERCADO INTEIRO (CDA de todos os fundos) ==============================
def cache_mercado(f):
    return CACHE_CVM / f"mercado_{Path(f).stem}_v{VERSAO_MERCADO}.pkl"


def cache_universo(f):
    """So nomes/papeis dos FICs e masters do mes; a carteira vem de cache_mercado."""
    return CACHE_CVM / f"universo_{Path(f).stem}_v{VERSAO_MERCADO}.{VERSAO_UNIVERSO}.pkl"


def fundos_com_debentures(cota, deb):
    relevantes = set(deb.loc[np.isfinite(deb.v) & deb.v.ne(0), "fundo"])
    pais = _pais(cota.loc[np.isfinite(cota.v) & cota.v.gt(0) & cota.pai.ne(cota.filho)])
    pendentes = list(relevantes)
    while pendentes:
        for pai in pais.get(pendentes.pop(), ()):
            if pai not in relevantes:
                relevantes.add(pai)
                pendentes.append(pai)
    return relevantes


def assinatura_snd(snd, scope):
    if not scope:
        return None
    keys = pd.DataFrame(scope, columns=["cnpj_em", "venc"]).drop_duplicates()
    relevant = snd.merge(keys, on=["cnpj_em", "venc"])[["cnpj_em", "venc", "juros", "codigo"]]
    relevant = relevant.sort_values(["cnpj_em", "venc", "codigo", "juros"])
    return hashlib.sha256(pd.util.hash_pandas_object(relevant, index=False).values.tobytes()).hexdigest()


def mercado_mes(f, snd, resumo):
    """Debentures de TODOS os fundos do CDA, abrindo cotas com PL publicado (ate 15 niveis). Cache por mes."""
    destino, origem = cache_mercado(f), identidade_cache(f)
    pl, cota, deb, em, nomes = resumo
    scope = list(deb.loc[deb.codigo.eq(""), ["cnpj_em", "venc"]].drop_duplicates()
                 .itertuples(index=False, name=None)) if deb.codigo.eq("").any() else []
    key = chave_cache([origem, VERSAO_MERCADO, assinatura_snd(snd, scope)])
    if destino.exists():
        cached = le_pickle(destino)
        if cached.attrs.get("base_cache", {}).get("key") == key:
            return cached
    relevantes = fundos_com_debentures(cota, deb)
    qualidade = qualidade_cvm(pl, cota, deb)
    seguro = pl.mask(pl.index.isin(qualidade))
    deb = nomeia_cvm(deb, snd)
    fundos = pd.Index(sorted(set(pl.index) | set(deb.fundo) | set(cota.pai)))
    cotas = cota[cota.filho.isin(pl.index) & (cota.pai != cota.filho) & np.isfinite(cota.v) & cota.v.gt(0)].copy()
    cotas["peso"] = cotas.v / cotas.filho.map(seguro)
    cotas = cotas[np.isfinite(cotas.peso) & (cotas.peso > 0)]
    w = sparse.csr_matrix((cotas.peso.to_numpy(float), (fundos.get_indexer(cotas.pai), fundos.get_indexer(cotas.filho))),
                          shape=(len(fundos), len(fundos)))
    codigos = pd.Index(deb.codigo.unique())
    d = sparse.csr_matrix((deb.v.to_numpy(float), (fundos.get_indexer(deb.fundo), codigos.get_indexer(deb.codigo))),
                          shape=(len(fundos), len(codigos)))
    total, passo = d.copy(), d
    for _ in range(15):
        passo = w @ passo
        passo.data[np.abs(passo.data) < 1] = 0
        passo.eliminate_zeros()
        if not passo.nnz:
            break
        total = total + passo
    total = total.tocoo()
    out = pd.DataFrame({"cnpj": fundos.take(total.row), "codigo": codigos.take(total.col), "fin": total.data})
    out = out[out.fin.abs() >= 1].copy()
    out["pct"] = out.fin / out.cnpj.map(seguro) * 100
    nomes_fundos = pd.Series(fundos, index=fundos).map(nomes).fillna("").str.strip()
    rotulos = {cnpj: f"{nome or cnpj} [{cnpj}]" for cnpj, nome in zip(fundos, nomes_fundos.to_numpy(object))}
    seguros_por_fundo = out.groupby("cnpj").fin.sum()
    for cnpj, q in qualidade.items():
        q["safe_fin"] = float(seguros_por_fundo.get(cnpj, 0))
    plv = pl.to_dict()
    portfolios = {rotulos[cnpj]: {"cnpj": cnpj,
                                  "pl": float(plv[cnpj]) if cnpj in plv and np.isfinite(plv[cnpj]) else None,
                                  "quality": qualidade.get(cnpj)}
                  for cnpj in set(out.cnpj) | (set(qualidade) & relevantes)}
    out["fundo"] = out.cnpj.map(rotulos)
    out = out[["fundo", "codigo", "fin", "pct"]]
    out.attrs = {"portfolios": portfolios, "base_cache": {"key": key, "snd_scope": scope}}
    if identidade_cache(f) != origem:
        raise RuntimeError("Fonte CVM mudou durante o calculo; cache nao gravado")
    grava_pickle(destino, out)
    return out


def classificada(frame, papeis):
    """Carteiras do mes so dos fundos com papel (FIC/MASTER); `frame` perde os attrs (nao copiar o catalogo)."""
    portfolios = frame.attrs.get("portfolios", {})
    if not portfolios and not frame.empty:
        raise RuntimeError("Cache do mercado sem identidades individuais para classificar masters/FICs")
    frame.attrs = {}
    selected = {nome: p for nome, p in portfolios.items() if nome in papeis}
    result = frame.loc[frame.fundo.isin(selected)].copy()
    result.attrs = {"portfolios": selected, "universe_roles": {nome: papeis[nome] for nome in selected}}
    return result


@dataclass
class MercadoInteiro:
    arquivos: list            # (mes, (cache do mercado, papeis))
    fundos: list
    codigos: set
    ultimo_mes_fundo: dict
    codigos_atuais: set
    cobertura: list
    posicoes: int
    classificacao: dict = _field(default_factory=dict)
    papeis: dict = _field(default_factory=dict)   # fundo -> FIC/MASTER


def cadastro_mercado():
    pasta = CACHE / "cadastro_cvm"
    arquivo = pasta / "registro_fundo_classe.zip"

    def ultimo_valido(erro):
        """Ultimo cadastro valido guardado, avisando a idade (falha de rede OU download invalido)."""
        manifest = valida_manifesto_snapshot(arquivo, CADASTRO_URL)
        cadastro = load_registration(arquivo)
        if not cadastro.records:
            raise ValueError("Cadastro CVM offline sem registros validos")
        freshness = aviso_fonte("Cadastro CVM", manifest["checked_at"], erro)
        cadastro.metadata["freshness"] = freshness
        cadastro.metadata["warning"] += " " + freshness["warning"]
        return cadastro

    if not snapshot_atual(arquivo, CADASTRO_URL):
        try:
            tmp = baixa(CADASTRO_URL, arquivo, timeout=(15, 300))
        except (requests.ConnectionError, requests.Timeout) as erro:
            return ultimo_valido(offline(erro))
        try:
            try:
                if not load_registration(tmp).records:
                    raise ValueError("Cadastro CVM sem registros validos")
            except (ValueError, zipfile.BadZipFile) as erro:
                if not arquivo.exists():
                    raise ValueError("Cadastro CVM baixado é inválido (não é um ZIP de cadastro; possível página do proxy) "
                                     "e não há cadastro anterior guardado") from erro
                log(f"  Cadastro CVM baixado é inválido ({type(erro).__name__}); usando o último cadastro válido")
                return ultimo_valido(erro)
            os.replace(tmp, arquivo)
            grava_manifesto(arquivo, CADASTRO_URL)
        finally:
            tmp.unlink(missing_ok=True)
    FONTES_AVISOS.pop("Cadastro CVM", None)
    return load_registration(arquivo)


def assinatura_classificacao(cadastro, scope):
    vazio = {}
    return chave_cache([[key, family_status(cadastro.records.get(key, vazio).get("family")),
                         cadastro.records.get(key, vazio).get("fic"), cadastro.records.get(key, vazio).get("conflicts")]
                        for key in sorted(scope)])


def mercado_classificado_mes(source, snd, cadastro):
    """(carteiras de FICs/masters do mes, % confidencial, (cache do mercado, papeis), veio do cache?)."""
    base, destino, origem = cache_mercado(source), cache_universo(source), identidade_cache(source)
    contexto = lambda scope, snd_scope: chave_cache([origem, identidade_cache(base), VERSAO_MERCADO, VERSAO_UNIVERSO,
                                                     assinatura_classificacao(cadastro, scope),
                                                     assinatura_snd(snd, snd_scope)])
    if destino.exists() and base.exists():
        marca = le_pickle(destino)
        if marca.get("key") == contexto(marca.get("scope", []), marca.get("snd_scope", [])):
            x = classificada(le_pickle(base), marca["papeis"])
            if marca.get("rows") != len(x):
                raise RuntimeError("Cache masters/FICs perdeu linhas; arquivo nao reutilizado")
            return x, marca["confidential"], (base, marca["papeis"]), True
    pl, cotas, deb, em, nomes = le_pickle(source)
    oculto = deb.loc[deb.codigo.eq("(confidencial)"), "v"].sum() / max(1, deb.v.sum())
    if oculto > .05:
        return None, oculto, None, False
    roles = roles_from_holdings(cotas, cadastro)
    frame = mercado_mes(source, snd, (pl, cotas, deb, em, nomes))
    portfolios = frame.attrs.get("portfolios", {})
    scope = {canonical_cnpj(p["cnpj"]) for p in portfolios.values()}
    scope.update(map(canonical_cnpj, cotas.loc[np.isfinite(cotas.v) & cotas.v.gt(0), ["pai", "filho"]].to_numpy().ravel()))
    scope.discard("")
    snd_scope = frame.attrs.get("base_cache", {}).get("snd_scope", [])
    papeis = {nome: roles[_digitos(str(p["cnpj"]))] for nome, p in portfolios.items() if _digitos(str(p["cnpj"])) in roles}
    result = classificada(frame, papeis)
    if identidade_cache(source) != origem:
        raise RuntimeError("Fonte CVM mudou durante a classificacao; cache nao gravado")
    grava_pickle(destino, {"key": contexto(scope, snd_scope), "scope": sorted(scope), "rows": len(result),
                           "confidential": float(oculto), "snd_scope": snd_scope, "papeis": papeis})
    return result, oculto, (base, papeis), False


def le_mercado(meses):
    """Carteiras individuais de FICs oficiais e masters FIF investidos por FICs."""
    snd, cadastro = cadastro_snd(), cadastro_mercado()
    arquivos, fundos, codigos, ultimos, cobertura = [], set(), set(), {}, []
    atuais, posicoes, papeis_fundo = set(), 0, {}
    for mes in sorted(meses):
        ym = mes.replace("-", "")
        encontrados = list(CACHE_CVM.glob(f"{ym}_*_v{VERSAO_CVM}.pkl"))
        if not encontrados:
            raise FileNotFoundError(f"Resumo CVM ausente para {mes}")
        f = CVM_FONTES.get(ym)
        if f is None:
            if len(encontrados) != 1:
                raise RuntimeError(f"CVM {mes}: multiplas fontes locais; indice verificado necessario")
            f = encontrados[0]
        x, oculto, arquivo, cached = mercado_classificado_mes(f, snd, cadastro)
        if oculto > .05:
            log(f"  Mercado {mes}: {oculto:.1%} das debentures confidenciais; mes ignorado")
            continue
        portfolios = x.attrs.get("portfolios", {})
        papeis = list(x.attrs.get("universe_roles", {}).values())
        if x.empty and not portfolios:
            log(f"  Mercado {mes}: sem posicoes de debentures elegiveis")
            continue
        nomes = set(x.fundo.unique()) | set(portfolios)
        atuais = set(x.codigo.unique())
        fundos.update(nomes)
        codigos.update(atuais)
        ultimos.update({nome: mes for nome in nomes})
        papeis_fundo.update(x.attrs.get("universe_roles", {}))
        invalidos = {nome for nome, p in portfolios.items() if p.get("quality")}
        # masters ja estao dentro do look-through dos FICs: somar os dois contaria a carteira duas vezes (auditoria 2.1)
        validas = x[~x.fundo.isin(invalidos) & x.fundo.map(x.attrs.get("universe_roles", {})).ne("MASTER")]
        financeiro = validas.fin.sum()
        sem_codigo = validas.loc[validas.codigo.str.lower().str.startswith("sem codigo"), "fin"].sum()
        cobertura.append([mes, len(nomes), rnd(financeiro / 1e9, 2),
                          rnd(sem_codigo / financeiro * 100, 2) if financeiro else None,
                          f"{len(nomes) - len(invalidos)} validos; {len(invalidos)} em quarentena; financeiro somente valido, "
                          "so FICs (masters ja contidos nos FICs)"])
        arquivos.append((mes, arquivo))
        posicoes += len(x)
        log(f"  Mercado {mes}: {x.fundo.nunique():,} fundos com debentures; {len(x):,} posicoes" + (" (cache)" if cached else ""))
        log(f"    Universo: {papeis.count('FIC'):,} FICs; {papeis.count('MASTER'):,} masters; {len(invalidos):,} em quarentena")
    if not arquivos:
        raise RuntimeError("Nenhum mes com masters/FICs classificados e debentures elegiveis. Confira o cadastro CVM.")
    return MercadoInteiro(arquivos, sorted(fundos), codigos, ultimos, atuais, cobertura, posicoes, cadastro.metadata,
                          papeis_fundo)


def compacta_mercado(mercado, meses, ativos, primeiro_fundo):
    """Mercado em registros (ativo uint16, %PL float32) gzip+base64; MI[fundo] = [mes, inicio, quantidade].
    Um mes por vez em memoria; dentro do mes os fundos em ordem alfabetica e as linhas na ordem do cache."""
    if not mercado.arquivos:
        raise RuntimeError("Mercado sem arquivos mensais para compactar")
    if len(ativos) > 65536:
        raise ValueError("Formato do mercado suporta ate 65536 ativos")
    midx = {mes: i for i, mes in enumerate(meses)}
    fidx = {nome: primeiro_fundo + i for i, nome in enumerate(mercado.fundos)}
    indice = [[] for _ in mercado.fundos]
    pls = {fi: [None] * len(meses) for fi in fidx.values()}
    qualidade = {fi: [None] * len(meses) for fi in fidx.values()}
    cursor, observados, blocos = 0, set(), []
    for mes, (base, papeis) in mercado.arquivos:
        frame = classificada(le_pickle(base), papeis)
        portfolios, mi = frame.attrs["portfolios"], midx[mes]
        frame.attrs = {}
        if frame.empty and not portfolios:
            raise RuntimeError(f"Mercado {mes}: cache ficou vazio durante a geracao")
        presentes = set(frame.fundo)
        for nome, portfolio in portfolios.items():
            fi = fidx[nome]
            observados.add(nome)
            pls[fi][mi], qualidade[fi][mi] = portfolio.get("pl"), portfolio.get("quality")
            if nome not in presentes:
                if not portfolio.get("quality"):
                    raise RuntimeError(f"Mercado {mes}/{nome}: carteira vazia sem quarentena")
                indice[fi - primeiro_fundo].append([mi, cursor, 0])
        if frame.empty:
            continue
        frame = frame.sort_values("fundo", kind="stable")
        ids = frame.codigo.map(ativos)
        fundo = frame.fundo.to_numpy()
        if ids.isna().any():
            raise RuntimeError(f"Mercado {mes}/{fundo[np.flatnonzero(ids.isna().to_numpy())[0]]}: "
                               "ativo ausente do cadastro do payload")
        inicios = np.flatnonzero(np.r_[True, fundo[1:] != fundo[:-1]])
        for nome, ini, n in zip(fundo[inicios], inicios, np.diff(np.r_[inicios, len(fundo)])):
            fi = fidx[nome]
            observados.add(nome)
            if nome not in portfolios:
                grupo = frame.iloc[ini:ini + n]
                percentual = grupo.pct.sum(min_count=1)
                pls[fi][mi] = rnd(grupo.fin.sum() / percentual * 100, 0) if abs(percentual) > 1e-9 else None
            indice[fi - primeiro_fundo].append([mi, cursor + int(ini), int(n)])
        bloco = np.empty(len(frame), dtype=np.dtype([("ativo", "<u2"), ("pct", "<f4")]))
        bloco["ativo"] = ids.to_numpy(dtype="<u2")
        bloco["pct"] = np.round(frame.pct.to_numpy(dtype="f8"), 4).astype("<f4")
        blocos.append(bloco.tobytes())
        cursor += len(frame)
    if cursor != mercado.posicoes or observados != set(mercado.fundos):
        raise RuntimeError("Mercado inteiro: conservacao de fundos/posicoes falhou")
    encoded = base64.b64encode(gzip.compress(b"".join(blocos), compresslevel=6, mtime=0)).decode("ascii")
    log(f"  Mercado: {len(mercado.fundos):,} fundos; {cursor:,} posicoes; {len(encoded) / 1e6:.1f} MB comprimidos")
    return {"M": encoded, "MI": indice,
            "MF": [[nome, "m", mercado.ultimo_mes_fundo[nome], mercado.papeis.get(nome, "")] for nome in mercado.fundos],
            "MP": pls, "MQ": qualidade, "Qm": mercado.cobertura, "MCOUNT": cursor, "MU": mercado.classificacao}


# ============================== DESEMPENHO (INF_DIARIO) ==============================
def le_cotas_zip(path, scope, inicio, fim):
    """Linhas do CSV so dos fundos/datas do escopo, inclusive observacoes invalidas.
    O CNPJ da classe tem precedencia sobre o legado, sem cair para o pai. Linhas de subclasse e duplicatas
    conflitantes nao definem cota unica da classe."""
    scope = {canonical_cnpj(c) for c in scope} - {""}
    inicio, fim = sql_data(inicio), sql_data(fim)
    values, invalid = {}, {}
    schemas = 0
    with zipfile.ZipFile(path) as archive:
        for name in sorted(archive.namelist()):
            if not name.casefold().endswith(".csv"):
                continue
            with archive.open(name) as binary, io.TextIOWrapper(binary, encoding="latin1", newline="") as text:
                reader = csv.DictReader(text, delimiter=";")   # INF_DIARIO oficial e latin-1; campos usados sao ASCII
                columns = {str(c).strip().lstrip("\ufeffï»¿").upper(): c for c in (reader.fieldnames or [])}
                id_col = columns.get("CNPJ_FUNDO_CLASSE") or columns.get("CNPJ_FUNDO")
                if not id_col or not {"DT_COMPTC", "VL_QUOTA"}.issubset(columns):
                    raise ValueError(f"INF_DIARIO {name}: CNPJ/DT_COMPTC/VL_QUOTA ausentes")
                schemas += 1
                subclasses = [raw for col, raw in columns.items()
                              if "SUBCLASSE" in col and (col.startswith("ID_") or col.startswith("CNPJ_"))]
                dia_col, cota_col = columns["DT_COMPTC"], columns["VL_QUOTA"]
                for row in reader:
                    cnpj = canonical_cnpj(row.get(id_col))
                    if cnpj not in scope:
                        continue
                    day = (row.get(dia_col) or "").strip()
                    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
                        continue
                    try:
                        date.fromisoformat(day)
                    except ValueError:
                        continue
                    if day < inicio or day > fim:
                        continue
                    key = (cnpj, day)
                    if any((row.get(col) or "").strip() for col in subclasses):
                        invalid[key] = "cota de subclasse: classe ambigua"
                        values.pop(key, None)
                        continue
                    try:
                        quota = float((row.get(cota_col) or "").strip().replace(",", "."))
                    except ValueError:
                        quota = float("nan")
                    if not math.isfinite(quota) or quota <= 0:
                        invalid[key] = "cota não positiva/finita"
                        values.pop(key, None)
                    elif key not in invalid:
                        if key in values and values[key] != quota:
                            invalid[key] = "cotas conflitantes na mesma data"
                            values.pop(key)
                        else:
                            values[key] = quota
    if not schemas:
        raise ValueError("INF_DIARIO ZIP sem CSV de cotas")
    return {"quotes": [[c, d, q] for (c, d), q in sorted(values.items())],
            "invalid": [[c, d, reason] for (c, d), reason in sorted(invalid.items())]}


def cotas_mes(mes, scope):
    """ZIPs historicos reaproveitados; mes atual e anterior reverificados no maximo 1x por dia."""
    scope = {canonical_cnpj(c) for c in scope} - {""}
    CACHE_COTAS.mkdir(parents=True, exist_ok=True)
    ym, hoje = mes.replace("-", ""), date.today().isoformat()
    url, raw = f"{URL_COTAS}inf_diario_fi_{ym}.zip", CACHE_COTAS / f"inf_diario_fi_{ym}.zip"
    periodo = pd.Period(mes, "M")
    refresh = periodo >= pd.Period(date.today(), "M") - 1
    parsed, source_name = None, f"Cotas CVM {mes}"
    attempt_path = raw.with_suffix(".attempt.json")
    tentativa = lambda state, erro=None: save_json_atomic(attempt_path, {"day": hoje, "state": state} | (
        {"error": f"{type(erro).__name__}: {erro}"} if erro is not None else {}))
    valid_raw = raw.exists() and raw.with_suffix(".zip.json").exists()
    if valid_raw:
        valida_manifesto_snapshot(raw, url)
    if not valid_raw or (refresh and not snapshot_atual(raw, url)):
        attempt = json.loads(attempt_path.read_text(encoding="utf-8")) if attempt_path.exists() else {}
        attempted_today = attempt.get("day") == hoje
        if attempted_today:
            if attempt.get("state") != "offline":
                raise RuntimeError(f"{source_name}: tentativa diária já realizada sem fonte utilizável: "
                                   f"{attempt.get('error', attempt.get('state'))}")
            manifest = valida_manifesto_snapshot(raw, url)
            aviso_fonte(source_name, manifest["checked_at"], RuntimeError(
                f"Tentativa diária anterior falhou: {attempt.get('error')}"))
        else:
            tentativa("pending")
        try:
            if not attempted_today:
                tmp = baixa(url, raw, timeout=(15, 300))
                try:
                    parsed = le_cotas_zip(tmp, scope, periodo.start_time, periodo.end_time)
                    os.replace(tmp, raw)
                    grava_manifesto(raw, url)
                finally:
                    tmp.unlink(missing_ok=True)
        except (requests.ConnectionError, requests.Timeout) as erro:
            if isinstance(erro, requests.exceptions.SSLError):
                tentativa("unavailable", erro)
                raise
            tentativa("offline", erro)
            aviso_fonte(source_name, valida_manifesto_snapshot(raw, url)["checked_at"], erro)
        except (requests.RequestException, OSError, ValueError, zipfile.BadZipFile) as erro:
            tentativa("unavailable", erro)
            raise
        else:
            if not attempted_today:
                tentativa("success")
                FONTES_AVISOS.pop(source_name, None)
    elif snapshot_atual(raw, url) or not refresh:
        FONTES_AVISOS.pop(source_name, None)
    manifest = valida_manifesto_snapshot(raw, url)
    identity = identidade_cache(raw)
    key = chave_cache([VERSAO_COTAS, identity, sorted(scope), manifest["checked_at"]])
    target = CACHE_COTAS / f"{ym}_v{VERSAO_COTAS}.pkl"                # um por mes (escopo novo sobrescreve)
    if parsed is None and target.exists():
        saved = le_pickle(target)
        if saved.get("key") == key:
            return saved["data"], manifest
    if parsed is None:
        parsed = le_cotas_zip(raw, scope, periodo.start_time, periodo.end_time)
    if identidade_cache(raw) != identity:
        raise RuntimeError("INF_DIARIO mudou durante a leitura; cache não gravado")
    grava_pickle(target, {"key": key, "data": parsed})
    return parsed, manifest


def le_desempenho_peers(grupos, inicio, fim, cadastro_path=None, nossos=None):
    """Cobertura de cotas independente do universo de carteiras/quarentena de PL.
    nossos = {nome: CNPJ}: cotas dos nossos fundos na mesma fonte (INF_DIARIO), devolvidas em "nossos"."""
    universo = universo_peers(grupos)
    warnings = []
    try:
        cadastro = load_registration(cadastro_path) if cadastro_path else None
        if cadastro is None:
            warnings.append("Cadastro oficial indisponível: desempenho abstém-se de classificar FICs.")
    except (OSError, ValueError, zipfile.BadZipFile) as erro:
        cadastro = None
        warnings.append(f"Cadastro oficial inválido/ausente: {type(erro).__name__}: {erro}")
    if cadastro is not None and FONTES_AVISOS.get("Cadastro CVM", {}).get("offline"):
        freshness = dict(FONTES_AVISOS["Cadastro CVM"])
        cadastro.metadata["freshness"] = freshness
        warnings.append(freshness["warning"])
    statuses = classifica_peers_cotas(universo, cadastro)
    scope = sorted(c for c, status in statuses.items() if status == "FIC")
    quotes, invalid, sources = {c: [] for c in scope}, {c: [] for c in scope}, []
    nossos = {n: canonical_cnpj(c) for n, c in (nossos or {}).items() if canonical_cnpj(c)}
    nq = {c: [] for c in nossos.values()}
    escopo = sorted(set(scope) | set(nq))
    ini, fim_ = sql_data(inicio), sql_data(fim)
    for period in (pd.period_range(inicio, fim, freq="M") if escopo else []):
        mes = str(period)
        try:
            data, manifest = cotas_mes(mes, escopo)
        except (requests.RequestException, OSError, ValueError, RuntimeError, zipfile.BadZipFile) as erro:
            warnings.append(f"Cotas CVM {mes}: indisponivel ({type(erro).__name__}: {erro}); "
                            "sem substituir por cache não verificado.")
            continue
        sources.append({"month": mes, "checked_at": manifest["checked_at"],
                        "offline": FONTES_AVISOS.get(f"Cotas CVM {mes}", {}).get("offline", False)})
        for c, d, q in data["quotes"]:
            if ini <= d <= fim_:
                (quotes if c in quotes else nq)[c].append([d, q])
        for c, d, reason in data["invalid"]:
            if ini <= d <= fim_ and c in invalid:
                invalid[c].append([d, reason])
    for warning in warnings:
        log("ATENCAO: " + warning)
    log(f"Desempenho: {len(scope)}/{len(universo)} peers FICs oficiais; {sum(bool(r) for r in quotes.values())} com cotas; "
        f"{sum(len(r) for r in invalid.values())} fundo/datas inválidos.")
    return {"start": ini, "end": fim_, "status": statuses, "quotes": quotes, "invalid": invalid,
            "sources": sources, "warnings": warnings, "registry": cadastro.metadata if cadastro is not None else None,
            "nossos": {n: {"cnpj": c, "quotes": nq[c]} for n, c in nossos.items()}}


# ============================== NOSSOS (SQL) ==============================
def data_base():
    d1 = pd.Timestamp(CAL.offset(pd.Timestamp.today().date(), -1))
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    return min(pd.to_datetime(args[0]).normalize(), d1) if args else d1


def limite_cache_uteis(base):
    """Último dia que fica em cache: 7 dias ÚTEIS antes da base. Dias depois dele voltam ao SQL."""
    base = pd.Timestamp(base).normalize()
    return pd.Timestamp(np.busday_offset(base.date(), -CACHE_DIAS_UTEIS, roll="backward"))



def posicoes_sql(a, b):
    log(f"  SQL posicoes {sql_data(a)} a {sql_data(b)}")
    df = sql(SQL_POS.format(ini=sql_data(a), fim=sql_data(b), ativos=lista(ATIVOS_NOSSOS), fundos=lista(FUNDOS)), DB_POS)
    df = df if df is not None else pd.DataFrame(columns=["date", "codigo_IAM_fundo", "codigo_IAM_ativo", "fin", "pct"])
    df = df.copy()
    df["fin"] = num_col(df["fin"]).fillna(0)
    df["pct"] = num_col(df["pct"]).fillna(0)
    return df.groupby(["date", "codigo_IAM_fundo", "codigo_IAM_ativo"], as_index=False)[["fin", "pct"]].sum()


def posicoes(ini, base):
    CACHE.mkdir(parents=True, exist_ok=True)
    partes = []
    limite = limite_cache_uteis(base)
    for m in pd.period_range(ini, base, freq="M"):
        a, b = max(m.start_time.normalize(), ini), min(m.end_time.normalize(), base)
        fechado = b == m.end_time.normalize() and b <= limite
        f = CACHE / f"pos_{m.strftime('%Y%m')}_v{VERSAO}.pkl"
        parcial = CACHE / f"pos_{m.strftime('%Y%m')}_parcial_v{VERSAO}.pkl"
        if fechado and f.exists():
            partes.append(le_pickle(f))
            continue
        # parte estável (<= limite) fica em cache parcial; só o que vem depois do limite volta ao SQL
        est_fim = min(b, limite)
        est = pd.DataFrame(columns=["date", "codigo_IAM_fundo", "codigo_IAM_ativo", "fin", "pct"])
        if est_fim >= a:
            guardado = le_pickle(parcial) if parcial.exists() else None
            if guardado is not None and guardado["a"] == a and guardado["ate"] >= est_fim:
                est = guardado["df"]
                est = est[pd.to_datetime(est.date).dt.normalize() <= est_fim]
            else:
                de = a if guardado is None or guardado["a"] != a else guardado["ate"] + pd.Timedelta(days=1)
                novo = posicoes_sql(de, est_fim)
                velho = guardado["df"] if guardado is not None and guardado["a"] == a else None
                est = pd.concat([x for x in (velho, novo) if x is not None and len(x)], ignore_index=True) if (velho is not None and len(velho)) or len(novo) else novo
                grava_pickle(parcial, {"a": a, "ate": est_fim, "df": est})
        rec = posicoes_sql(est_fim + pd.Timedelta(days=1), b) if est_fim + pd.Timedelta(days=1) <= b else None
        df = pd.concat([x for x in (est, rec) if x is not None and len(x)], ignore_index=True) if (len(est) or (rec is not None and len(rec))) else est
        if fechado:                                       # mes fechado: o arquivo do mes substitui o parcial
            grava_pickle(f, df)
            parcial.unlink(missing_ok=True)
        partes.append(df)
    df = pd.concat(partes, ignore_index=True)
    df["date"] = pd.to_datetime(df.date).dt.normalize()
    df["fundo"] = df.codigo_IAM_fundo.astype(str).str.strip().str.upper().map({k.upper(): v for k, v in FUNDOS.items()})
    df["codigo"] = df.codigo_IAM_ativo.astype(str).str.strip().str.upper()
    df["fin"] = num_col(df.fin).fillna(0)
    df["pct"] = num_col(df.pct).fillna(0) * 100                            # perc_nav vem em fracao -> % do PL
    df = df.dropna(subset=["fundo"]).groupby(["date", "fundo", "codigo"], as_index=False)[["fin", "pct"]].sum()
    return df[df.fin.abs() >= 1]                                           # linhas zeradas fora


# ============================== CADASTRO ==============================
def primeiro(k, campos):
    for c in campos:
        if k.get(c):
            return k[c], c
    return "", ""


def cadastro(cods, base):
    cods = set(cods)
    if not cods:
        return {}
    df = em_lotes(SQL_CAD, cods, DB_CAD, base=sql_data(base), campos=lista(GRUPO_CAMPOS + SETOR_CAMPOS + EXTRA_CAMPOS))
    out, raw = {}, {}
    if df.empty:
        log("ATENCAO: cadastro vazio (FUNDOS_CADASTRO_ATIVOS)")
        return out
    for r in df.itertuples(index=False):
        v = txt(r.valor_str)
        if v:
            raw.setdefault(txt(r.codigo_IAM_ativo).upper(), {})[txt(r.campo).lower()] = v
    for c, k in raw.items():
        g, fg = primeiro(k, GRUPO_CAMPOS)
        s, fs = primeiro(k, SETOR_CAMPOS)
        g = chave_nome(g)
        g = MAPA_GRUPO.get(g, g)
        cn = re.sub(r"\D", "", k.get("issuer_cnpj", ""))
        out[c] = {"grupo": g, "setor": MAPA_SETOR.get(s, s), "fg": fg, "fs": fs, "raw": k,
                  "cnpj": cn.zfill(14) if cn else "", "issuer": k.get("issuer") or k.get("emissor", ""),
                  "idxc": k.get("indexador", "")}
    return out


def irmaos_cnpj(cad, cods, base):
    """Sem grupo -> CNPJ do emissor (cadastro, SND ou CVM) -> grupo/setor (moda) dos outros papeis do mesmo CNPJ.
    Sem irmao classificado -> grupo = nome do emissor (cadastro ou CVM), fonte 'emissor'."""
    snd = cadastro_snd()
    s_cn = (snd.assign(cnpj_em=snd.cnpj_em.fillna("").str.zfill(14)).drop_duplicates("codigo").set_index("codigo").cnpj_em
            if len(snd) else pd.Series(dtype=str))
    s_cn = s_cn[s_cn.str.strip("0") != ""]
    cvm = (pd.concat(EMIS_CVM, ignore_index=True).drop_duplicates("codigo").set_index("codigo")
           if EMIS_CVM else pd.DataFrame(columns=["cnpj", "emissor"]))
    s_emp = (snd.drop_duplicates("codigo").set_index("codigo").empresa.fillna("")
             if "empresa" in snd else pd.Series(dtype=str))

    def cnpj_de(c, k=None):
        k = k if k is not None else cad.get(c, {})
        return k.get("cnpj") or s_cn.get(c, "") or (cvm.cnpj.get(c, "") if c in cvm.index else "")

    sem = [c for c in cods if not cad.get(c, {}).get("grupo")]
    if not sem:
        return
    alvos = {cnpj_de(c) for c in sem} - {""}
    alvo = set(s_cn[s_cn.isin(alvos)].index) | (set(cvm[cvm.cnpj.isin(alvos)].index) if len(cvm) else set())
    pool = {**cadastro(alvo - set(cad), base), **cad}
    por = {}
    for c, k in pool.items():
        x = cnpj_de(c, k)
        if k.get("grupo") and x:
            por.setdefault(x, []).append(k)
    n_cn = n_nm = 0
    pref = {}                                       # 4 letras do codigo B3 = emissor; so vale se todos os irmaos concordam
    for c, k in pool.items():
        if k.get("grupo") and len(c) >= 6 and c[:4] not in SECURITIZADORAS:
            pref.setdefault(c[:4], set()).add(k["grupo"])
    n_px = 0
    for c in sem:
        k = cad.setdefault(c, {"raw": {}, "grupo": "", "setor": "", "fg": "", "fs": "", "cnpj": "", "issuer": "", "idxc": ""})
        L = por.get(cnpj_de(c))
        if L:
            g = pd.Series([x["grupo"] for x in L]).mode()[0]
            st = pd.Series([x["setor"] for x in L if x["grupo"] == g and x.get("setor")])
            k.update(grupo=g, fg="cnpj")
            if not k.get("setor") and len(st):
                k["setor"], k["fs"] = st.mode()[0], "cnpj"
            n_cn += 1
            continue
        gs = pref.get(c[:4])
        if gs and len(gs) == 1:
            k.update(grupo=next(iter(gs)), fg="prefixo")
            n_px += 1
            continue
        nome = k.get("issuer") or s_emp.get(c, "") or (cvm.emissor.get(c, "") if c in cvm.index else "")
        nome = re.sub(r"\s+", " ", re.sub(SUFIXOS, " ", chave_nome(nome))).strip(" .-")
        if nome:
            k.update(grupo=MAPA_GRUPO.get(nome, nome), fg="emissor")
            n_nm += 1
    log(f"  sem grupo: {len(sem)} -> {n_cn} CNPJ, {n_px} prefixo, {n_nm} nome do emissor, "
        f"{len(sem) - n_cn - n_px - n_nm} seguem sem (EMIS_CVM: {len(EMIS_CVM)} meses)")

def harmoniza(cad):
    """Fix por ticker; depois 1 setor por grupo = moda (prioriza setor_iam) ou SETOR_POR_GRUPO."""
    for c, (g, s) in TICKER_FIX.items():
        k = cad.setdefault(c, {"raw": {}, "fg": "", "fs": "", "setor": ""})
        k["grupo"], k["fg"] = g, "fix"
        if s:
            k["setor"], k["fs"] = s, "fix"
    df = pd.DataFrame([(k.get("grupo", ""), k.get("setor", ""), k.get("fs", "")) for k in cad.values()],
                      columns=["g", "s", "fs"])
    df = df[(df.g != "") & (df.s != "")]
    moda = {}
    for g, x in df.groupby("g"):
        y = x[x.fs == "setor_iam"]
        moda[g] = (y if len(y) else x).s.value_counts().index[0]
    moda.update(SETOR_POR_GRUPO)
    n = 0
    for k in cad.values():
        g = k.get("grupo")
        if g in moda and k.get("fs") != "fix" and k.get("setor") != moda[g]:
            k["setor"], k["fs"] = moda[g], (k.get("fs") or "") + " -> grupo"
            n += 1
    log(f"  harmoniza: {n} tickers com setor alinhado ao grupo")


def importar_classificacao_usuario(source, destino=None):
    source = Path(source)
    payload = source.read_bytes()
    with io.StringIO(payload.decode("utf-8-sig"), newline="") as handle:
        reader = csv.DictReader(handle, delimiter=";")
        columns = {chave_nome(name): name for name in reader.fieldnames or []}
        required = {"TICKER", "GRUPO_NOVO", "SETOR_NOVO"}
        if not required.issubset(columns):
            raise ValueError("CSV precisa das colunas Ticker, Grupo_novo e Setor_novo")
        items = {}
        for row in reader:
            if None in row:
                raise ValueError(f"CSV linha {reader.line_num}: colunas extras ou delimitador incorreto")
            codigo = txt(row.get(columns["TICKER"]))
            if not codigo:
                if any(txt(value) for value in row.values()):
                    raise ValueError(f"CSV linha {reader.line_num}: ticker ausente")
                continue
            group = txt(row.get(columns["GRUPO_NOVO"]))
            sector = txt(row.get(columns["SETOR_NOVO"]))
            if not group and not sector:
                continue
            key = chave_nome(codigo)
            item = {"codigo": codigo, "grupo": group, "setor": sector,
                    "confianca": txt(row.get(columns.get("CONFIANCA", ""))),
                    "nota": txt(row.get(columns.get("NOTA", "")))}
            if key in items and (items[key]["grupo"], items[key]["setor"]) != (group, sector):
                raise ValueError(f"CSV linha {reader.line_num}: classificacoes conflitantes para {codigo}")
            items[key] = item
    if not items:
        raise ValueError("CSV nao contem classificacoes preenchidas")
    target = Path(destino) if destino is not None else CLASSIFICACAO_USUARIO
    target.parent.mkdir(parents=True, exist_ok=True)
    save_json_atomic(target, {"versao": 1, "fonte_csv": str(source.resolve()),
                              "sha256": hashlib.sha256(payload).hexdigest(),
                              "classificacoes": items})
    log(f"Classificacao importada: {len(items)} codigos; salva em {target}")
    return items


def le_classificacao_usuario():
    if not CLASSIFICACAO_USUARIO.exists():
        return {}
    content = json.loads(CLASSIFICACAO_USUARIO.read_text(encoding="utf-8"))
    if content.get("versao") != 1 or not isinstance(content.get("classificacoes"), dict):
        raise ValueError("Configuracao de classificacao de ativos invalida")
    for key, item in content["classificacoes"].items():
        if (not isinstance(item, dict) or not isinstance(item.get("codigo"), str) or
                key != chave_nome(item["codigo"]) or
                any(not isinstance(item.get(field), str) for field in ("grupo", "setor"))):
            raise ValueError(f"Configuracao de classificacao invalida para {key}")
    return content["classificacoes"]


def aplica_classificacao_usuario(cad, cods, classificacoes):
    used = set()
    for codigo in set(cad) | set(cods):
        key = chave_nome(codigo)
        item = classificacoes.get(key)
        if item is None:
            continue
        for field in ("grupo", "setor"):
            if not isinstance(item.get(field), str):
                raise ValueError(f"Classificacao invalida para {codigo}: {field}")
        if codigo not in cad:
            if tipo_codigo(codigo) == "comp":
                cad[codigo] = dict(cad.get(codigo.split("/")[0], {}))
            else:
                cad[codigo] = {"raw": {}, "grupo": "", "setor": "", "fg": "", "fs": ""}
        target = cad[codigo]
        if item["grupo"]:
            target["grupo"], target["fg"] = item["grupo"], "CSV usuario"
        if item["setor"]:
            target["setor"], target["fs"] = item["setor"], "CSV usuario"
        used.add(key)
    if classificacoes:
        log(f"Classificacao do usuario: {len(used)}/{len(classificacoes)} codigos presentes; "
            f"{len(classificacoes) - len(used)} ausentes nesta janela (mantidos na configuracao)")


def classificacao_ativo(codigo, cad):
    tipo = tipo_codigo(codigo)
    flags = []
    if tipo == "sem":
        emissor = re.sub(r"\s+\d{4}-\d{2}-\d{2}$", "", codigo[len("sem codigo:"):].strip())
        group, sector = "s/ código: " + (emissor or "?"), SEM_CLASS
        flags.append("sem código")
    elif tipo == "conf":
        group, sector = "Confidencial", "Confidencial"
        flags.append("confidencial")
    else:
        entry = cad.get(codigo, cad.get(codigo.split("/")[0], {}))
        group, sector = entry.get("grupo") or SEM_CLASS, entry.get("setor") or SEM_CLASS
        if tipo == "comp":
            flags.append("ticker composto")
        if group == SEM_CLASS or sector == SEM_CLASS:
            flags.append("sem classificação")
    if tipo in ("sem", "conf"):
        entry = cad.get(codigo, {})
        if entry.get("fg") == "CSV usuario":
            group = entry["grupo"]
        if entry.get("fs") == "CSV usuario":
            sector = entry["setor"]
    return group, sector, flags


def exporta_grupos(cad, cods, emissores):
    """Detalhe/resumo por grupo em txt e ticker, grupo, emissor em Excel."""
    SAIDA.mkdir(parents=True, exist_ok=True)
    cols = list(GRUPO_CAMPOS + SETOR_CAMPOS)
    det = pd.DataFrame([[c, cad.get(c, {}).get("grupo", ""), cad.get(c, {}).get("setor", ""),
                         cad.get(c, {}).get("fg", ""), cad.get(c, {}).get("fs", "")]
                        + [cad.get(c, {}).get("raw", {}).get(x, "") for x in cols] for c in sorted(cods)],
                       columns=["ticker", "grupo", "setor", "fonte_grupo", "fonte_setor"] + cols)
    det["grupo"] = det.grupo.replace("", SEM_CLASS)
    det = det.sort_values(["grupo", "ticker"])
    res = []
    for g, x in det.groupby("grupo"):
        nomes = set().union(*[set(x[c]) for c in GRUPO_CAMPOS]) - {""}
        todos_set = set().union(*[set(x[c]) for c in SETOR_CAMPOS]) - {""}
        res.append({"grupo": g, "n_tickers": len(x), "n_setores": x.setor[x.setor.ne("")].nunique(),
                    "setores_usados": " | ".join(sorted(set(x.setor) - {""})),
                    "setores_todas_fontes": " | ".join(sorted(todos_set)),
                    "variantes_nome": " | ".join(sorted(nomes)), "tickers": " ".join(x.ticker)})
    res = pd.DataFrame(res).sort_values(["n_setores", "n_tickers"], ascending=False)
    det.to_csv(SAIDA / "grupos_setores_detalhe.txt", sep="\t", index=False, encoding="utf-8-sig")
    res.to_csv(SAIDA / "grupos_setores_resumo.txt", sep="\t", index=False, encoding="utf-8-sig")
    log(f"  grupos/setores: {len(res)} grupos, {int((res.n_setores > 1).sum())} com mais de 1 setor -> {SAIDA}\\grupos_setores_*.txt")

    linhas = [[c, cad.get(c, {}).get("grupo") or SEM_CLASS, emissores[c]] for c in sorted(cods)]
    arq = SAIDA / "tickers_grupos_emissores.xlsx"
    pd.DataFrame(linhas, columns=["Ticker", "Grupo", "Emissor"]).to_excel(arq, index=False, engine="openpyxl")
    log(f"  tickers/grupos/emissores: {len(linhas)} ativos -> {arq}")


def nomes_emissores(cad, cods):
    snd = cadastro_snd()
    emis_snd = (snd[snd.empresa.fillna("").ne("")].drop_duplicates("codigo").set_index("codigo").empresa
                if "empresa" in snd else pd.Series(dtype=str))
    emis_cvm = (pd.concat(EMIS_CVM, ignore_index=True).dropna(subset=["emissor"])
                .drop_duplicates("codigo").set_index("codigo").emissor
                if EMIS_CVM else pd.Series(dtype=str))
    nomes = {}
    for c in sorted(cods):
        partes = c.split("/") if tipo_codigo(c) == "comp" else [c]
        encontrados = []
        for parte in partes:
            parte = parte.strip().upper()
            nome = (txt(cad.get(parte, {}).get("issuer")) or txt(emis_snd.get(parte, ""))
                    or txt(emis_cvm.get(parte, "")))
            if nome and nome not in encontrados:
                encontrados.append(nome)
        nomes[c] = " | ".join(encontrados)
    return nomes


# ============================== MERCADO (ANBIMA + spread CDI+) ==============================
def interp(curva, dias):
    dias = np.atleast_1d(np.asarray(dias, float))
    x = curva["du"].to_numpy(float)
    taxa = curva["taxa"].to_numpy(float) / 100
    log_fwd = np.interp(dias, x, np.log1p(taxa) * x / 252)
    r = np.expm1(log_fwd * 252 / dias)
    return np.where(dias <= x[0], taxa[0], np.where(dias >= x[-1], taxa[-1], r))


def spread_pre(du, vf, base, pu):
    """spread s (a.a.) tal que sum vf / ((1+PRE)(1+s))^(du/252) = PU  -> equivalente CDI+."""
    f = lambda s: float((vf / ((1 + base) * (1 + s)) ** (du / 252)).sum()) - pu
    lo, hi = -0.5, 5.0
    if f(lo) * f(hi) > 0:
        return None
    return brentq(f, lo, hi, xtol=1e-12)


def mercado(cods, base):
    ini = base - pd.Timedelta(days=JANELA_ANBIMA)
    an = em_lotes(SQL_ANBIMA, cods, DB_MERCADO, ini=sql_data(ini), fim=sql_data(base))
    out, val = {}, {"n": 0}
    if an.empty:
        log("ATENCAO: ANBIMA vazia na janela")
        return out, None, val
    an["cod"] = an.codigo_ativo.astype(str).str.strip().str.upper()
    an["dref"] = pd.to_datetime(an.data_referencia.astype(str), errors="coerce").dt.normalize()
    an["idx"] = an.percentual_taxa.map(indexador)
    for c in ("taxa_indicativa", "pu", "percent_pu_par", "duration"):
        an[c] = an[c].map(num)
    dmkt = an.dref.max()

    # PU -> spread na data de cada papel (nao-DI+ e DI+ sem taxa); PU, fluxo e curva sempre da mesma data
    hoje = an[an.dref == dmkt]
    calc = an[(an.idx != "DI+") | an.taxa_indicativa.isna()]
    teste = hoje[hoje.idx == "DI+"].dropna(subset=["taxa_indicativa"]).cod.head(40).tolist()   # smell test
    pares = [(d, g.cod.tolist()) for d, g in calc.groupby("dref")] + ([(dmkt, teste)] if teste else [])
    sp_fluxo = {}
    for d, cs in pares:
        fl = em_lotes(SQL_FLUXO, cs, DB_MERCADO, data=sql_data(d))
        cv = sql(SQL_CURVA.format(data=sql_data(d)), DB_MERCADO)
        if fl.empty or cv is None or cv.empty:
            continue
        cv[["du", "taxa"]] = cv[["du", "taxa"]].apply(pd.to_numeric, errors="coerce")
        curva = cv.dropna().sort_values("du")
        fl["cod"] = fl.codigo_IAM_ativo.astype(str).str.strip().str.upper()
        fl["du"] = pd.to_numeric(fl.du, errors="coerce")
        fl["vf"] = fl.valor_futuro_fluxo.map(num)
        fl = fl.dropna(subset=["du", "vf"])
        fl = fl[fl.du > 0]
        pu = an[an.dref == d].set_index("cod").pu
        for c, g in fl.groupby("cod"):
            p = pu.get(c)
            if p is None or not np.isfinite(p) or p <= 0:
                continue
            du = g.du.to_numpy(float)
            try:
                s = spread_pre(du, g.vf.to_numpy(float), interp(curva, du), float(p))
            except Exception:
                s = None
            if s is not None:
                sp_fluxo[c] = s * 100


    dif = [abs(sp_fluxo[c] - t) * 100 for c, t in hoje.set_index("cod").taxa_indicativa.items() if c in teste and c in sp_fluxo]
    if dif:
        val = {"n": len(dif), "med": float(np.median(dif)), "max": float(np.max(dif))}
        log(f"  smell test DI+ (fluxo x ANBIMA): {len(dif)} ativos, mediana {val['med']:.1f} bps, max {val['max']:.1f} bps")

    for r in an.itertuples(index=False):
        direto = r.idx == "DI+" and np.isfinite(r.taxa_indicativa)
        sp = r.taxa_indicativa if direto else sp_fluxo.get(r.cod)
        tx = f"{r.idx} {r.taxa_indicativa:.4f}".replace(".", ",") if np.isfinite(r.taxa_indicativa) else txt(r.percentual_taxa)
        if r.idx == "%DI" and np.isfinite(r.taxa_indicativa):
            tx = f"{r.taxa_indicativa:.2f}% DI".replace(".", ",")
        venc = pd.to_datetime(str(r.data_vencimento), errors="coerce")
        out[r.cod] = {
            "venc": venc.strftime("%Y-%m-%d") if pd.notna(venc) else "",
            "idx": r.idx, "tx": tx,
            "sp": float(sp) if sp is not None and np.isfinite(sp) else None,
            "du": r.duration / 252 if np.isfinite(r.duration) else None,
            "dudt": sql_data(r.dref) if np.isfinite(r.duration) and pd.notna(r.dref) else "",
            "par": r.percent_pu_par if np.isfinite(r.percent_pu_par) else None,
            "dt": sql_data(r.dref) if pd.notna(r.dref) else "",
            "src": "ANBIMA" if direto else "ANBIMA+fluxo",
        }
    return out, dmkt, val


def mercado_view(cods, base, out, ref):
    """Fallback: sem spread/duration ou marcacao velha -> ultima linha da VIEW_FUNDOS_DADOS_ATIVOS na janela."""
    falta = [c for c in cods if c not in out or out[c].get("sp") is None or out[c].get("du") is None
             or out[c].get("dt", "") < ref]
    if not falta:
        return
    ini = base - pd.Timedelta(days=JANELA_ANBIMA)
    v = em_lotes(SQL_VIEW, falta, DB_VIEW, ini=sql_data(ini), fim=sql_data(base))
    if v.empty:
        log(f"  VIEW_FUNDOS_DADOS_ATIVOS: nada para {len(falta)} ativos sem marcacao")
        return
    n = 0
    for r in v.itertuples(index=False):
        c = txt(r.codigo_IAM_ativo).upper()
        sp, du = num(r.spread_cdi), num(r.macaulay_duration)
        sp = sp if np.isfinite(sp) and sp != 0 else None           # 0 = sem marcacao (ex.: BRKMA8)
        du = du / 252 if np.isfinite(du) and du > 0 else None
        if sp is None and du is None:
            continue
        m = out.setdefault(c, {"venc": "", "idx": "", "tx": "", "sp": None, "du": None, "par": None, "dt": "", "src": ""})
        if sp is not None and (m.get("sp") is None or sql_data(r.date) > m.get("dt", "")):
            m["sp"], m["src"], m["dt"] = sp, f"view {txt(r.fonte_taxa)}".strip(), sql_data(r.date)
            m["tx"] = m["tx"] or f"CDI+ {sp:.4f} (view)".replace(".", ",")
            n += 1
        if m.get("du") is None and du is not None:
            m["du"] = du
            m["dudt"] = sql_data(r.date)
        if not m.get("venc"):
            vc = pd.to_datetime(str(r.vencimento), errors="coerce")
            m["venc"] = vc.strftime("%Y-%m-%d") if pd.notna(vc) else ""
        m["idx"] = m.get("idx") or indexador(r.indexador)
    log(f"  VIEW_FUNDOS_DADOS_ATIVOS: spread preenchido em {n} de {len(falta)} ativos")


def mercado_emissao(cods, out, cad, base):
    """Ultimo recurso: papel CDI+ no cadastro sem nenhuma marcacao -> juros de emissao da SND.
    Duration sem fonte -> prazo ate o vencimento em anos uteis (marcado 'dur=prazo')."""
    snd = cadastro_snd()
    if snd.empty:
        return
    j = snd.dropna(subset=["juros"]).drop_duplicates("codigo").set_index("codigo").juros
    venc = snd.dropna(subset=["venc"]).sort_values("venc").drop_duplicates("codigo", keep="last").set_index("codigo").venc
    n = 0
    for c in cods:
        if out.get(c, {}).get("sp") is not None or c not in j.index:
            continue
        if "CDI+" not in cad.get(c, {}).get("idxc", "").upper().replace(" ", ""):
            continue
        m = out.setdefault(c, {"venc": "", "idx": "DI+", "tx": "", "sp": None, "du": None, "par": None, "dt": "", "src": ""})
        sp = float(j[c])
        m.update(sp=sp, src="taxa de emissão", tx=f"CDI+ {sp:.4f} (emissão)".replace(".", ","))
        vc = venc.get(c)
        if vc and not m.get("venc"):
            m["venc"] = vc
        if m.get("du") is None and vc:
            m["du"] = max(CAL.bizdays(base.date(), pd.Timestamp(vc).date()), 0) / 252
            m["src"] = "taxa de emissão, dur=prazo"
        n += 1
    log(f"  taxa de emissao (SND): {n} ativos")

# ============================== MONTA ==============================
def serie_pl(df, col, eixo):
    """PL implicito por fundo x data: soma(fin) / soma(%PL) * 100."""
    s = df.groupby(col).agg(f=("fin", "sum"), p=("pct", "sum"))
    pl = (s.f / s.p * 100).where(s.p.abs() > 1e-9)
    return [rnd(pl.get(x), 0) for x in eixo]


def le_fundos_cnpj():
    """Opcional. Sem o arquivo, o Desempenho fica só com os peers."""
    if not FUNDOS_CNPJ.exists():
        return {}
    v = json.loads(FUNDOS_CNPJ.read_text(encoding="utf-8"))
    if not isinstance(v, dict) or any(n not in FUNDOS.values() or len(canonical_cnpj(c)) != 14 for n, c in v.items()):
        raise ValueError("fundos_cnpj.json: {nome do fundo (como em FUNDOS): CNPJ de 14 digitos}")
    return v


def le_cdi(ini, fim):
    """CDI diario (fracao ao dia), mesma serie do painel de attribution. Falha = Desempenho sem CDI, com aviso no log."""
    try:
        df = sql(SQL_CDI.format(ini=sql_data(ini), fim=sql_data(fim)))
        return [[sql_data(d), float(v)] for d, v in zip(pd.to_datetime(df.date), num_col(df.pnl_perc)) if np.isfinite(v)]
    except Exception as erro:                                       # noqa: BLE001 (fonte opcional)
        log(f"ATENCAO: CDI indisponivel ({type(erro).__name__}); Desempenho sem CDI.")
        return []


def le_ativos_monitorados():
    if not ATIVOS_MONITORADOS.exists():
        log(f"ATENCAO: {ATIVOS_MONITORADOS} ausente; seguindo sem ativos monitorados.")
        return []
    values = json.loads(ATIVOS_MONITORADOS.read_text(encoding="utf-8"))
    if not isinstance(values, list) or any(
            not isinstance(c, str) or not re.fullmatch(r"[A-Z0-9]{5,12}", c) for c in values):
        raise ValueError("ativos_monitorados.json deve conter uma lista de codigos B3 em maiusculas.")
    return sorted(set(values))


def emissores_credito(cods, cad, snd, ref_regras=None):
    candidatos = {}
    snd_ids = {}
    def adiciona(codigo, cnpj):
        codigo = txt(codigo).strip().upper()
        cnpj = canonical_cnpj(cnpj)
        if cnpj and cnpj.strip("0"):
            candidatos.setdefault(codigo, set()).add(cnpj)

    for codigo, k in cad.items():
        adiciona(codigo, k.get("cnpj", ""))
    for r in snd.itertuples(index=False):
        adiciona(r.codigo, r.cnpj_em)
        cnpj = canonical_cnpj(r.cnpj_em)
        if cnpj and cnpj.strip("0"):
            snd_ids.setdefault(txt(r.codigo).strip().upper(), set()).add(cnpj)
    for frame in EMIS_CVM:
        for r in frame.itertuples(index=False):
            adiciona(r.codigo, r.cnpj)
    if EMISSORES_CONFIRMADOS.exists():
        regras = json.loads(EMISSORES_CONFIRMADOS.read_text(encoding="utf-8"))
    else:
        log(f"ATENCAO: {EMISSORES_CONFIRMADOS} ausente; " + ("usando a referencia ref/ (SND x B3, confianca alta/media)."
                                                             if ref_regras else "seguindo sem emissores confirmados."))
        regras = {"versao": 1, "emissores": {}}
    if not isinstance(regras, dict) or regras.get("versao") != 1 or not isinstance(regras.get("emissores"), dict):
        raise ValueError("Configuracao de emissores confirmados invalida")
    ativos, warnings = {}, []
    for codigo, regra in regras["emissores"].items():
        if (not re.fullmatch(r"[A-Z0-9]{5,12}", codigo) or not isinstance(regra, dict)
                or not isinstance(regra.get("cnpj"), str)
                or not re.fullmatch(r"\d{14}", regra["cnpj"]) or not regra["cnpj"].strip("0")
                or not isinstance(regra.get("fonte"), str) or not regra["fonte"].strip()):
            raise ValueError(f"Regra de emissor invalida para {codigo}")
        if codigo not in candidatos:
            continue
        if snd_ids.get(codigo) == {regra["cnpj"]}:
            candidatos[codigo] = {regra["cnpj"]}
        else:
            candidatos[codigo] = set()
            warnings.append(f"{codigo}: regra de emissor nao confirmada pelo SND; alavancagem excluida.")
    if ref_regras and not EMISSORES_CONFIRMADOS.exists():       # so sem o JSON manual: o JSON continua mandando
        partes = {p.strip().upper() for c in cods if tipo_codigo(c) not in ("sem", "conf") for p in c.split("/")}
        n_ref = 0
        for codigo in partes:
            cnpj, atual = ref_regras.get(codigo), candidatos.get(codigo, set())
            if cnpj and (not atual or (len(atual) > 1 and cnpj in atual)):
                candidatos[codigo] = {cnpj}
                n_ref += 1
        log(f"  referencia: CNPJ do emissor resolvido/preenchido em {n_ref} codigos")
    for codigo in sorted(cods):
        if tipo_codigo(codigo) in ("sem", "conf"):
            continue
        partes = [parte.strip().upper() for parte in codigo.split("/")]
        series = [candidatos.get(parte, set()) for parte in partes]
        ids = set().union(*series)
        if len(ids) > 1:
            warnings.append(f"{codigo}: CNPJs de emissor conflitantes; alavancagem excluida.")
        elif all(len(item) == 1 for item in series) and len(ids) == 1:
            ativos[codigo] = next(iter(ids))
        elif len(partes) > 1:
            warnings.append(f"{codigo}: CNPJ ausente em parte das series; alavancagem excluida.")
    return ativos, warnings


def aplica_regras_credito(credito, cad):
    metadados = {}
    campos = ("setor_iam_ce", "setor_iam", "subsetor_iam_ce", "subsetor_iam",
              "regua_credito")
    for codigo, cnpj in credito["assets"].items():
        for parte in codigo.split("/"):
            item = cad.get(parte.strip(), {})
            cadastro_cnpj = canonical_cnpj(item.get("cnpj", ""))
            if cadastro_cnpj and cadastro_cnpj != cnpj:
                continue
            destino = metadados.setdefault(cnpj, {})
            for campo in campos:
                valor = txt(item.get("raw", {}).get(campo, "")).strip()
                if valor:
                    destino.setdefault(campo, set()).add(valor)
    credito["issuers"] = {
        cnpj: avalia_emissor(record, cnpj=cnpj, metadata=metadados.get(cnpj))
        for cnpj, record in credito["issuers"].items()
    }


def monta(base):
    FONTES_AVISOS.clear()
    estado_ref = ref_inicia_checagem()                 # thread: 1 GET curto, no maximo 1x por dia; nunca espera
    referencia = le_referencia()
    classificacoes_usuario = le_classificacao_usuario()
    monitorados = le_ativos_monitorados()
    log("Peers: coletando carteiras CVM/SND...")
    pe, meses_sheet = le_peers()
    qualidade_peers = pe.attrs.get("quality_months", {})
    cobertura_peers = pe.attrs.get("coverage_months", {})
    grupos_peers = pe.attrs.get("peer_groups") or le_grupos_peers()
    universo = universo_peers(grupos_peers)
    identidade_peers = {nome: cnpj for cnpj, nome in universo.items()}
    MS = sorted(set(pe.mes.unique()) | set(qualidade_peers))
    log("Mercado: lendo carteiras/cache de masters e FICs...")
    merc = le_mercado(MS)
    ini = pd.Timestamp(MS[0] + "-01")
    log(f"  {pe.fundo.nunique()} peers, meses {MS[0]} a {MS[-1]}")
    log(f"Nossos: posicoes {sql_data(ini)} a {sql_data(base)}...")
    pos = posicoes(ini, base)
    if pos.empty:
        sys.exit("Sem posicoes dos nossos fundos na janela.")
    DT = sorted(pos.date.unique())
    desempenho = le_desempenho_peers(
        grupos_peers, DT[0], base, cadastro_path=merc.classificacao.get("sourcepath"), nossos=le_fundos_cnpj())
    cotas_nossas = desempenho.pop("nossos")

    nomes_n = [n for n in FUNDOS.values() if n in set(pos.fundo)]
    nomes_p = sorted(universo.values())
    ult_n = pos.groupby("fundo").date.max()
    ult_p = pe.groupby("fundo").mes.max()
    for mes, qs in qualidade_peers.items():
        for nome in qs:
            ult_p.loc[nome] = max(mes, ult_p.get(nome, mes))
    F = [[n, "n", sql_data(ult_n[n])] for n in nomes_n] + [
        [n, "p", ult_p.get(n, ""), identidade_peers[n]] for n in nomes_p]
    fidx = {f[0]: i for i, f in enumerate(F)}
    pe = pe[pe.fundo.isin(fidx)]
    cur_n = pos.merge(ult_n.rename("u"), left_on="fundo", right_index=True)
    cur_n = cur_n[cur_n.date == cur_n.u]
    cur_p = pe.merge(ult_p.rename("u"), left_on="fundo", right_index=True)
    cur_p = cur_p[cur_p.mes == cur_p.u]

    # universo de ativos
    cods = sorted(set(pe.codigo) | set(pos.codigo) | merc.codigos)
    reais = {parte.strip().upper() for c in cods if tipo_codigo(c) in ("ok", "comp")
             for parte in c.split("/")}
    log(f"Cadastro: {len(reais)} ativos...")
    cad = cadastro(reais, base)
    irmaos_cnpj(cad, reais, base)
    harmoniza(cad)
    aplica_referencia_classificacao(cad, cods, referencia)    # so preenche vazios; o JSON do usuario vem depois e manda
    aplica_classificacao_usuario(cad, cods, classificacoes_usuario)
    codigos_credito = set(cods) | set(monitorados)
    nomes_credito = nomes_emissores(cad, codigos_credito)
    exporta_grupos(cad, set(cods), nomes_credito)
    atuais = {c for c in set(cur_n.codigo) | set(cur_p.codigo) | merc.codigos_atuais if tipo_codigo(c) == "ok"}
    log(f"ANBIMA: {len(atuais)} ativos da carteira atual...")
    mk, dmkt, val = mercado(atuais, base)
    ref = sql_data(dmkt) if dmkt is not None else sql_data(base)
    mercado_view(atuais, base, mk, ref)
    mercado_emissao(atuais, mk, cad, base)
    snd = cadastro_snd()
    emissores, avisos_credito = emissores_credito(codigos_credito, cad, snd, ref_emissores(referencia))
    credito = le_alavancagem_emissores(set(emissores.values()), base)
    credito["assets"] = emissores
    aplica_regras_credito(credito, cad)
    credito["issuerNames"] = nomes_credito
    credito["durationDates"] = {c: m["dudt"] for c, m in mk.items()
                               if c in codigos_credito and m.get("dudt")}
    credito["watchlist"] = monitorados
    credito["assetIssues"] = {aviso.split(": ", 1)[0]: aviso.split(": ", 1)[1]
                              for aviso in avisos_credito}
    credito["warnings"].extend(avisos_credito)
    n_credito = sum(r["value"] is not None for r in credito["issuers"].values())
    log(f"Credito: DL/EBITDA em {n_credito}/{len(set(emissores.values()))} emissores; "
        f"{len(credito['warnings'])} avisos detalhados na aba Desempenho.")

    A, aidx = [], {}
    for c in cods:
        g, s, fl = classificacao_ativo(c, cad)
        m = mk.get(c, {})
        if c in atuais:
            if not m:
                fl.append("sem marcação")
            elif m.get("sp") is None:
                fl.append(f"ANBIMA sem taxa ({br_par(m.get('par'))})" if m.get("src", "").startswith("ANBIMA") else "sem spread")
            else:
                if m.get("src", "").startswith("taxa de emissão"):
                    fl.append(m["src"])
                if m["sp"] > SPREAD_ALERTA:
                    fl.append(f"spread > {SPREAD_ALERTA:g}%")
            if m.get("dt") and CAL.bizdays(pd.Timestamp(m["dt"]).date(), pd.Timestamp(ref).date()) > 5:
                fl.append(f"marcação de {m['dt']}")
            if m and m.get("du") is None:
                fl.append("sem duration")
        aidx[c] = len(A)
        A.append([c, g, s, m.get("venc", ""), m.get("idx", ""), m.get("tx", ""), rnd(m.get("sp"), 4),
                  rnd(m.get("du"), 3), rnd(m.get("par"), 2), ", ".join(fl), m.get("dt", "")])

    # peers: % PL por mes; PL implicito por mes (fin = %PL x PL no HTML)
    midx = {m: i for i, m in enumerate(MS)}
    PH = [[midx[r.mes], fidx[r.fundo], aidx[r.codigo], rnd(r.pct, 4)] for r in pe.itertuples()]
    PPL = {fidx[fn]: serie_pl(g, "mes", MS) for fn, g in pe.groupby("fundo")}
    PQ = {}
    PC = {fidx[n]: [cobertura_peers.get(m, {}).get(n, "missing_holdings") for m in MS] for n in nomes_p}
    for mes, qs in qualidade_peers.items():
        for nome, q in qs.items():
            if nome not in fidx:
                continue
            fi = fidx[nome]
            PQ.setdefault(fi, [None] * len(MS))[midx[mes]] = q
            PPL.setdefault(fi, [None] * len(MS))[midx[mes]] = q["pl"]
    for mes, zs in pe.attrs.get("zero_pl", {}).items():        # peer valido sem debentures: PL para contar 0 no HTML
        for nome, v in zs.items():
            if nome in fidx and mes in midx:
                PPL.setdefault(fidx[nome], [None] * len(MS))[midx[mes]] = rnd(v, 0)

    mercado_payload = compacta_mercado(merc, MS, aidx, len(F))

    # nossos: serie diaria por fundo x ativo (null = fundo sem posicao no dia, 0 = nao tinha o ativo) + PL diario
    OH, FD, NPL = [], {}, {}
    for fn, g in pos.groupby("fundo"):
        fi = fidx[fn]
        tem = set(g.date)
        FD[fi] = "".join("1" if d in tem else "0" for d in DT)
        NPL[fi] = serie_pl(g, "date", DT)
        pv = g.pivot_table(index="date", columns="codigo", values="pct", aggfunc="sum").reindex(DT)
        mask = pv.index.isin(list(tem))
        pv.loc[mask] = pv.loc[mask].fillna(0)
        for c in pv.columns:
            v = pv[c].to_numpy(float)
            nz = np.flatnonzero(np.nan_to_num(np.abs(v)) > 1e-7)
            if not len(nz):
                continue
            a, b = nz[0], nz[-1]
            OH.append([fi, aidx[c], int(a), [None if not np.isfinite(x) else round(float(x), 4) for x in v[a:b + 1]]])

    mfim = [sql_data(pd.Period(m, "M").end_time) for m in MS]
    na = pe.attrs.get("unopened", {})
    extras = {   # chaves novas (aditivas): ver frontend_needs N2-N5, N7
        "PGF": {n: PEERS_DO_FUNDO.get(n) if PEERS_DO_FUNDO.get(n) in grupos_peers else None for n in nomes_n},
        "AS": [mk.get(c, {}).get("src", "") for c in cods],
        "CDI": le_cdi(DT[0], base),
        "NQ": {fidx[n]: v for n, v in cotas_nossas.items() if n in fidx},
        "PU_NA": {fidx[n]: [rnd(na.get(m, {}).get(n), 4) for m in MS] for n in nomes_p if n in fidx},
    }
    # v6 (aditivas): risco por emissor/fundo pela referencia publica e estado da referencia
    cnpjs_fundos = [identidade_peers[n] for n in nomes_p] + [m[1] for nome in merc.fundos
                                                            if (m := re.search(r"\[([\d./\-]+)\]\s*$", nome))]
    extras["RK"] = payload_risco(referencia, cods, cnpjs_fundos, credito)
    hoje = date.today().isoformat()
    pub = le_json(CACHE_CVM / "indice_cda.json").get("publications") or {}
    ativos_snd = set(snd.codigo[snd.venc.fillna("") >= hoje].str.strip().str.upper())
    extras["REF"] = ref_finaliza(referencia, estado_ref, ativos_snd, f"{max(pub)[:4]}-{max(pub)[4:]}" if pub else "")
    Q = {"val": val, "meses": []}
    if len(meses_sheet):
        Q["meses"] = [[txt(r.iloc[0])[:7]] + [rnd(num(x), 2) if i < 3 else txt(x) for i, x in enumerate(r.iloc[1:5])]
                      for _, r in meses_sheet.iterrows()]
    return {"gerado": pd.Timestamp.now().strftime("%d/%m/%Y %H:%M"), "base": sql_data(base),
            "dmkt": sql_data(dmkt) if dmkt is not None else "", "meses": MS, "mfim": mfim,
            "datas": [sql_data(d) for d in DT], "F": F, "FD": FD, "NPL": NPL, "PPL": PPL,
            "A": A, "PH": PH, "OH": OH, "Q": Q, "PQ": PQ, "PC": PC,
            "PG": {g: list(membros) for g, membros in grupos_peers.items()},
            "EQ": desempenho,
            "CR": credito,
            "FONTES": dict(FONTES_AVISOS), **mercado_payload, **extras}


def limpo(o):
    if isinstance(o, dict):
        return {str(k): limpo(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [limpo(v) for v in o]
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (float, np.floating)):
        return None if not math.isfinite(float(o)) else float(o)
    return o



def plotly_js():
    try:
        from plotly.offline import get_plotlyjs
        return get_plotlyjs()
    except Exception:
        for f in (DADOS / "attribution" / "plotly.min.js",):
            if f.exists():
                return f.read_text(encoding="utf-8")
        log("ATENCAO: instale o plotly (pip install plotly); sem ele os graficos ficam vazios.")
        return ""



def valida_payload_mercado(dados):
    fundos, indices, meses = dados["MF"], dados["MI"], dados["meses"]
    if not fundos or len(fundos) != len(indices) or not dados["M"]:
        raise RuntimeError("Payload do mercado inteiro sem carteiras individuais completas")
    if len({fundo[0] for fundo in fundos}) != len(fundos):
        raise RuntimeError("Payload do mercado mistura identidades de fundos")
    entradas, primeiro_fundo, qualidade = [], len(dados["F"]), dados.get("MQ", {})
    for offset, carteira in enumerate(indices):
        if not carteira:
            raise RuntimeError("Fundo do mercado sem posicoes no payload")
        mensal = qualidade.get(primeiro_fundo + offset, qualidade.get(str(primeiro_fundo + offset), []))
        vistos = set()
        for mes, inicio, quantidade in carteira:
            quarentena = 0 <= mes < len(mensal) and bool(mensal[mes])
            if not 0 <= mes < len(meses) or mes in vistos or inicio < 0 or quantidade < 0 \
                    or (quantidade == 0 and not quarentena):
                raise RuntimeError("Indice de carteira do mercado invalido")
            vistos.add(mes)
            entradas.append((inicio, quantidade))
    cursor = 0
    for inicio, quantidade in sorted(entradas):
        if inicio != cursor:
            raise RuntimeError("Payload do mercado com posicoes ausentes ou sobrepostas")
        cursor += quantidade
    if cursor != dados["MCOUNT"]:
        raise RuntimeError("Contagem de posicoes do mercado diverge do payload")


def valida_payload_peers(dados):
    if "PG" not in dados:
        return
    if set(dados["PG"]) != set(GRUPOS_PEERS):
        raise RuntimeError("Payload peers sem todos os grupos aprovados")
    cnpjs = {canonical_cnpj(c) for membros in dados["PG"].values() for c in membros}
    peers = {i: f for i, f in enumerate(dados["F"]) if f[1] == "p"}
    identidades = [canonical_cnpj(f[3]) if len(f) > 3 else "" for f in peers.values()]
    if "" in cnpjs or "" in identidades or len(identidades) != len(set(identidades)) or set(identidades) != cnpjs:
        raise RuntimeError("Payload peers mistura/perde identidades CNPJ dos grupos")
    for i in peers:
        cobertura = dados.get("PC", {}).get(i, dados.get("PC", {}).get(str(i), {}))
        if len(cobertura) != len(dados["meses"]) or any(
                status not in {"available", "missing_pl", "missing_holdings", "quarantine"} for status in cobertura):
            raise RuntimeError("Payload peers sem cobertura explicita por fundo/mes")
    if any(fi not in peers for _, fi, _, _ in dados["PH"]):
        raise RuntimeError("Posicao peer fora do universo CNPJ aprovado")


def grava_pagina(arq, dados):
    """HTML unico, escrito por partes (cada chave de `dados` vira um JSON) e trocado de forma atomica."""
    valida_payload_peers(dados)
    valida_payload_mercado(dados)
    fontes = dados.get("FONTES", {})
    avisos = "".join(f'<p>{html.escape(f["warning"])}</p>' for nome, f in fontes.items()
                     if nome != "Indice CVM" and f.get("warning"))
    banner = f'<aside role="alert" style="padding:8px 10px;color:#b42318;background:#fff3cd">{avisos}</aside>' if avisos else ""
    if indice := fontes.get("Indice CVM", {}).get("warning"):
        banner += f'<details style="padding:8px 10px"><summary>Fontes e atualização</summary><p>{html.escape(indice)}</p></details>'
    antes, depois = HTML.replace("</header>", "</header>" + banner, 1).split("/*DADOS*/", 1)
    antes = antes.replace("/*PLOTLY*/", plotly_js().replace("</script>", "<\\/script>"), 1)
    js = lambda v: json.dumps(v, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")

    def escreve(f):
        f.write((antes + "{").encode("utf-8"))
        for i, (k, v) in enumerate(dados.items()):
            f.write((("," if i else "") + js(str(k)) + ":" + js(limpo(v))).encode("utf-8"))
        f.write(("}" + depois).encode("utf-8"))
    grava(arq, escreve)


def main():
    import argparse
    for flag, descricao, funcao in (
            ("--importar-peers", "Importar grupos de peers XLSX, sem SQL ou downloads", importar_peers),
            ("--importar-classificacao", "Importar grupos/setores aprovados, sem SQL ou downloads",
             importar_classificacao_usuario)):
        if flag in sys.argv:
            parser = argparse.ArgumentParser(description=descricao)
            parser.add_argument(flag, type=Path, required=True)
            return funcao(getattr(parser.parse_args(), flag[2:].replace("-", "_")))
    base = data_base()
    log(f"Data base: {sql_data(base)}")
    dados = monta(base)
    SAIDA.mkdir(parents=True, exist_ok=True)
    arq = Path(os.environ.get("CE_LOCAL_DIR") or (Path(os.environ.get("LOCALAPPDATA") or DADOS) / "codigos_max_CE")) \
        / "saida" / "peers_setores.html"
    grava_pagina(arq, dados)
    log(f"Gerado: {arq} ({arq.stat().st_size / 1e6:.1f} MB)")
    if os.environ.get("DASHBOARD_PUBLISH_DIR"):
        publicar(arq, "peers_setores.html")
    if not os.environ.get("DASHBOARD_NO_BROWSER"):
        webbrowser.open(arq.as_uri())



# ============================== PAGINA (HTML/CSS/JS; /*PLOTLY*/ e /*DADOS*/ preenchidos em grava_pagina) ==============================
HTML = r"""<!doctype html><html lang="pt-BR"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Peers x Nossos — Debêntures</title>
<style>
:root{--fz:12.5px;--hlg:#C3C8D2;--navy:#1F2A4D;--navyl:#1F2A4D;--lar:#EC7000;--lars:#FDF0E3;--bg:#F6F7FA;--card:#FFFFFF;--line:#E3E6EE;--tx:#16191F;--mu:#5F6779;--pos:#1F7A4D;--neg:#B42318;--warn:#A86400;--cdi:#8A93A6;--peer:#9AA1B1;--blue:#0072B2;--bar:#1F2A4D;--hov:#F1F3F8}
[data-theme=dark]{--hlg:#465068;--navy:#C9D3EE;--navyl:#8FA3D9;--lar:#FF8A1F;--lars:#3A2612;--bg:#0E1424;--card:#161E33;--line:#26304A;--tx:#E7EBF3;--mu:#98A2B8;--pos:#4CCB8F;--neg:#F0807C;--warn:#E0A94A;--cdi:#7F89A0;--peer:#5C6680;--blue:#56B4E9;--bar:#0B1020;--hov:#1C2640}
*{box-sizing:border-box}
html{scroll-padding-top:120px}
body{margin:0;font:var(--fz)/1.45 "Segoe UI",system-ui,-apple-system,Roboto,Arial,sans-serif;color:var(--tx);background:var(--bg);font-variant-numeric:tabular-nums}
button,input,select,textarea{font:inherit;color:inherit}
#top{font-size:12.5px;position:sticky;top:0;z-index:30;background:var(--bar);color:#fff;border-bottom:3px solid var(--lar)}
#top .in{max-width:1440px;margin:0 auto;padding:8px 20px 6px;display:flex;flex-wrap:wrap;gap:6px 9px;align-items:center}
#top h1 .sub{display:none}
#top.c1 .in{gap:6px 6px}#top.c1 .seg span{padding:4px 5px}#top.c1 .srch,#top.c1 #q{width:76px}
#top.c2 h1{display:none}
#fbtn{max-width:170px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
#top select{max-width:132px;padding:2px 6px}
#top .tl{flex-direction:column;align-items:flex-start;gap:0;font-size:10px;line-height:1.15}
#top .seg span{padding:4px 7px}#top h1{font-size:15px}
.fbadge{display:inline-block;min-width:16px;padding:0 4px;margin-left:5px;border-radius:8px;background:var(--lar);color:#fff;font-size:10px;font-weight:700;line-height:16px;text-align:center}
#filpp{min-width:380px;left:auto;right:0}
#filpp .fg{display:grid;grid-template-columns:auto 1fr;gap:8px 12px;align-items:center}
#filpp .fg>span:nth-child(odd){font-size:11px;color:var(--mu);text-transform:uppercase;letter-spacing:.04em}
#filpp .tbtn{background:var(--bg);border-color:var(--line);color:var(--tx);min-width:150px;text-align:left}
#filpp .tbtn.on{background:var(--lars);border-color:var(--lar);color:var(--lar)}
#filpp .seg{border-color:var(--line);justify-self:start}#filpp .seg span{color:var(--mu)}#filpp .seg span.on{color:#fff}#filpp .seg span+span{border-left-color:var(--line)}
#fz span{padding:4px 7px}#fz span.dis{opacity:.35;cursor:default}
#tags{display:flex;flex-wrap:wrap;gap:4px;align-items:center}#tags:empty{display:none}#ctxt{display:contents}
#tags .tag{background:var(--lars);border-color:var(--lar);color:var(--tx)}#tags .tag b{color:var(--mu)}#tags .tag b:hover{color:var(--lar)}
#tags .tbtn{background:var(--card);border-color:var(--line);color:var(--mu);font-size:11px;padding:1px 8px}
.kr{position:relative;height:14px;margin:6px 2px 2px}
.kr .ax{position:absolute;left:0;right:0;top:6.5px;height:1px;background:var(--line)}
.kr .mm{position:absolute;top:5.5px;height:3px;border-radius:2px;background:var(--peer);opacity:.4}
.kr .iq{position:absolute;top:3px;height:8px;border-radius:2px;background:var(--peer);opacity:.8}
.kr .md{position:absolute;top:0;width:2px;height:14px;margin-left:-1px;background:var(--navy)}
.kr .us{position:absolute;top:2px;width:10px;height:10px;margin-left:-5px;border-radius:50%;background:var(--lar);border:1.5px solid var(--card)}
.kr .cl{position:absolute;top:-3px;font-size:10px;color:var(--mu);line-height:1}
.g2.eq>.card{display:flex;flex-direction:column;min-height:0}
.g2.eq>.card>.tw{flex:1 1 auto;max-height:none!important;min-height:0}
table.t.s1{font-size:.92em}table.t.s2{font-size:.85em}table.t.s3 td.l{max-width:170px}table.t.s4 td.l{max-width:110px}
.alm{display:inline-flex;align-items:center;gap:5px;white-space:nowrap;cursor:help;color:var(--tx)}
.alm i{width:8px;height:8px;border-radius:50%;flex:none;background:var(--mu)}.alm.s1 i{background:var(--warn)}.alm.s2 i{background:var(--neg)}
.alm small{color:var(--mu)}a.lk.alm{border-bottom:0}
.hlb{display:flex;flex-wrap:wrap;gap:4px 8px;align-items:center;font-size:.84em;color:var(--mu);margin:0 0 4px;min-height:20px}
.hlb .out{color:var(--warn);font-weight:600}.hlb .hint{margin-left:auto}
#top h1{font-size:16px;font-weight:600;margin:0 6px 0 0;white-space:nowrap}
#top h1 b{color:var(--lar);font-weight:600}
.tbtn,#top select,#top input{background:rgba(255,255,255,.08);border:1px solid rgba(255,255,255,.22);color:#fff;border-radius:6px;padding:4px 9px;cursor:pointer}
#top select option{color:#16191F}
#top input::placeholder{color:#c8cde0}
.tl{font-size:11px;color:#c8cde0;display:flex;align-items:center;gap:6px}
.seg{display:inline-flex;border:1px solid rgba(255,255,255,.22);border-radius:6px;overflow:hidden}
.seg span{padding:4px 8px;cursor:pointer;font-size:11.5px;color:#dfe3ee;user-select:none;white-space:nowrap}
.seg span.on{background:var(--lar);color:#fff;font-weight:600}
.seg span+span{border-left:1px solid rgba(255,255,255,.12)}
#fnome{color:var(--lar);font-weight:600}
.pop{position:relative}
.pp{position:absolute;top:calc(100% + 6px);left:0;background:var(--card);color:var(--tx);border:1px solid var(--line);border-radius:10px;box-shadow:0 12px 30px rgba(0,0,0,.25);padding:10px;min-width:320px;display:none;z-index:50}
.pp.on{display:block}
.pp input[type=text]{width:100%;padding:5px 8px;border:1px solid var(--line);border-radius:6px;background:var(--bg);color:var(--tx)}
.pp .fl{max-height:340px;overflow:auto;margin-top:6px}
.pp .fr{display:flex;align-items:center;gap:8px;padding:4px 6px;border-radius:6px}
.pp .fr:hover{background:var(--hov)}
.pp .fr .nm{flex:1;cursor:pointer}
.pp .fr.pri .nm{color:var(--lar);font-weight:600}
.pp .ft{display:flex;gap:6px;margin-top:8px;border-top:1px solid var(--line);padding-top:8px;align-items:center}
.srch{position:relative;margin-left:auto;width:112px;height:26px}
#q{position:absolute;right:0;top:0;width:112px;transition:width .12s;z-index:2}
#q:focus{width:300px;background:#2A3456}
#qres{position:absolute;right:0;top:calc(100% + 6px);width:400px;background:var(--card);color:var(--tx);border:1px solid var(--line);border-radius:10px;box-shadow:0 12px 30px rgba(0,0,0,.25);display:none;z-index:50;max-height:420px;overflow:auto}
#qres.on{display:block}
#qres div{padding:7px 12px;cursor:pointer;display:flex;justify-content:space-between;gap:10px}
#qres div.sel,#qres div:hover{background:var(--hov)}
#qres small{color:var(--mu)}
#top .in2{padding:0 20px 7px;gap:6px 10px}
.tbtn.on{background:var(--lar);border-color:var(--lar);font-weight:600}
.tag{display:inline-flex;align-items:center;gap:2px;background:rgba(255,255,255,.12);border:1px solid rgba(255,255,255,.25);border-radius:12px;padding:1px 3px 1px 9px;font-size:11px;color:#fff;white-space:nowrap}
.tag b{cursor:pointer;padding:0 5px;color:#c8cde0;font-weight:600}.tag b:hover{color:#fff}
.sep{width:1px;align-self:stretch;background:rgba(255,255,255,.18)}
#ctx{max-width:1440px;margin:0 auto;padding:12px 20px 0;color:var(--mu);font-size:11.5px;display:flex;flex-wrap:wrap;gap:4px 16px}
#ctx b{color:var(--tx);font-weight:600}
.mb{display:inline-block;width:40px;height:7px;background:var(--line);border-radius:4px;vertical-align:middle;margin-right:6px;overflow:hidden}.mb i{display:block;height:100%;background:var(--navyl)}
.dv{display:inline-flex;width:56px;height:8px;vertical-align:middle;margin-right:6px}.dv span{flex:1;display:flex}.dv span:first-child{justify-content:flex-end;border-right:1px solid var(--mu)}
.dv i{display:block;height:100%}.dv .n{background:var(--navyl);opacity:.6}.dv .p{background:var(--lar);opacity:.65}
table.t td.wr{white-space:normal;max-width:460px;min-width:150px;overflow:visible;text-overflow:clip;line-height:1.35;padding-top:4px;padding-bottom:4px}
table.t td.wr2{min-width:340px}
.ctl input[type=date]{border:1px solid var(--line);background:var(--card);border-radius:6px;padding:1px 6px;font-size:11.5px}
.ctl b{color:var(--tx);font-weight:600}
#tabs{max-width:1440px;margin:0 auto;padding:0 20px;display:flex;gap:4px}
#tabs a{padding:7px 12px 6px;color:#c8cde0;cursor:pointer;font-weight:600;border-bottom:3px solid transparent;margin-bottom:-3px}
#tabs a.on{color:#fff;border-color:var(--lar)}
main{max-width:1440px;margin:0 auto;padding:20px 20px 60px}
section.sl{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:20px 24px;margin-bottom:32px}
.eb{font-size:.88em;letter-spacing:.08em;text-transform:uppercase;color:var(--lar);font-weight:600;display:flex;align-items:center;gap:8px;cursor:pointer;user-select:none;flex-wrap:wrap}
.eb .rng{color:var(--mu);font-weight:400;letter-spacing:.02em;text-transform:none}
.eb .tg{color:var(--mu);width:10px}
.take{font-size:1.2em;margin:6px 0 18px;color:var(--tx);max-width:110ch}
.take b{color:var(--navy)}
section.closed .sb,section.closed .take{display:none}
.g2{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:16px}
@media(max-width:1250px){.g2{grid-template-columns:1fr}}
.card{border:1px solid var(--line);border-radius:10px;padding:12px 14px;min-width:0;margin-bottom:16px;background:var(--card)}
.g2>.card{margin-bottom:0}
.g2+.card,.g2+.g2,.card+.g2{margin-top:16px}
.card h3{font-size:1.04em;font-weight:600;margin:0 0 8px;display:flex;align-items:center;gap:8px;min-height:24px}
.card h3 .tools{margin-left:auto;display:flex;gap:6px;align-items:center;font-weight:400;font-size:.92em;flex-wrap:wrap}
.info{color:var(--mu);cursor:help;font-weight:400}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(124px,1fr));gap:12px;margin-bottom:16px}
.kpi{border:1px solid var(--line);border-left:3px solid var(--line);border-radius:10px;padding:10px 14px;min-width:0}
.kpi.p{border-left-color:var(--lar)}
.kpi .l{font-size:.88em;text-transform:uppercase;letter-spacing:.04em;color:var(--mu)}
.kpi .l i{text-transform:none;font-style:normal;letter-spacing:0}
.kpi .v{font-size:1.92em;font-weight:600;line-height:1.25;white-space:nowrap}
.kpi .s{font-size:.92em;line-height:1.35;color:var(--mu)}
.tw{overflow:auto;max-height:72vh}
table.t{width:100%;border-collapse:collapse}
table.t th{background:var(--bg);color:var(--mu);font-size:.88em;font-weight:600;text-transform:uppercase;letter-spacing:.04em;text-align:right;padding:6px 6px;vertical-align:bottom;border-bottom:2px solid var(--navyl);position:sticky;top:0;z-index:1;cursor:pointer;white-space:nowrap;user-select:none;vertical-align:bottom}
table.t th .un{display:block;text-transform:none;letter-spacing:0;font-weight:400}
table.t.ns th{cursor:default}
table.t td{padding:0 6px;height:2.4em;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap}
table.t .l{text-align:left}
table.t td.l{max-width:280px;overflow:hidden;text-overflow:ellipsis}
table.t tbody tr:hover td{background:var(--hov)}
table.t tr.tot td{font-weight:600;border-top:1.5px solid var(--navyl)}
table.t tr.ours td{background:var(--lars)}
table.t tr.mut td{color:var(--mu)}
table.t tr.cl{cursor:pointer}
.pbar{background:linear-gradient(90deg,color-mix(in srgb,var(--lar) 25%,transparent) var(--p),transparent var(--p))}
.pos{color:var(--pos)}.neg{color:var(--neg)}.mu{color:var(--mu)}.warn{color:var(--warn)}
.up{color:var(--lar);font-weight:600}.dn{color:var(--navy);font-weight:600}
a.lk{color:var(--navy);text-decoration:none;border-bottom:1px dotted var(--mu);cursor:pointer}
a.lk:hover{color:var(--lar);border-color:var(--lar)}
.btn{border:1px solid var(--line);background:var(--card);border-radius:6px;padding:3px 9px;cursor:pointer;color:var(--mu);font-weight:600;font-size:.92em}
.btn:hover{border-color:var(--navyl);color:var(--navy)}
.btn.on{background:var(--navyl);border-color:var(--navyl);color:var(--card)}
.btn.sm{padding:2px 7px;font-size:.84em}
select.sel,input.sel{border:1px solid var(--line);background:var(--card);border-radius:6px;padding:2px 6px;font-size:11.5px}
.ctl{display:flex;flex-wrap:wrap;gap:6px;align-items:center;margin-bottom:10px;font-size:.92em;color:var(--mu)}
.foot{color:var(--mu);font-size:.88em;margin:6px 0 0}
.chip{display:inline-flex;align-items:center;gap:5px;border:1px solid var(--line);border-radius:12px;padding:2px 9px;font-size:.92em;color:var(--mu);margin:0 4px 4px 0;white-space:nowrap}
.chip.on{border-color:var(--lar);color:var(--lar);font-weight:600}
.chip.w{border-color:var(--warn);color:var(--warn)}
.dot{width:8px;height:8px;border-radius:50%;display:inline-block;background:var(--lar)}
details.more>summary{cursor:pointer;color:var(--navy);font-weight:600;margin:8px 0}
.ch{width:100%}
.empty{color:var(--mu);font-size:.96em;padding:20px 0;text-align:center}
.lst{margin:0;padding:0;list-style:none}
.lst li{padding:6px 0;border-bottom:1px solid var(--line);display:flex;gap:10px;align-items:baseline}
.lst li .n{min-width:60px;text-align:right;font-weight:600}
.flag{display:inline-block;min-width:16px;text-align:center;color:var(--warn);cursor:help}
.form{font-family:Consolas,"Cascadia Mono",monospace;font-size:12px;background:var(--bg);border-radius:6px;padding:2px 6px}
textarea.wl{width:100%;min-height:70px;border:1px solid var(--line);border-radius:6px;background:var(--bg);padding:6px}
#dim{position:fixed;inset:0;background:rgba(10,15,30,.35);z-index:39;display:none}
#dim.on{display:block}
#drw{position:fixed;top:0;right:0;height:100vh;width:min(780px,100%);background:var(--card);box-shadow:-10px 0 30px rgba(0,0,0,.28);transform:translateX(105%);transition:transform .16s ease-out;z-index:40;overflow-y:auto;padding:18px 24px 40px}
#drw.on{transform:none}
.dh{display:flex;gap:12px;align-items:flex-start}
.dh h2{margin:2px 0 2px;font-size:20px;font-weight:600;color:var(--navy)}
.dh .nav{margin-left:auto;display:flex;gap:6px}
.ds{margin-top:22px}
.ds>h4{font-size:.88em;letter-spacing:.08em;text-transform:uppercase;color:var(--lar);margin:0 0 8px;font-weight:600}
.back{color:var(--navy);cursor:pointer;font-size:.92em}
@media print{#top,#drw,#dim,.tools,.ctl{display:none!important}section.sl{break-inside:avoid;page-break-after:always;border:0}section.closed .sb{display:block}body{background:#fff}}
</style><script>/*PLOTLY*/</script></head><body>
<header id="top"><div class="in">
<h1 title="Peers x Nossos · Debêntures">Peers x Nossos<span class="sub"> <b>·</b> Debêntures</span></h1>
<div class="pop"><button class="tbtn" id="fbtn" title="Nosso fundo (define o grupo de peers) e fundos do consolidado"><span id="fnome"></span> <span id="fmais" style="color:#c8cde0"></span> ▾</button><div class="pp" id="fpp"></div></div>
<div class="seg" id="useg" title="Universo de comparação"></div><div class="seg" id="pgseg" title="Grupos de peers aprovados: clique para escolher um; depois adiciona/remove (união de CNPJs)"></div>
<div class="pop"><button class="tbtn" id="pbtn" title="Fundos do universo que entram nas estatísticas"></button><div class="pp" id="ppp"></div></div>
<label class="tl">Carteira CVM <select id="mes"></select></label>
<label class="tl">Nossos em <select id="nd"></select></label>
<div class="pop"><button class="tbtn" id="filbtn" title="Setores, grupos, tickers, agrupar e métrica (valem para todas as abas)">Filtros<span id="filn"></span> ▾</button><div class="pp" id="filpp"><div class="fg">
<span>Setores</span><div class="pop"><button class="tbtn" id="ms_set"></button><div class="pp" id="mp_set"></div></div>
<span>Grupos</span><div class="pop"><button class="tbtn" id="ms_grp"></button><div class="pp" id="mp_grp"></div></div>
<span>Tickers</span><div class="pop"><button class="tbtn" id="ms_tick"></button><div class="pp" id="mp_tick"></div></div>
<span>Agrupar</span><span class="seg" id="agseg"></span>
<span>Métrica</span><span class="seg" id="metseg"></span>
</div><div class="ft"><span class="btn sm" id="filrst">Restaurar padrão</span><span class="mu" style="margin-left:auto;font-size:11px">padrão: todos · Grupo · % PL</span></div></div></div>
<div class="srch"><input id="q" placeholder="Buscar  ( / )" title="Buscar papel, grupo ou fundo ( / ou Ctrl+K)" autocomplete="off" spellcheck="false"><div id="qres"></div></div>
<span class="seg" id="fz" title="Tamanho da fonte (fica guardado neste navegador)"><span data-fz="-1">A−</span><span data-fz="1">A+</span></span>
<button class="tbtn" id="tema" title="Tema claro / escuro / automático">◐</button>
</div><nav id="tabs"></nav></header>
<div id="ctx"><span id="tags"></span><span id="ctxt"></span></div>
<main id="main"></main>
<div id="dim"></div><aside id="drw" aria-label="Detalhe" tabindex="-1"></aside>
<script>
"use strict";
const D=/*DADOS*/;
// ================= utilidades =================
const $=(s,r=document)=>r.querySelector(s),$$=(s,r=document)=>[...r.querySelectorAll(s)];
const esc=s=>String(s??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const ok=v=>v!=null&&Number.isFinite(v);
const NF={},nf=c=>NF[c]||(NF[c]=new Intl.NumberFormat("pt-BR",{minimumFractionDigits:c,maximumFractionDigits:c}));
const br=(v,c=2)=>{if(!ok(v))return"—";const s=nf(c).format(v);return /^-0(,0+)?$/.test(s)?s.slice(1):s.replace("-","−")};
const sg=(v,c=2)=>{if(!ok(v))return"—";const s=br(v,c);return v>0&&s!=br(0,c)?"+"+s:s};
const pc=(v,c=2)=>ok(v)?br(v,c)+"%":"—";
const fD=(v,c=2)=>ok(v)?`<span class="${Math.abs(v)<.5*10**-c?"":v>0?"up":"dn"}">${sg(v,c)}</span>`:"—"; // acima dos peers = laranja, abaixo = navy
const pl=(n,w)=>`${n} ${w}${n==1?"":"s"}`;
const xx=v=>ok(v)?br(v,2)+"x":"—";
const dBR=d=>d?d.slice(8,10)+"/"+d.slice(5,7)+"/"+d.slice(2,4):"—",mBR=m=>m?m.slice(5,7)+"/"+m.slice(0,4):"—";
const norm=s=>String(s??"").normalize("NFD").replace(/[\u0300-\u036f]/g,"").toUpperCase().replace(/\s+/g," ").trim();
const sum=(a,f=x=>x)=>a.reduce((s,x)=>s+(f(x)||0),0),mean=a=>a.length?sum(a)/a.length:null;
const LS=(k,v)=>{try{if(v===undefined)return JSON.parse(localStorage.getItem("ppeers_"+k));localStorage.setItem("ppeers_"+k,JSON.stringify(v))}catch(e){return null}};
const cnpjF=c=>String(c||"").replace(/\D/g,"").replace(/^(\d{2})(\d{3})(\d{3})(\d{4})(\d{2})$/,"$1.$2.$3/$4-$5");
const qs=(s,q)=>{if(!s.length)return null;const p=(s.length-1)*q,i=Math.floor(p);return s[i]+(s[Math.min(i+1,s.length-1)]-s[i])*(p-i)};   // s ordenado
function zst(vs,n){if(!n)return{p25:null,p50:null,p75:null};const a=vs.slice().sort((x,y)=>x-y),z=n-a.length,i=a.findIndex(v=>v>=0);   // zeros implícitos (fundo válido sem o papel)
  const f=z?(i<0?a.concat(Array(z).fill(0)):a.slice(0,i).concat(Array(z).fill(0),a.slice(i))):a;return{p25:qs(f,.25),p50:qs(f,.5),p75:qs(f,.75)}}
const addD=(s,k)=>{const d=new Date(s+"T12:00:00Z");d.setUTCDate(d.getUTCDate()+k);return d.toISOString().slice(0,10)};
// ================= dados =================
const txF=t=>String(t||"").replace(/^DI ?\+ ?([\d,]+)%?/,"DI+ $1").replace(/(\d),(\d\d)\d+/g,"$1,$2");
const A=(D.A||[]).map((r,i)=>({i,c:r[0],g:r[1]||"Sem grupo",s:r[2]||"Sem classificação",v:r[3]||"",ix:r[4]||"",tx:txF(r[5]),sp:r[6],du:r[7],par:r[8],fl:r[9]||"",dt:r[10]||"",src:(D.AS||[])[i]||""}));
A.forEach(a=>{a.ni=/^\(?confidencial|^sem codigo/i.test(a.c)||a.g=="Confidencial"||/^sem classifica/i.test(a.s)||/composto/.test(a.fl);   // "não identificado": fora de rankings e HHI
  a.l=/^sem codigo/i.test(a.c)?"s/ cód.: "+a.c.replace(/^sem codigo:\s*/i,"").slice(0,28):a.c+(a.v?" – "+a.v.slice(5,7)+"/"+a.v.slice(2,4):"")});
const AC=new Map(A.map(a=>[a.c,a])),GR=new Map();A.forEach(a=>{if(!GR.has(a.g))GR.set(a.g,[]);GR.get(a.g).push(a)});
const GS=new Map([...GR].map(([g,as])=>[g,[...new Set(as.map(a=>a.s))].sort().join(" / ")]));
const niG=g=>(GR.get(g)||[]).every(a=>a.ni);
const CR=D.CR||{issuers:{},assets:{},issuerNames:{},warnings:[],watchlist:[],assetIssues:{},durationDates:{}};
const issOf=a=>{const c=CR.assets?.[a.c]||"";return{c,r:CR.issuers?.[c]||null}};
const levOf=a=>{const r=CR.issuers?.[CR.assets?.[a.c]];return ok(r?.value)?r.value:null};
const GI=new Map();
function gIss(g){if(GI.has(g))return GI.get(g);const M=new Map();(GR.get(g)||[]).forEach(a=>{const {c,r}=issOf(a);if(!c)return;if(!M.has(c))M.set(c,{c,n:CR.issuerNames?.[a.c]||"",r,cods:[]});M.get(c).cods.push(a.c)});const o=[...M.values()];GI.set(g,o);return o}
const gLev=g=>{const v=gIss(g).map(x=>x.r?.value).filter(ok);return v.length?Math.max(...v):null};
const gAl=g=>[...new Set(gIss(g).flatMap(x=>(x.r?.alerts||[]).filter(t=>!/^Régua não avaliada/i.test(t))))];
const F=(D.F||[]).map((f,i)=>({i,n:f[0],t:f[1],d:f[2],c:(f[3]||"").replace(/\D/g,"")})),MBASE=F.length,NOS=F.filter(f=>f.t=="n"),FIX=F.filter(f=>f.t=="p");
const nmC=f=>f?f.n.replace(/\s*\[[\d./\-]+\]\s*$/,""):"—";
const MS=D.meses||[],MF=D.mfim||[],DT=D.datas||[],NM=MS.length,ND=DT.length;   // MF: o JS antigo lia D.mFim (chave inexistente)
let phNull=0;const PH=MS.map(()=>new Map());
(D.PH||[]).forEach(([m,fi,ai,p])=>{if(!ok(p)){phNull++;return}const L=PH[m].get(fi);L?L.push([ai,p]):PH[m].set(fi,[[ai,p]])});
const OH=F.map(()=>[]);(D.OH||[]).forEach(([fi,ai,i0,w])=>OH[fi].push({ai,i0,w}));   // o JS antigo guardava arrays e lia s.ai/s.i0/s.w
const PG=D.PG||{},PGK=Object.keys(PG),PGS=Object.fromEntries(PGK.map(g=>[g,new Set(PG[g].map(c=>String(c).replace(/\D/g,"")))]));
const PGF=D.PGF||{},grupoDe=f=>f?(f.n in PGF?PGF[f.n]:PG[f.n]?f.n:PGK.filter(g=>norm(f.n).startsWith(norm(g))).sort((a,b)=>b.length-a.length)[0]||null):null;   // PGF = mapa do Python; sem ele, pelo nome
const pgDe=c=>PGK.filter(g=>PGS[g].has(c));
// mercado inteiro: blob gzip decodificado só quando pedido
const MER=[];let MB=null,MLOAD=null;const MC=new Map();
function loadMarket(){if(MLOAD)return MLOAD;MLOAD=(async()=>{if(!D.M)throw new Error("arquivo sem carteiras do mercado");
  const b=atob(D.M),u=new Uint8Array(b.length);for(let i=0;i<b.length;i++)u[i]=b.charCodeAt(i);
  const buf=await new Response(new Blob([u]).stream().pipeThrough(new DecompressionStream("gzip"))).arrayBuffer();
  if(buf.byteLength%6||(D.MCOUNT!=null&&buf.byteLength/6!==D.MCOUNT))throw new Error("dados do mercado incompletos");
  MB=new DataView(buf);D.M=null;(D.MF||[]).forEach(f=>{const x={i:F.length,n:f[0],t:"m",d:f[2],r:f[3]||"",c:((f[0].match(/\[([\d./\-]+)\]\s*$/)||[])[1]||"").replace(/\D/g,"")};F.push(x);MER.push(x)});QI=null})();
  MLOAD.catch(()=>{MLOAD=null});return MLOAD}
function posM(fi,m){const k=fi*1000+m;if(MC.has(k))return MC.get(k);const e=D.MI?.[fi-MBASE]?.find(x=>x[0]===m);if(!e||!MB)return null;
  const [,i0,n]=e,L=new Array(n);for(let j=0;j<n;j++){const o=(i0+j)*6;L[j]=[MB.getUint16(o,true),MB.getFloat32(o+2,true)]}MC.set(k,L);return L}
const plP=(fi,m)=>((fi<MBASE?D.PPL:D.MP)||{})[fi]?.[m];
const qP=(fi,m)=>((fi<MBASE?D.PQ:D.MQ)||{})[fi]?.[m]||null;
// carteira de um peer/fundo do mercado no mês m: null = sem carteira; inv = quarentena (nunca conta zero)
function hP(fi,m){if(m<0||m>=NM)return null;const q=qP(fi,m),pl=plP(fi,m);if(q)return{m,pl,inv:q,L:[]};
  let L=fi<MBASE?PH[m].get(fi):posM(fi,m);
  if(!L){if(fi<MBASE&&D.PC?.[fi]?.[m]=="available"&&pl>0)L=[];else return null}   // PL válido sem debêntures = 0
  return{m,pl,L}}
// carteira de um fundo nosso no dia d (OH em % PL)
function hN(fi,d){if(d<0||(D.FD?.[fi]||"")[d]!="1")return null;const pl=D.NPL?.[fi]?.[d],L=[];
  OH[fi].forEach(s=>{const j=d-s.i0;if(j<0||j>=s.w.length)return;const v=s.w[j];if(v!=null&&Math.abs(v)>1e-9)L.push([s.ai,v])});return{d,pl,L}}
const idxAte=d=>{let i=ND-1;while(i>=0&&DT[i]>d)i--;return i};
function confPct(m){let c=0,t=0;FIX.forEach(f=>{const h=hP(f.i,m);if(!h||h.inv||!(h.pl>0))return;h.L.forEach(([ai,p])=>{const v=p*h.pl;t+=v;if(/confidencial/i.test(A[ai].c)||A[ai].g=="Confidencial")c+=v})});return t?c/t*100:0}
const CONF=MS.map((_,m)=>confPct(m));
let mAb=NM-1;while(mAb>0&&CONF[mAb]>=20)mAb--;   // último mês "aberto" (confidencial < 20%)
// ================= estado =================
const TABS=[["geral","Visão geral"],["pos","Posicionamento"],["conc","Concentração e evolução"],["des","Desempenho"],["cred","Crédito e monitorados"],["dados","Dados e método"]];
const S={tab:"geral",f:NOS[0]?.i,fs:new Set(NOS[0]?[NOS[0].i]:[]),u:"fundo",pg:null,m:mAb,nd:"mes",agr:"grupo",met:"pct",set:null,grp:null,tick:null,modo:"todos",minP:1,apx:false,pex:null,
  ev:[Math.max(0,ND-127),ND-1],pm:"faixa",eqJ:"12M",eqS:null,eqE:null,eqMode:"base",eqLim:"10",eqW:"pond",crs:"all",crsMiss:false,crA:"watch",crMiss:false,n:{},
  watch:new Set((LS("watch")||CR.watchlist||[]).map(c=>String(c).toUpperCase()))};
const dOf=m=>typeof S.nd=="number"?S.nd:S.nd=="ult"||m<0?ND-1:idxAte(MF[m]);   // padrão: nossa carteira no fim do mesmo mês CVM; S.nd número = data diária escolhida
const mesDe=d=>{let k=-1;MF.forEach((x,i)=>{if(x<=d)k=i});return k};   // último mês CVM fechado até a data
const mL=m=>m<0?"última de cada fundo":mBR(MS[m]);
function univ(){if(S.u=="mercado")return MER;if(S.u=="grupos"&&S.pg){const c=new Set([...S.pg].flatMap(g=>[...PGS[g]]));return FIX.filter(f=>c.has(f.c))}   // união de CNPJs, sem duplicar
  if(S.u!="fundo")return FIX;const g=grupoDe(F[S.f]);return g?FIX.filter(f=>PGS[g].has(f.c)):FIX}
const peersOn=()=>univ().filter(f=>!S.pex||!S.pex.has(f.i));
const UN=()=>S.u=="mercado"?"Mercado inteiro":S.u=="grupos"&&S.pg?"Peers "+[...S.pg].join(" + "):S.u!="fundo"||!grupoDe(F[S.f])?"Peers gerais":"Peers "+grupoDe(F[S.f]);
// filtros globais (setores / grupos / tickers): valem para tudo, exceto as gavetas (detalhe do item inteiro)
const okA=a=>(!S.set||S.set.has(a.s))&&(!S.grp||S.grp.has(a.g))&&(!S.tick||S.tick.has(a.c));
const fOn=()=>!!(S.set||S.grp||S.tick),fKey=()=>[S.set,S.grp,S.tick].map(x=>x?[...x].join("\u0001"):"").join("|");
const clica=(sel,v,all)=>{if(!sel)return new Set([v]);const s=new Set(sel);s.has(v)?s.delete(v):s.add(v);return !s.size||all.every(x=>s.has(x))?null:s};   // 1º clique: só ele; depois soma/tira
const fV=(v,u=S.met)=>u=="fin"?br(v,2):pc(v),unT=(u=S.met)=>u=="fin"?"(R$ mm)":"(% PL)",unD=(u=S.met)=>u=="fin"?"(R$ mm)":"(p.p.)";
const PE=(low)=>S.u=="mercado"?(low?"fundos":"Mercado"):(low?"peers":"Peers");
const refNome=()=>S.fs.size==1?nmC(F[[...S.fs][0]]):`Consolidado (${S.fs.size} fundos)`;
const spU=a=>ok(a.sp)&&(S.apx||!/emissão/.test(a.fl))?a.sp:null;
const duU=a=>ok(a.du)&&a.du>=0&&(S.apx||!/dur=prazo/.test(a.fl))?a.du:null;
const isSt=a=>a.c.split("/").some(c=>S.watch.has(c.trim().toUpperCase()));
// ================= foto (nós x universo) por mês =================
const SNC=new Map();
const hU=(fi,m)=>{if(m>=0)return hP(fi,m);for(let k=NM-1;k>=0;k--){const h=hP(fi,k);if(h)return h}return null};   // m = -1: última carteira de cada fundo
const cut=(h,flt)=>flt?{...h,L:h.L.filter(([ai])=>flt(A[ai]))}:h;
function refAt(d,flt){const per=[];NOS.filter(f=>S.fs.has(f.i)).forEach(f=>{const h=hN(f.i,d);if(h)per.push({f,h:cut(h,flt)})});
  const allPL=per.length>0&&per.every(x=>x.h.pl>0),W=per.map(x=>allPL?x.h.pl:1),WS=sum(W),R=new Map();
  per.forEach((x,j)=>x.h.L.forEach(([ai,p])=>R.set(ai,(R.get(ai)||0)+p*W[j]/WS)));   // consolidado = Σ R$ / Σ PL (o antigo fazia média simples)
  return{per,ref:per.length?{d,L:[...R],pl:allPL?WS:null,w:per.length>1?(allPL?"ponderado por PL":"média simples: PL ausente"):""}:null}}
function snap(m,o={}){const flt=o.raw||!fOn()?null:okA,d=o.d??dOf(m),key=[S.u,S.pg?[...S.pg].join("."):"",S.f,[...S.fs].join("."),S.pex?[...S.pex].join("."):"",d,m,MER.length,flt?fKey():"-"].join("|");if(SNC.has(key))return SNC.get(key);
  const {per,ref}=refAt(d,flt),val=[],inv=[],miss=[];peersOn().forEach(f=>{const h=hU(f.i,m);if(!h)miss.push(f);else if(h.inv)inv.push({f,h});else val.push({f,h:cut(h,flt)})});
  const ms=m<0?val.concat(inv).map(x=>x.h.m):[];
  const r={m,d,ref,per,val,inv,miss,agg:{},mix:ms.length?[Math.min(...ms),Math.max(...ms)]:null};SNC.set(key,r);if(SNC.size>80)SNC.delete(SNC.keys().next().value);return r}
const KF={setor:a=>a.s,grupo:a=>a.g,ativo:a=>a.i};
function aggOf(L,kf,flt){const G=new Map();for(const [ai,p] of L){const a=A[ai];if(flt&&!flt(a))continue;const k=kf(a);G.set(k,(G.get(k)||0)+p)}return G}
// linhas nós x universo por chave (média com zeros = Σ/# válidos; mediana/P75 com zeros implícitos)
function linhas(s,kn,u=S.met){const ck=kn+u;if(s.agg[ck])return s.agg[ck];const kf=KF[kn],fin=u=="fin",cv=(L,pl)=>fin?L.map(([ai,p])=>[ai,p/100*(pl||0)/1e6]):L;   // R$ mm = % PL / 100 × PL
  let R=new Map();if(s.ref){if(fin)s.per.forEach(x=>aggOf(cv(x.h.L,x.h.pl),kf).forEach((v,k)=>R.set(k,(R.get(k)||0)+v)));else R=aggOf(s.ref.L,kf)}
  const PS=s.val.map(x=>aggOf(cv(x.h.L,x.h.pl),kf)),n=PS.length,keys=new Set(R.keys());
  PS.forEach(G=>G.forEach((_,k)=>keys.add(k)));
  const rows=[...keys].map(k=>{const vs=[];let mx=-Infinity,mxf=null,t=0;PS.forEach((G,j)=>{const v=G.get(k);if(v!=null&&Math.abs(v)>1e-9){vs.push(v);t+=v;if(v>mx){mx=v;mxf=s.val[j].f}}});
    const z=zst(vs,n),rv=s.ref?(R.get(k)||0):null,me=n?t/n:null;
    const r={k,ref:rv,med:me,mdn:z.p50,p25:z.p25,p75:z.p75,max:vs.length?mx:(n?0:null),mn:n?(vs.length<n?Math.min(0,...vs):Math.min(...vs)):null,mxf,mxn:nmC(mxf),nh:vs.length,np:n,dl:ok(rv)&&n?rv-me:null,
      pct:ok(rv)&&n?(vs.filter(v=>v<rv).length+(rv>0?n-vs.length:0))/n*100:null};
    if(kn=="ativo"){const a=A[k];Object.assign(r,{ai:k,nome:a.l,g:a.g,s:a.s,ix:a.ix,tx:a.tx,sp:a.sp,du:a.du,par:a.par,fl:a.fl,v:a.v,ni:a.ni})}
    else{r.nome=k;r.ni=kn=="grupo"?niG(k):k=="Sem classificação"||k=="Confidencial";if(kn=="grupo"){r.se=GS.get(k)||"";r.lev=gLev(k);r.al=gAl(k).join(" | ")}}
    return r});
  s.agg[ck]=rows;return rows}
// perfil de um book: exposição, concentração (sem "não identificado"), spread/duration/DL-EBITDA ponderados, estressados
function perfil(L){const o={tot:0,ni:0,na:0,ng:0,top1:"",top1p:null,t5:null,hhi:null,sp:null,du:null,lev:null,st:0,spc:null};let sw=0,ss=0,dw=0,dd=0,lw=0,ll=0,pos=0,sP=0,sL=0;
  const G=new Map(),SV=[],DV=[],LI=new Map(),cs=new Set(),cc=new Set(),cS=new Set(),cSc=new Set();
  for(const [ai,p] of L){const a=A[ai],st=isSt(a);o.tot+=p;o.na++;if(st)o.st+=p;if(!(p>0))continue;const sp=spU(a),du=duU(a),lv=levOf(a);
    pos+=p;cs.add(a.c);if(st){sP+=p;cS.add(a.c)}
    if(ok(sp)){sw+=p;ss+=p*sp;SV.push(sp)}if(ok(du)){dw+=p;dd+=p*du;DV.push(du)}if(ok(lv)){lw+=p;ll+=p*lv;LI.set(CR.assets?.[a.c],lv);cc.add(a.c);if(st){sL+=p;cSc.add(a.c)}}
    if(a.ni)o.ni+=p;else G.set(a.g,(G.get(a.g)||0)+p)}
  // média simples (por posição; DL/EBITDA por emissor único) e disponibilidade dos indicadores (% do book positivo)
  Object.assign(o,{spm:mean(SV),dum:mean(DV),levm:LI.size?mean([...LI.values()]):null,stb:pos?sP/pos*100:null,spcov:pos?sw/pos*100:null,ducov:pos?dw/pos*100:null,
    levc:pos?lw/pos*100:null,levsc:sP?sL/sP*100:null,levcc:cs.size?cc.size/cs.size*100:null,levscc:cS.size?cSc.size/cS.size*100:null});
  const gs=[...G].sort((x,y)=>y[1]-x[1]),T=sum(gs,x=>x[1]);o.ng=gs.length;
  if(T>0){const sh=gs.map(x=>x[1]/T);o.top1=gs[0][0];o.top1p=sh[0]*100;o.t5=sum(sh.slice(0,5))*100;o.hhi=sum(sh,v=>v*v)*1e4}
  o.sp=sw?ss/sw:null;o.du=dw?dd/dw:null;o.lev=lw?ll/lw:null;o.spc=o.tot>0?sw/o.tot*100:null;return o}
function baseTxt(s){const v=s.val.length,q=s.inv.length,x=s.miss.length;
  return `${esc(UN())} · CVM ${s.m<0?"última de cada fundo"+(s.mix?` (${mBR(MS[s.mix[0]])}–${mBR(MS[s.mix[1]])}${s.mix[0]<s.mix[1]?", meses misturados":""})`:""):mBR(MS[s.m])}${CONF[s.m]>=1?` (${br(CONF[s.m],0)}% confidencial)`:""}${fOn()?" · filtrado":""} · ${v} válidos de ${v+q+x}${q?` · ${q} em quarentena`:""}${x?` · ${x} sem carteira`:""} · ${esc(refNome())} em ${s.ref?dBR(DT[s.d]):"—"}${s.ref?.w?" ("+s.ref.w+")":""}`}
// ================= gráficos =================
const FONT='"Segoe UI",system-ui,-apple-system,Roboto,Arial,sans-serif';
const css=n=>getComputedStyle(document.documentElement).getPropertyValue(n).trim();
const OKI=["#1F2A4D","#0072B2","#009E73","#CC79A7","#56B4E9","#6A51A3","#999999"];
const PAL=["#1F2A4D","#0072B2","#009E73","#CC79A7","#56B4E9","#6A51A3","#8C6D31","#0B7285","#A61E4D","#74B816","#999999"];
const mg=(a,b)=>{const o={...a};for(const k in b){o[k]=b[k]&&typeof b[k]=="object"&&!Array.isArray(b[k])&&a[k]&&typeof a[k]=="object"?mg(a[k],b[k]):b[k]}return o};
function LAY(x={}){const mu=css("--mu"),ln=css("--line");
  return mg({font:{family:FONT,size:11,color:mu},separators:",.",paper_bgcolor:"rgba(0,0,0,0)",plot_bgcolor:"rgba(0,0,0,0)",
    margin:{l:56,r:x.yaxis2?60:16,t:8,b:44},hovermode:"x unified",showlegend:true,legend:{orientation:"h",y:-0.16,x:0,yanchor:"top",font:{size:10.5}},
    hoverlabel:{bgcolor:css("--card"),bordercolor:ln,font:{color:css("--tx"),family:FONT}},
    xaxis:{showgrid:false,linecolor:ln,tickfont:{size:10.5},automargin:true},yaxis:{gridcolor:ln,zeroline:false,automargin:true,fixedrange:true}},x)}
if(window.Plotly)Plotly.register({moduleType:"locale",name:"pt-BR",dictionary:{},format:{days:["Domingo","Segunda","Terça","Quarta","Quinta","Sexta","Sábado"],shortDays:["dom","seg","ter","qua","qui","sex","sáb"],months:["janeiro","fevereiro","março","abril","maio","junho","julho","agosto","setembro","outubro","novembro","dezembro"],shortMonths:["jan","fev","mar","abr","mai","jun","jul","ago","set","out","nov","dez"],date:"%d/%m/%Y",decimal:",",thousands:"."}});
const CFG={locale:"pt-BR",displaylogo:false,responsive:true,showAxisRangeEntryBoxes:false,modeBarButtonsToRemove:["zoom2d","pan2d","select2d","lasso2d","zoomIn2d","zoomOut2d","autoScale2d","resetScale2d","hoverClosestCartesian","hoverCompareCartesian","toggleSpikelines"]};
// linhas: todas cinza finas; clique (legenda ou linha) destaca com cor e espessura; várias ao mesmo tempo; "limpar" volta ao padrão (nós em laranja).
// eixo y: escala inicial robusta (P2–P98 quando há extremos, com aviso ▲/▼ dos pontos fora); arrastar o eixo muda a escala; duplo clique ou "eixo Y" volta.
function yRob(tr){const v=[];tr.forEach(t=>{if((t.yaxis||"y")!="y"||t.type=="bar")return;(t.y||[]).forEach(y=>{if(ok(y))v.push(y)})});if(v.length<3)return null;v.sort((a,b)=>a-b);
  const a=v[0],b=v.at(-1),p2=qs(v,.02),p98=qs(v,.98),cut=p98>p2&&(b-a)>1.5*(p98-p2),lo=cut?p2:a,hi=cut?p98:b,pd=Math.max((hi-lo)*.06,Math.abs(hi)*.01,1e-6);return[lo-pd,hi+pd]}
function yOut(el){const r=el._fullLayout?.yaxis?.range;if(!r)return[0,0];let up=0,dn=0;el.data.forEach(t=>{if((t.yaxis||"y")!="y"||t.type=="bar")return;(t.y||[]).forEach(y=>{if(ok(y)){if(y>r[1])up++;else if(y<r[0])dn++}})});return[up,dn]}
function yAnn(el){const [up,dn]=yOut(el),c=css("--warn"),A_=[];if(up)A_.push({xref:"paper",yref:"paper",x:0,y:1,xanchor:"left",yanchor:"top",text:`▲ ${up} ${up==1?"ponto":"pontos"} acima da escala`,showarrow:false,font:{size:10,color:c}});
  if(dn)A_.push({xref:"paper",yref:"paper",x:0,y:0,xanchor:"left",yanchor:"bottom",text:`▼ ${dn} ${dn==1?"ponto":"pontos"} abaixo da escala`,showarrow:false,font:{size:10,color:c}});
  const o=el._hlb?.querySelector(".out");if(o)o.textContent=(up?`▲ ${up} acima`:"")+(up&&dn?" · ":"")+(dn?`▼ ${dn} abaixo`:"")+(up||dn?" da escala":"");return A_}
function hlApply(el){const ix=[],c=[],w=[],o=[],g=css("--hlg");el.data.forEach((t,i)=>{const m=t.meta;if(!m||!m.hl)return;const on=el._hs.has(i);ix.push(i);c.push(on?m.c:g);w.push(on?m.w||2.5:1);o.push(on?1:.9)});
  if(ix.length)Plotly.restyle(el,{"line.color":c,"line.width":w,"marker.color":c,opacity:o},ix)}
function hlInit(el,l){el._hs=new Set(el.data.map((t,i)=>t.meta?.on?i:-1).filter(i=>i>=0));el._hd=new Set(el._hs);el._yr=l.yaxis?.range?.slice()||null;hlApply(el);
  if(!el._hlb||!el._hlb.isConnected){const b=document.createElement("div");b.className="hlb";b.innerHTML='<button class="btn sm" data-hl="clr" title="Volta ao padrão: tudo cinza, nós em laranja">limpar</button><button class="btn sm" data-hl="y" title="Volta a escala inicial do eixo Y (ou duplo clique no gráfico)">eixo Y</button><span class="out"></span><span class="hint" title="Clique na legenda ou numa linha para destacar (várias ao mesmo tempo). Arraste o eixo Y (pontas = escala, meio = desloca) ou arraste na vertical dentro do gráfico para ampliar. Duplo clique ou o botão eixo Y voltam à escala inicial.">clique na linha ou legenda destaca · arraste o eixo Y · duplo clique volta</span>';
    el.parentNode.insertBefore(b,el);el._hlb=b;b.onclick=e=>{const k=e.target.closest("[data-hl]")?.dataset.hl;if(k=="clr"){el._hs=new Set(el._hd);hlApply(el)}else if(k=="y"&&el._yr)Plotly.relayout(el,{"yaxis.range":el._yr.slice(),"yaxis.autorange":false})}}
  const tog=i=>{if(!el.data[i]?.meta?.hl)return false;el._hs.has(i)?el._hs.delete(i):el._hs.add(i);hlApply(el);return true};
  ["plotly_legendclick","plotly_legenddoubleclick","plotly_click","plotly_relayout"].forEach(n=>el.removeAllListeners?.(n));
  el.on("plotly_legendclick",e=>!tog(e.curveNumber));el.on("plotly_legenddoubleclick",()=>false);
  el.on("plotly_click",e=>{const fl=el._fullLayout,R=el.getBoundingClientRect(),my=e.event?.clientY;let best=null,bd=1e9;
    (e.points||[]).forEach(p=>{const t=el.data[p.curveNumber];if(!t?.meta?.hl||!ok(p.y))return;const ax=fl[(t.yaxis||"y").replace(/^y/,"yaxis")]||fl.yaxis,py=R.top+fl._size.t+ax.l2p(p.y),d=my==null?0:Math.abs(py-my);if(d<bd){bd=d;best=p.curveNumber}});
    if(best!=null&&bd<28)tog(best)});
  el.on("plotly_relayout",e=>{if(!Object.keys(e||{}).some(k=>k.startsWith("yaxis")))return;Plotly.relayout(el,{annotations:yAnn(el)})})}
function plot(el,tr,l){if(!el)return;if(!window.Plotly){el.innerHTML='<p class="empty">Plotly não carregou (pip install plotly).</p>';return}
  if(!tr.length){el.innerHTML='<p class="empty">Sem dados para a seleção.</p>';return}
  if(l&&l._hl){const yr=yRob(tr);l=mg(l,{dragmode:"zoom",xaxis:{fixedrange:true},yaxis:{fixedrange:false,...(yr?{range:yr,autorange:false}:{})}})}
  Plotly.react(el,tr,LAY(l),l&&l._hl?{...CFG,doubleClick:"reset"}:CFG);if(l&&l._hl){hlInit(el,l);const an=yAnn(el);if(an.length)Plotly.relayout(el,{annotations:an})}if(l&&l._click){el.removeAllListeners?.("plotly_click");el.on("plotly_click",e=>{const c=e.points?.[0]?.customdata;if(c!=null)l._click(c)})}}
const IO=new IntersectionObserver(es=>es.forEach(e=>{if(e.isIntersecting&&e.target._draw){const f=e.target._draw;e.target._draw=null;IO.unobserve(e.target);try{f(e.target)}catch(err){console.error(err);e.target.innerHTML='<p class="empty">Erro ao desenhar: '+esc(err.message)+'</p>'}}}),{rootMargin:"300px"});
let CH=[],chN=0;
const chart=(fn,h=300)=>{const id="ch"+(++chN);CH.push([id,fn]);return `<div id="${id}" class="ch" style="height:${h}px"></div>`};
function arm(){CH.forEach(([id,fn])=>{const el=document.getElementById(id);if(el){el._draw=fn;IO.observe(el)}});CH=[]}
const purge=r=>{if(window.Plotly)$$(".js-plotly-plot",r).forEach(p=>Plotly.purge(p))};
// série: nossa % PL diária (consolidado) × universo mensal (média com zeros, mediana, P25–P75) + # detentores
function serieN(fi,pred){const fd=D.FD?.[fi]||"",out=new Array(ND);for(let d=0;d<ND;d++)out[d]=fd[d]=="1"?0:null;
  OH[fi].forEach(s=>{if(!pred(A[s.ai]))return;for(let j=0;j<s.w.length;j++){const d=s.i0+j,v=s.w[j];if(v!=null&&out[d]!=null)out[d]+=v}});return out}
function serieRef(pred){const fs=NOS.filter(f=>S.fs.has(f.i)),SS=fs.map(f=>serieN(f.i,pred)),PL=fs.map(f=>D.NPL?.[f.i]||[]);
  return DT.map((_,d)=>{let n=0,w=0,eq=false,c=0,se=0;fs.forEach((f,j)=>{const v=SS[j][d];if(v==null)return;c++;se+=v;const p=PL[j][d];if(p>0){n+=v*p;w+=p}else eq=true});return c?(!eq&&w?n/w:se/c):null})}
function serieP(pred){const U=peersOn();return MS.map((_,m)=>{const v=[];let h=0;U.forEach(f=>{const x=hP(f.i,m);if(!x||x.inv)return;let s=0;for(const [ai,p] of x.L)if(pred(A[ai]))s+=p;v.push(s);if(Math.abs(s)>1e-9)h++});
  v.sort((a,b)=>a-b);return{n:v.length,h,me:mean(v),md:qs(v,.5),p25:qs(v,.25),p75:qs(v,.75)}})}
const serieF=(f,pred)=>MS.map((_,m)=>{const x=hP(f.i,m);if(!x||x.inv)return null;let s=0;for(const [ai,p] of x.L)if(pred(A[ai]))s+=p;return s});
// o = {i0,i1: janela diária; win: meses CVM só da janela; ind: um a um; per: linha de cada fundo nosso}
function evoTr(pred,hold,o={}){const i0=o.i0??0,i1=o.i1??ND-1,X=DT.slice(i0,i1+1),y=serieRef(pred).slice(i0,i1+1),P=serieP(pred),pe=PE(),T=[];
  let ms=MS.map((_,m)=>m);if(o.win){ms=ms.filter(m=>MF[m]>=DT[i0].slice(0,8)+"01"&&MF[m]<=DT[i1]);if(ms.length<2)ms=MS.map((_,m)=>m).filter(m=>MF[m]<=DT[i1]).slice(-3)}   // CVM defasada: 3 últimos meses
  const XM=ms.map(m=>MF[m]),Q=ms.map(m=>P[m]);
  if(o.ind)peersOn().forEach(f=>{const v=serieF(f,pred);T.push({type:"scatter",mode:"lines+markers",name:nmC(f),x:XM,y:ms.map(m=>v[m]),line:{width:1,dash:"dot",color:css("--peer")},marker:{size:3},showlegend:false,meta:{hl:1,c:PAL[(T.length+1)%PAL.length],w:2},hovertemplate:esc(nmC(f))+": %{y:.2f}%<extra></extra>"})});
  else T.push({type:"scatter",mode:"lines",x:XM,y:Q.map(p=>p.p25),line:{width:0},showlegend:false,hoverinfo:"skip"},
    {type:"scatter",mode:"lines",name:pe+" P25–P75",x:XM,y:Q.map(p=>p.p75),fill:"tonexty",fillcolor:"rgba(138,147,166,.22)",line:{width:0},hoverinfo:"skip"});
  T.push({type:"scatter",mode:"lines+markers",name:pe+" média",x:XM,y:Q.map(p=>p.me),customdata:Q.map(p=>p.n),line:{width:2,color:css("--navyl")},marker:{size:5},meta:{hl:1,c:css("--navyl"),w:2.5},hovertemplate:pe+" média: %{y:.2f}% (n=%{customdata})<extra></extra>"},
    {type:"scatter",mode:"lines",name:pe+" mediana",x:XM,y:Q.map(p=>p.md),line:{width:1.5,color:css("--navyl"),dash:"dash"},meta:{hl:1,c:css("--navyl"),w:2},hovertemplate:pe+" mediana: %{y:.2f}%<extra></extra>"});
  if(o.per&&S.fs.size>1)NOS.filter(f=>S.fs.has(f.i)).forEach((f,i)=>T.push({type:"scatter",mode:"lines",name:nmC(f),x:X,y:serieN(f.i,pred).slice(i0,i1+1),line:{width:1.2,color:PAL[(i+1)%PAL.length]},connectgaps:false,meta:{hl:1,c:PAL[(i+1)%PAL.length],w:2},hovertemplate:esc(nmC(f))+": %{y:.2f}%<extra></extra>"}));
  T.push({type:"scatter",mode:"lines",name:refNome(),x:X,y,line:{width:2.5,color:css("--lar")},connectgaps:false,meta:{hl:1,c:css("--lar"),w:2.8,on:1},hovertemplate:esc(refNome())+": %{y:.2f}%<extra></extra>"});
  if(hold)T.unshift({type:"bar",name:"# "+PE(1)+" com",x:XM,y:Q.map(p=>p.h),yaxis:"y2",marker:{color:css("--peer"),opacity:.35},hovertemplate:"# com: %{y}<extra></extra>"});
  return T}
const evoL=hold=>({_hl:1,yaxis:{title:{text:"% PL"}},...(hold?{yaxis2:{title:{text:"# fundos com",font:{color:css("--mu")}},overlaying:"y",side:"right",showgrid:false,rangemode:"tozero",fixedrange:true}}:{}),bargap:.5});
// composição diária do consolidado por chave (mesmo peso do consolidado: PL quando todos têm, senão média simples)
function compo(pred,kn,i0,i1){const fs=NOS.filter(f=>S.fs.has(f.i)),n=i1-i0+1,W=fs.map(()=>new Array(n).fill(0)),kf=KF[kn],K=new Map();
  for(let j=0;j<n;j++){const d=i0+j,on=fs.map(f=>(D.FD?.[f.i]||"")[d]=="1"),pl=fs.map(f=>D.NPL?.[f.i]?.[d]);let c=0,ws=0,all=true;
    fs.forEach((f,k)=>{if(!on[k])return;c++;if(pl[k]>0)ws+=pl[k];else all=false});fs.forEach((f,k)=>{W[k][j]=on[k]?(all?pl[k]/ws:1/c):0})}
  fs.forEach((f,k)=>OH[f.i].forEach(s=>{const a=A[s.ai];if(!pred(a))return;const key=kf(a);let r=K.get(key);if(!r)K.set(key,r=new Array(n).fill(0));
    for(let j=0;j<s.w.length;j++){const d=s.i0+j,v=s.w[j];if(d>=i0&&d<=i1&&v!=null)r[d-i0]+=v*W[k][d-i0]}}));
  return K}
// ================= tabelas =================
const TB={};let tbN=0;
function tabela(cols,rows,o={}){const id="tb"+(++tbN);TB[id]={cols,rows:rows.slice(),o,sc:null,dir:1,R:[]};return{id,html:`<div class="tw" data-tw="${id}" ${o.h?`style="max-height:${o.h}"`:""}>${tabHTML(id)}</div>`}}
function tabHTML(id){const t=TB[id],{rows,o,cols}=t,isT=r=>o.tot&&o.tot(r),fx=rows.filter(isT),mv=rows.filter(r=>!isT(r)),cut=o.max&&mv.length>o.max;
  const M=cut?mv.slice(0,o.max):mv;t.R=M.concat(fx);
  return `<table class="t${o.ns?" ns":""}" id="${id}"><thead><tr>${cols.map((c,i)=>c.hide?"":`<th class="${c.l?"l":""}" ${o.ns?"":`data-sc="${i}"`} ${c.tip?`title="${esc(c.tip)}"`:""}>${c.t}${c.u?` <span class="un">${c.u}</span>`:""}${t.sc===i?(t.dir>0?" ▾":" ▴"):""}</th>`).join("")}</tr></thead><tbody>`+
   t.R.map((r,i)=>`<tr class="${isT(r)?"tot ":""}${o.rc?o.rc(r)||"":""}${o.onrow&&!isT(r)?" cl":""}" data-i="${i}">${cols.map(c=>{if(c.hide)return"";const v=r[c.k];
     const pb=c.pb&&ok(v)&&!isT(r);return `<td class="${c.l?"l":""}${c.wr?" wr":""}${c.wr==2?" wr2":""}${pb?" pbar":""}"${pb?` style="--p:${Math.min(100,Math.abs(v)/c.pb*100).toFixed(1)}%"`:""}>${c.f?c.f(v,r):esc(v??"—")}</td>`}).join("")}</tr>`).join("")+
   `</tbody></table>`+(cut?`<p class="foot">Mostrando ${o.max} de ${mv.length} linhas · o CSV tem todas.</p>`:"")+(!rows.length?'<p class="empty">Nada para a seleção.</p>':"")}
function ordena(id,i){const t=TB[id],c=t.cols[i],k=c.sk||c.k;t.dir=t.sc===i?-t.dir:1;t.sc=i;
  const isT=r=>t.o.tot&&t.o.tot(r),fx=t.rows.filter(isT),mv=t.rows.filter(r=>!isT(r));
  const v0=mv.map(r=>r[k]).find(v=>v!=null&&v!=="");const tp=typeof v0=="number"?"n":typeof v0=="string"&&/^\d{4}-\d{2}(-\d{2})?$/.test(v0)?"d":"s";
  const nul=x=>x==null||x===""||(typeof x=="number"&&!isFinite(x));
  mv.sort((a,b)=>{const x=a[k],y=b[k],nx=nul(x),ny=nul(y);if(nx||ny)return nx-ny;const r=tp=="s"?String(x).localeCompare(String(y),"pt-BR",{numeric:true}):tp=="d"?(x<y?1:x>y?-1:0):(y-x);return r*t.dir});
  t.rows=mv.concat(fx);redrawTB(id)}
const redrawTB=id=>{const w=document.querySelector(`[data-tw="${id}"]`);if(w){w.innerHTML=tabHTML(id);fitT(w.parentElement);const g=w.closest(".g2.eq");if(g)eqH(g.parentElement)}};
function csv(id){const t=TB[id];if(t)csvOut(t.cols,t.rows,`peers_${t.o.name||S.tab}_${nmC(F[S.f])}_${S.m<0?"ultima":MS[S.m]||""}`)}
function csvOut(cols,rows,nome){const val=v=>v==null?"":typeof v=="number"?String(v).replace(".",","):'"'+String(v).replace(/<[^>]+>/g,"").replace(/"/g,'""')+'"';
  const hd=cols.map(c=>(c.t+(c.u?" "+c.u:"")).replace(/<[^>]+>/g,"").trim());
  const s=[hd.join(";")].concat(rows.map(r=>cols.map(c=>val(c.csv?c.csv(r[c.k],r):r[c.k])).join(";"))).join("\r\n");
  const a=document.createElement("a");a.href=URL.createObjectURL(new Blob(["\ufeff"+s],{type:"text/csv;charset=utf-8"}));a.download=nome.replace(/[^\w.\-]+/g,"_")+".csv";a.click();setTimeout(()=>URL.revokeObjectURL(a.href),2000)}
const gcTB=()=>Object.keys(TB).forEach(k=>{if(!document.getElementById(k)&&!TB[k].o.keep)delete TB[k]});
const topN=(id,cur)=>`<select class="sel" data-topn="${id}" title="Linhas">${[5,10,15,20,30,0].map(n=>`<option value="${n}" ${n==(cur||0)?"selected":""}>${n?n:"Todos"}</option>`).join("")}</select>`;
const card=(t,body,o={})=>`<div class="card"><h3>${t}${o.info?` <span class="info" title="${esc(o.info)}">ⓘ</span>`:""}<span class="tools">${o.tools||""}${o.tb?topN(o.tb,TB[o.tb].o.max):""}${o.tb?`<button class="btn sm csv" data-tb="${o.tb}" title="Exportar CSV (; e vírgula decimal)">CSV</button>`:""}</span></h3>${body}</div>`;
const secOpen=id=>(LS("sec")||{})[id]??true;
const sec=(id,num,name,take,body,rng)=>`<section class="sl${secOpen(id)?"":" closed"}" data-sec="${id}"><div class="eb"><span class="tg">${secOpen(id)?"▾":"▸"}</span>${num} · ${name}<span class="rng">${rng?"· "+rng:""}</span></div>${take?`<p class="take">${take}</p>`:""}<div class="sb">${body}</div></section>`;
const tg=(attr,cur,ops)=>ops.map(([v,t])=>`<span class="btn sm ${cur==v?"on":""}" ${attr}="${v}">${t}</span>`).join("");
const mx=(rows,k)=>Math.max(1e-9,...rows.map(r=>Math.abs(r[k]||0)));
// links que abrem a gaveta
const aL=ai=>{const a=A[ai];return `<a class="lk" data-a="${ai}" title="${esc(a.c+" · "+a.g)}">${esc(a.l)}</a>`};
const gL=g=>`<a class="lk" data-g="${esc(g)}">${esc(g)}</a>`;
const fL=f=>f?`<a class="lk" data-p="${f.i}" title="${esc(f.n)}">${esc(nmC(f))}</a>`:"—";
const flg=t=>t?`<span class="flag" title="${esc(t)}">⚠</span>`:"";
// colunas comuns
const cRef=(rows,u=S.met)=>({k:"ref",t:esc(refNome()),u:unT(u),f:v=>fV(v,u),pb:mx(rows,"ref"),tip:u=="fin"?"Nosso R$ mm (vários fundos = soma)":"Nossa % PL; vários fundos = Σ R$ / Σ PL"});
const cMed=(u=S.met)=>({k:"med",t:PE()+" média",u:unT(u),f:v=>fV(v,u),tip:"Média (zeros incluídos) entre os fundos válidos do universo"});
const cMdn=(u=S.met)=>({k:"mdn",t:"Mediana",u:unT(u),f:v=>fV(v,u),tip:"Mediana com zeros (fundo válido sem a posição conta 0)"});
const mbar=(v,n)=>`<span class="mb"><i style="width:${n?Math.min(100,v/n*100).toFixed(0):0}%"></i></span>`;
const cNh={k:"nh",t:"# com",f:(v,r)=>mbar(v,r.np)+`${v}/${r.np}`,tip:"Fundos válidos com posição / fundos válidos"};
const dvB=(v,m)=>{if(!ok(v)||Math.abs(v)<1e-9)return"";const w=Math.min(100,Math.abs(v)/(m||1)*100).toFixed(0);return `<span class="dv"><span>${v<0?`<i class="n" style="width:${w}%"></i>`:""}</span><span>${v>0?`<i class="p" style="width:${w}%"></i>`:""}</span></span>`};
const cDl=(rows,u=S.met)=>{const m=mx(rows||[],"dl");return{k:"dl",t:"Nós − "+PE(1),u:unD(u),f:v=>dvB(v,m)+fD(v),tip:"Nossa posição − média dos fundos do universo"}};
// ================= barra do topo =================
const cmpS=(a,b)=>String(a).localeCompare(String(b),"pt-BR",{numeric:true});
const MSN={set:"Setores",grp:"Grupos",tick:"Tickers"};
const MSL={set:()=>[...new Set(A.map(a=>a.s))].sort(cmpS),grp:()=>[...new Set(A.filter(a=>!S.set||S.set.has(a.s)).map(a=>a.g))].sort(cmpS),
  tick:()=>[...new Set(A.filter(a=>(!S.set||S.set.has(a.s))&&(!S.grp||S.grp.has(a.g))).map(a=>a.c))].sort(cmpS)};
function topbar(){$("#fnome").textContent=nmC(F[S.f]);$("#fmais").textContent=S.fs.size>1?`+${S.fs.size-1} no consolidado`:"";
  $("#useg").innerHTML=[["fundo","Peers do fundo"],["gerais","Peers gerais"],["mercado","Mercado"]].map(([k,t])=>`<span data-u="${k}" class="${S.u==k?"on":""}" title="${k=="fundo"?"Grupo de peers do fundo: "+(grupoDe(F[S.f])||"sem grupo — usa gerais"):k=="mercado"?"Todos os FICs/masters CVM com debêntures":"Todos os peers aprovados"}">${t}</span>`).join("");
  const pw=$("#pgseg"),pgOn=g=>S.u=="grupos"&&!!S.pg?.has(g);pw.style.display=PGK.length?"":"none";
  if(PGK.length<=3){pw.className="seg";pw.innerHTML=PGK.map(g=>`<span data-pg="${esc(g)}" class="${pgOn(g)?"on":""}">${esc(g)} (${PG[g].length})</span>`).join("")}
  else{const sl=PGK.filter(pgOn);pw.className="pop";pw.innerHTML=`<button class="tbtn${sl.length?" on":""}" id="pgbtn">${sl.length?esc(sl.length<=2?sl.join(" + "):sl.length+" grupos"):"Grupos de peers"} ▾</button><div class="pp" id="pgpp"><div class="fl">${PGK.map(g=>`<div class="fr" data-pg="${esc(g)}"><input type="checkbox" ${pgOn(g)?"checked":""}><span class="nm">${esc(g)} (${PG[g].length})</span></div>`).join("")}</div><div class="ft"><span class="mu" style="font-size:11px">1º clique deixa só o grupo; depois soma/tira (união)</span></div></div>`;
    $("#pgbtn").onclick=e=>{e.stopPropagation();const p=$("#pgpp"),on=p.classList.contains("on");fecha();if(!on)p.classList.add("on")}}
  const U=univ();$("#pbtn").textContent=`${PE()}: ${U.length-(S.pex?U.filter(f=>S.pex.has(f.i)).length:0)}/${U.length} ▾`;
  $("#nd").value=String(S.nd);$("#mes").value=String(S.m);
  $("#agseg").innerHTML=[["setor","Setor"],["grupo","Grupo"],["ativo","Papel"]].map(([k,t])=>`<span data-ag="${k}" class="${S.agr==k?"on":""}">${t}</span>`).join("");
  $("#metseg").innerHTML=[["pct","% PL"],["fin","R$ mm"]].map(([k,t])=>`<span data-met="${k}" class="${S.met==k?"on":""}" title="${k=="fin"?"R$ mm = % PL / 100 × PL do fundo; vale para exposição, setores, grupos, posicionamento e concentração":"% do PL"}">${t}</span>`).join("");
  Object.keys(MSN).forEach(k=>{const b=$("#ms_"+k);b.textContent=`${MSN[k]}: ${S[k]?S[k].size:"todos"} ▾`;b.classList.toggle("on",!!S[k])});
  const nfl=[S.set,S.grp,S.tick].filter(Boolean).length+(S.agr!="grupo")+(S.met!="pct");$("#filn").innerHTML=nfl?`<span class="fbadge" title="${nfl} diferente(s) do padrão">${nfl}</span>`:"";
  const T=[],ls=(s,n)=>s.size<=3?[...s].join(", "):s.size+" "+n;
  if(S.set)T.push(["set","Setor: "+ls(S.set,"setores")]);if(S.grp)T.push(["grp","Grupo: "+ls(S.grp,"grupos")]);if(S.tick)T.push(["tick","Ticker: "+ls(S.tick,"tickers")]);
  if(S.pex)T.push(["pex",`${PE()}: ${U.length-U.filter(f=>S.pex.has(f.i)).length} de ${U.length}`]);
  $("#tags").innerHTML=T.map(([k,t])=>`<span class="tag">${esc(t)}<b data-rm="${k}" title="Remover">×</b></span>`).join("")+(T.length?`<span class="tbtn" id="limpa">Limpar tudo</span>`:"");
  $("#tabs").innerHTML=TABS.map(([k,t])=>`<a data-tab="${k}" class="${S.tab==k?"on":""}">${t}</a>`).join("")}
function fundPop(){const q=norm($("#fq")?.value||"");
  $("#fpp .fl").innerHTML=NOS.filter(f=>!q||norm(f.n).includes(q)).map(f=>`<div class="fr ${f.i==S.f?"pri":""}"><input type="checkbox" data-fsel="${f.i}" ${S.fs.has(f.i)?"checked":""} title="Incluir no consolidado"><span class="nm" data-fpri="${f.i}" title="Fundo principal: define o grupo de peers">${esc(f.n)}</span><small class="mu">${esc(grupoDe(f)?"peers "+grupoDe(f):"")}</small></div>`).join("")}
function peerPop(){const q=norm($("#pq")?.value||""),U=univ(),dg=q.replace(/\D/g,""),V=U.filter(f=>!q||norm(f.n).includes(q)||(dg.length>3&&f.c.includes(dg))),E=D.EQ;
  $("#ppp .fl").innerHTML=V.slice(0,300).map(f=>`<div class="fr"><input type="checkbox" data-pex="${f.i}" ${!S.pex||!S.pex.has(f.i)?"checked":""}><span class="nm" data-p="${f.i}" title="Abrir o fundo · cadastro: ${esc(E?.status?.[f.c]||"sem cadastro")}">${esc(nmC(f))}</span><span class="btn sm" data-so="${f.i}" title="Deixar só este">só</span><small class="mu" title="Última carteira CVM">${esc(mBR(f.d))}</small></div>`).join("")+(V.length>300?`<p class="foot">${V.length-300} a mais: refine a busca</p>`:"")}
function msPop(k){const q=norm($("#mq_"+k)?.value||""),V=MSL[k]().filter(v=>!q||norm(v).includes(q)),sel=S[k];
  $(`#mp_${k} .fl`).innerHTML=V.slice(0,300).map(v=>`<label class="fr"><input type="checkbox" data-msv="${esc(v)}" ${!sel||sel.has(v)?"checked":""}><span class="nm">${esc(v)}</span></label>`).join("")+(V.length>300?`<p class="foot">${V.length-300} a mais: refine a busca</p>`:"")}
function poda(){if(S.grp){const g=new Set(MSL.grp());S.grp=new Set([...S.grp].filter(x=>g.has(x)));if(!S.grp.size)S.grp=null}   // grupos/tickers fora dos setores escolhidos saem
  if(S.tick){const t=new Set(MSL.tick());S.tick=new Set([...S.tick].filter(x=>t.has(x)));if(!S.tick.size)S.tick=null}}
function resetCache(){SNC.clear()}
const fecha=keep=>$$(".pp.on,#qres.on").forEach(p=>{if(!(keep instanceof Node)||!p.contains(keep))p.classList.remove("on")});   // keep: não fecha o painel que contém o botão
async function setU(u){if(u=="mercado"&&!MB){$("#main").innerHTML='<section class="sl"><p class="empty">Carregando carteiras do mercado inteiro…</p></section>';
    try{await loadMarket()}catch(e){console.error(e);$("#main").innerHTML=`<section class="sl"><p class="neg">Não foi possível carregar o mercado: ${esc(e.message)}</p></section>`;return}}
  S.u=u;if(u!="grupos")S.pg=null;S.pex=null;resetCache();go()}
function initTop(){$("#mes").innerHTML=`<option value="-1">Última de cada fundo</option>`+MS.map((m,i)=>`<option value="${i}">${mBR(m)}${CONF[i]>=20?` · ${br(CONF[i],0)}% conf.`:""}</option>`).reverse().join("");
  $("#nd").innerHTML=`<option value="mes">Fim do mês CVM</option><option value="ult">Última (${dBR(DT[ND-1])})</option><optgroup label="Data diária">${DT.map((d,i)=>`<option value="${i}">${dBR(d)}</option>`).reverse().join("")}</optgroup>`;
  $("#fpp").innerHTML=`<input type="text" id="fq" placeholder="Buscar fundo"><div class="fl"></div><div class="ft"><span class="btn sm" id="fall">Todos no consolidado</span><span class="btn sm" id="fone">Só o principal</span><span class="mu" style="margin-left:auto;font-size:11px">nome = principal</span></div>`;
  $("#ppp").innerHTML=`<input type="text" id="pq" placeholder="Buscar por nome ou CNPJ"><div class="fl"></div><div class="ft"><span class="btn sm" id="pall">Todos</span><span class="mu" style="margin-left:auto;font-size:11px">desmarcado = fora das estatísticas</span></div>`;
  const pop=(b,p,f,q)=>{$(b).onclick=e=>{e.stopPropagation();const on=$(p).classList.contains("on");fecha($(b));if(!on){$(p).classList.add("on");f();if(q)$(q).focus()}}};
  pop("#filbtn","#filpp",()=>{},null);$("#filpp").addEventListener("click",e=>{e.stopPropagation();if(!e.target.closest(".pp .pp"))$$("#filpp .pp.on").forEach(p=>{if(!p.parentElement.contains(e.target))p.classList.remove("on")})});
  $("#filrst").onclick=()=>{S.set=S.grp=S.tick=null;S.agr="grupo";S.met="pct";resetCache();go()};
  $("#fz").onclick=e=>{const b=e.target.closest("[data-fz]");if(!b)return;const n=Math.max(0,Math.min(FZ.length-1,fzI+ +b.dataset.fz));if(n==fzI)return;fzI=n;LS("fz",n);setFz();layoutFix()};
  pop("#fbtn","#fpp",fundPop,"#fq");pop("#pbtn","#ppp",peerPop,"#pq");
  $("#fq").oninput=fundPop;$("#pq").oninput=peerPop;
  Object.keys(MSN).forEach(k=>{$("#mp_"+k).innerHTML=`<input type="text" id="mq_${k}" placeholder="Filtrar ${MSN[k].toLowerCase()}"><div class="fl"></div><div class="ft"><span class="btn sm" data-msall="${k}">Todos</span><span class="mu" style="margin-left:auto;font-size:11px">1º clique deixa só o item; depois soma/tira</span></div>`;
    pop("#ms_"+k,"#mp_"+k,()=>msPop(k),"#mq_"+k);$("#mq_"+k).oninput=()=>msPop(k);
    $("#mp_"+k).onclick=e=>{e.stopPropagation();if(e.target.closest("[data-msall]")){S[k]=null;poda();resetCache();msPop(k);go()}};
    $("#mp_"+k).onchange=e=>{const c=e.target.closest("[data-msv]");if(!c)return;S[k]=clica(S[k],c.dataset.msv,MSL[k]());poda();resetCache();msPop(k);go()}});
  $("#fpp").onclick=e=>{e.stopPropagation();const p=e.target.closest("[data-fpri]"),c=e.target.closest("[data-fsel]");
    if(p){S.f=+p.dataset.fpri;S.fs=new Set([S.f]);S.pex=null;$("#fpp").classList.remove("on");resetCache();go()}
    else if(c){const i=+c.dataset.fsel;c.checked?S.fs.add(i):S.fs.delete(i);if(!S.fs.size)S.fs.add(S.f);resetCache();fundPop();go()}
    else if(e.target.id=="fall"){NOS.forEach(f=>S.fs.add(f.i));resetCache();fundPop();go()}else if(e.target.id=="fone"){S.fs=new Set([S.f]);resetCache();fundPop();go()}};
  $("#ppp").onclick=e=>{e.stopPropagation();const c=e.target.closest("[data-pex]"),so=e.target.closest("[data-so]"),op=e.target.closest("[data-p]");
    if(op){fecha();DR.list=[];openD("p",+op.dataset.p)}
    else if(c){const i=+c.dataset.pex,s=new Set(S.pex||[]);c.checked?s.delete(i):s.add(i);S.pex=s.size?s:null;resetCache();go()}
    else if(so){const i=+so.dataset.so;S.pex=new Set(univ().map(f=>f.i).filter(x=>x!=i));if(!S.pex.size)S.pex=null;resetCache();peerPop();go()}
    else if(e.target.id=="pall"){S.pex=null;resetCache();peerPop();go()}};
  $("#useg").onclick=e=>{const s=e.target.closest("[data-u]");if(s&&s.dataset.u!=S.u)setU(s.dataset.u)};
  $("#pgseg").onclick=e=>{const s=e.target.closest("[data-pg]");if(!s)return;S.pg=clica(S.u=="grupos"?S.pg:null,s.dataset.pg,PGK);setU(S.pg?"grupos":"gerais")};
  $("#nd").onchange=e=>{const v=e.target.value;S.nd=/^\d+$/.test(v)?+v:v;resetCache();go()};
  $("#agseg").onclick=e=>{const s=e.target.closest("[data-ag]");if(!s)return;S.agr=s.dataset.ag;go()};
  $("#metseg").onclick=e=>{const s=e.target.closest("[data-met]");if(!s)return;S.met=s.dataset.met;go()};
  $("#tags").onclick=e=>{const r=e.target.closest("[data-rm]");if(r){S[r.dataset.rm]=null;poda();resetCache();go()}else if(e.target.id=="limpa"){S.set=S.grp=S.tick=S.pex=null;resetCache();go()}};
  $("#mes").onchange=e=>{S.m=+e.target.value;go()};
  $("#tabs").onclick=e=>{const s=e.target.closest("[data-tab]");if(!s)return;S.tab=s.dataset.tab;go(true)};
  $("#tema").onclick=()=>{const o=["auto","light","dark"],c=LS("tema")||"auto",n=o[(o.indexOf(c)+1)%3];LS("tema",n);tema();go();if(DR.on)drawer()};
  document.addEventListener("click",()=>fecha());window.addEventListener("resize",()=>{clearTimeout(window._rz);window._rz=setTimeout(layoutFix,150)})}
function tema(){const t=LS("tema")||"auto",d=t=="dark"||(t=="auto"&&matchMedia("(prefers-color-scheme: dark)").matches);document.documentElement.dataset.theme=d?"dark":"light";$("#tema").title="Tema: "+({auto:"automático",light:"claro",dark:"escuro"}[t])}
// ================= fonte (A− / A+), tabelas que transbordam, pares com altura igual =================
const FZ=[11,11.75,12.5,13.25,14,15];let fzI=(()=>{const v=LS("fz");return Number.isInteger(v)&&v>=0&&v<FZ.length?v:2})();
function setFz(){document.documentElement.style.setProperty("--fz",FZ[fzI]+"px");$$("#fz [data-fz]").forEach(b=>b.classList.toggle("dis",fzI==(+b.dataset.fz<0?0:FZ.length-1)))}
const FMIN=10.5;   // menor fonte legível (px) ao encolher uma tabela larga
function fitT(r=document){$$(".tw",r).forEach(w=>{const t=w.querySelector("table.t");if(!t)return;t.classList.remove("s1","s2","s3","s4");if(!w.clientWidth)return;
  const b=parseFloat(getComputedStyle(t).fontSize);for(const [c,k] of [["s1",.92],["s2",.85]]){if(t.scrollWidth<=w.clientWidth+1||b*k<FMIN)break;t.classList.remove("s1","s2");t.classList.add(c)}
  for(const c of["s3","s4"]){if(t.scrollWidth<=w.clientWidth+1)break;t.classList.remove("s3");t.classList.add(c)}
  if(t.classList.contains("s3")||t.classList.contains("s4"))$$("td.l",t).forEach(d=>{if(!d.title&&d.scrollWidth>d.clientWidth+1)d.title=d.textContent.trim()})})}
function eqH(r=document){$$(".g2.eq",r).forEach(g=>{const cs=[...g.children];cs.forEach(c=>c.style.height="");if(cs.length<2||!g.offsetParent||cs.some(c=>c.offsetTop!=cs[0].offsetTop))return;   // uma coluna: altura natural
  g.style.alignItems="start";const nh=cs.map(c=>c.offsetHeight),fx=nh.filter((x,i)=>!cs[i].querySelector(".tw"));g.style.alignItems="";   // altura natural de cada caixa
  const cap=Math.max(340,Math.round(innerHeight*.62)),H=fx.length?Math.max(...fx):Math.min(Math.max(...nh),cap);cs.forEach(c=>c.style.height=H+"px")})}
function topFit(){const t=$("#top"),i=$("#top .in"),un=()=>{const k=[...i.children].filter(e=>e.offsetParent!==null);return k.length&&k[k.length-1].offsetTop>k[0].offsetTop+8};
  t.classList.remove("c1","c2");for(const c of["c1","c2"]){if(!un())break;t.classList.add(c)}}   // uma linha so: menos folga, depois esconde o titulo (fica na aba do navegador)
function layoutFix(r){topFit();fitT(r||document);eqH(r||document);if(!r&&DR.on){fitT($("#drw"))}}
// ================= busca global (sem acento, tolera erro de digitação) =================
let QI=null,QS=[],QK=0;
function qIndex(){if(QI)return QI;QI=[];A.forEach(a=>QI.push({t:"a",k:a.i,l:a.l,s:" "+[a.c,a.g,a.s,CR.issuerNames?.[a.c]].map(norm).join(" "),sub:`${a.g} · ${a.s}`}));
  GR.forEach((as,g)=>QI.push({t:"g",k:g,l:g,s:" "+norm(g+" "+GS.get(g)),sub:`Grupo · ${as.length} papel(is)`}));
  F.forEach(f=>QI.push({t:f.t=="n"?"n":"p",k:f.i,l:nmC(f),s:" "+norm(f.n+" "+f.c),sub:f.t=="n"?"Nosso fundo":f.t=="p"?"Peer · "+(pgDe(f.c).join(", ")||"—"):"Mercado"}));return QI}
const subseq=(s,w)=>{let i=0;for(const c of s){if(c==w[i])i++;if(i==w.length)return true}return false};
function qFind(q){q=norm(q);if(!q)return[];const ws=q.split(" ");
  return qIndex().map(it=>{let sc=0;for(const w of ws){const i=it.s.indexOf(w);if(i<0){if(w.length<3||!subseq(it.s,w))return null;sc+=1}else sc+=it.s[i-1]==" "?10:5}return{it,sc:sc+(it.t=="n"?3:it.t=="g"?1:0)}})
    .filter(Boolean).sort((a,b)=>b.sc-a.sc||a.it.l.localeCompare(b.it.l)).slice(0,14).map(x=>x.it)}
function qOpen(it){$("#qres").classList.remove("on");$("#q").blur();if(it.t=="a")openD("a",it.k);else if(it.t=="g")openD("g",it.k);else openD("p",it.k)}
function initBusca(){const q=$("#q"),r=$("#qres");
  const show=()=>{QS=qFind(q.value);QK=0;r.innerHTML=QS.map((it,i)=>`<div data-qi="${i}" class="${i==QK?"sel":""}"><span>${esc(it.l)}</span><small>${esc(it.sub)}</small></div>`).join("")||(q.value?'<div><small>Nada encontrado</small></div>':"");r.classList.toggle("on",!!q.value)};
  q.oninput=show;q.onclick=e=>e.stopPropagation();
  q.onkeydown=e=>{if(e.key=="ArrowDown"||e.key=="ArrowUp"){e.preventDefault();QK=Math.max(0,Math.min(QS.length-1,QK+(e.key=="ArrowDown"?1:-1)));$$("#qres [data-qi]").forEach((d,i)=>d.classList.toggle("sel",i==QK))}
    else if(e.key=="Enter"&&QS[QK])qOpen(QS[QK]);else if(e.key=="Escape"){q.value="";r.classList.remove("on");q.blur()}};
  r.onclick=e=>{e.stopPropagation();const d=e.target.closest("[data-qi]");if(d)qOpen(QS[+d.dataset.qi])}}
// ================= roteamento =================
function hashSet(){const h=new URLSearchParams({t:S.tab,f:F[S.f]?.n||"",u:S.u,m:S.m<0?"ult":MS[S.m]||""});if(DR.on)h.set(DR.type,DR.type=="g"?DR.key:String(DR.type=="a"?A[DR.key]?.c:F[DR.key]?.c||F[DR.key]?.n));history.replaceState(null,"","#"+h.toString())}
function hashGet(){const h=new URLSearchParams(location.hash.slice(1)),f=NOS.find(x=>x.n==h.get("f"));if(f){S.f=f.i;S.fs=new Set([f.i])}
  if(["fundo","gerais"].includes(h.get("u")))S.u=h.get("u");const m=h.get("m")=="ult"?-1:MS.indexOf(h.get("m"));if(m>=0||h.get("m")=="ult")S.m=m;if(TABS.some(t=>t[0]==h.get("t")))S.tab=h.get("t");
  const a=h.get("a"),g=h.get("g"),p=h.get("p");return a&&AC.has(a)?["a",AC.get(a).i]:g&&GR.has(g)?["g",g]:p?["p",F.find(x=>x.c==p||x.n==p)?.i]:null}
function go(top){topbar();const m=$("#main");purge(m);CH=[];const y=window.scrollY;
  const fn={geral:tabGeral,pos:tabPos,conc:tabConc,des:tabDes,cred:tabCred,dados:tabDados}[S.tab];
  try{m.innerHTML=fn()}catch(err){console.error(err);m.innerHTML=`<section class="sl"><p class="neg">Erro ao montar a aba: ${esc(err.message)}</p></section>`}
  $("#ctxt").innerHTML=S.tab=="des"&&EQW?`${esc(UN())} · cota diária <b>${dBR(EQW[0])}–${dBR(EQW[1])}</b> · gerado ${esc(D.gerado||"—")}`:
    `Nossos: diário <b>${dBR(DT[0])}–${dBR(DT[ND-1])}</b> · ${esc(UN())}: CVM <b>${mBR(MS[0])}–${mBR(MS[NM-1])}</b> · Mercado ANBIMA <b>${dBR(D.dmkt)}</b> · gerado ${esc(D.gerado||"—")}`+
    (S.u=="mercado"?`<span>Universo: FICs do cadastro CVM e masters FIF não-FIC investidos por FICs, conforme as cotas do mês. Classificação pelo cadastro atual; não certifica o cadastro histórico.</span>`:"");
  arm();gcTB();layoutFix(m);hashSet();window.scrollTo(0,top?0:y)}
// ================= 1 · VISÃO GERAL =================
const KP=()=>{const fin=S.met=="fin";return[["Debêntures",fin?"fin":"tot",fin?v=>br(v,2):v=>pc(v),fin?"R$ mm":"% PL",fin?"Σ R$ mm em debêntures (% PL × PL); vários fundos nossos = soma.":"Σ % PL em debêntures (look-through)."],
  ["Grupos","ng",v=>br(v,0),"nº","Grupos econômicos identificados (sem 'não identificado')."],
  ["Top 5 grupos","t5",v=>pc(v,1),"% book","Fatia dos 5 maiores grupos no book de debêntures identificado."],["Maior grupo","top1p",v=>pc(v,1),"% book","Fatia do maior grupo no book de debêntures identificado."],
  ["HHI grupos","hhi",v=>br(v,0),"0–10.000","Σ fatia² × 10.000 por grupo; 10.000 = um só grupo."],
  ["Spread pond.","sp",v=>ok(v)?br(v,2):"—","CDI+ % a.a.","Ponderado por % PL; só papéis com spread de mercado (sem taxa de emissão, salvo 'incluir aproximados'). Snapshot da data base ANBIMA."],
  ["Duration pond.","du",v=>br(v,2),"anos","Macaulay ANBIMA (DU/252), ponderada por % PL; prazo até o vencimento não entra (salvo 'incluir aproximados')."],
  ["DL/EBITDA pond.","lev",xx,"emissor","DL/EBITDA do emissor (CVM DFP/ITR) ponderado por % PL; só emissores com indicador."],["Estressados","st",v=>pc(v),"% PL","Σ % PL dos ativos monitorados (lista editável em Crédito e monitorados)."]]};
// régua: faixa P25–P75 (forte), mín–máx (fraca, cortada em 1,5×IQR para um extremo não achatar a faixa: ‹ › indicam corte), traço = mediana, ponto = nós
function regua(arr,v,f){if(!arr.length)return"";const q1=qs(arr,.25),q3=qs(arr,.75),md=qs(arr,.5),mn=arr[0],mx_=arr.at(-1),iq=q3-q1;
  let lo=iq>0?Math.max(mn,q1-1.5*iq):mn,hi=iq>0?Math.min(mx_,q3+1.5*iq):mx_;if(ok(v)){lo=Math.min(lo,v);hi=Math.max(hi,v)}
  if(!(hi-lo>1e-12)){const p=Math.max(Math.abs(hi)*.1,1e-6);lo-=p;hi+=p}const pd=(hi-lo)*.04;lo-=pd;hi+=pd;
  const X=x=>Math.max(0,Math.min(100,(x-lo)/(hi-lo)*100)).toFixed(1),bar=(a,b,c)=>`<i class="${c}" style="left:${X(a)}%;width:${Math.max(.8,X(b)-X(a)).toFixed(1)}%"></i>`;
  const tt=`${PE()} (n=${arr.length}): mín ${f(mn)} · P25 ${f(q1)} · mediana ${f(md)} · P75 ${f(q3)} · máx ${f(mx_)}`+(ok(v)?` · ${refNome()}: ${f(v)}`:"");
  return `<div class="kr" title="${esc(tt)}"><i class="ax"></i>${bar(mn,mx_,"mm")}${bar(q1,q3,"iq")}<i class="md" style="left:${X(md)}%"></i>${ok(v)?`<i class="us" style="left:${X(v)}%"></i>`:""}${mn<lo?'<span class="cl" style="left:-2px">‹</span>':""}${mx_>hi?'<span class="cl" style="right:-2px">›</span>':""}</div>`}
function kpis(pr,pp){return `<div class="kpis">${KP().map(([l,k,f,u,info],i)=>{const v=pr?.[k],arr=pp.map(x=>x[k]).filter(ok).sort((a,b)=>a-b),md=qs(arr,.5),pct=ok(v)&&arr.length?Math.round(arr.filter(x=>x<v).length/arr.length*100):null;
  return `<div class="kpi${i==0?" p":""}" title="${esc(info+(k=="top1p"&&pr?.top1?" Nosso: "+pr.top1+".":"")+" Régua: faixa = P25–P75 dos "+PE(1)+", linha fina = mín–máx, traço = mediana, ponto laranja = nós.")}"><div class="l">${l} <i>${u}</i></div><div class="v">${f(v)}</div>${regua(arr,v,f)}<div class="s">med. <b>${f(md)}</b>${pct!=null?` · acima de <b>${pct}%</b>`:""}</div></div>`}).join("")}</div>`}
const vazio=(id,t)=>sec(id,"01",t,"",`<p class="empty">Sem carteiras para a seleção: troque o mês CVM, o universo, “Nossos em” ou os filtros.</p>`);
const finL=(L,pl)=>sum(L,y=>y[1])/100*(pl||0)/1e6;   // R$ mm de um book em % PL
const drillL=k=>`<a class="lk" data-drill="${esc(k)}" title="Abrir os grupos do setor">${esc(k)}</a>`;
function tabGeral(){const s=snap(S.m),rng=baseTxt(s);if(!s.ref&&!s.val.length)return vazio("g-perfil","Perfil");
  const fin=S.met=="fin",ek=fin?"fin":"tot",pr=s.ref?perfil(s.ref.L):null,pp=s.val.map(x=>Object.assign(perfil(x.h.L),{fin:finL(x.h.L,x.h.pl)}));if(pr)pr.fin=sum(s.per,x=>finL(x.h.L,x.h.pl));
  const med=k=>qs(pp.map(x=>x[k]).filter(ok).sort((a,b)=>a-b),.5),fe=v=>fin?"R$ "+br(v,2)+" mm":pc(v)+" do PL";
  const pct=pr?Math.round(pp.filter(x=>x[ek]<pr[ek]).length/Math.max(1,pp.length)*100):null;
  const take=pr?`${esc(refNome())} tem <b>${fe(pr[ek])}</b> em debêntures${fOn()?" (no filtro)":""}; mediana dos ${PE(1)} <b>${fe(med(ek))}</b> (acima de <b>${pct}%</b> deles). Spread pond. <b>CDI+ ${br(pr.sp,2)}</b> contra <b>${br(med("sp"),2)}</b>; maior grupo <b>${esc(pr.top1||"—")}</b> (${pc(pr.top1p,1)} do book).`:"";
  const tools=`<label class="mu"><input type="checkbox" data-apx ${S.apx?"checked":""}> incluir aproximados</label>`;
  const s1=sec("g-perfil","01","Perfil da carteira",take,kpis(pr,pp)+`<div class="ctl">${tools}${pr&&pr.ni>0?`<span>· não identificado (confidencial / sem classificação / sem código): <b>${pc(pr.ni)}</b> do PL, fora de grupos e HHI</span>`:""}</div>`,rng);
  // setores: barras nós x média com faixa P25–P75, ordenado por |diferença|
  const se=linhas(s,"setor").filter(r=>r.k!="Confidencial").sort((a,b)=>Math.abs(b.dl||0)-Math.abs(a.dl||0));
  const top=se.slice(0,15).reverse(),pe=PE(),un=fin?"R$ mm":"% PL";
  // dot plot: faixa cinza P25–P75, linha fina mín–máx, traço = média dos peers, ponto laranja = nós; eixo x robusto (um máximo extremo não achata o resto)
  const core=top.flatMap(r=>[r.ref,r.p25,r.p75,r.med]).filter(ok),cHi=core.length?Math.max(...core):0,cLo=core.length?Math.min(0,...core):0,aHi=Math.max(cHi,...top.map(r=>r.max).filter(ok)),xcut=cHi>0&&aHi>cHi*1.6;
  const gse=el=>{const Y=top.map(r=>r.k),cd=top.map(r=>"s"+r.k),seg=(a,b)=>top.flatMap(r=>[a(r),b(r),null]),yy=top.flatMap(r=>[r.k,r.k,null]),pv=v=>fV(v);
    const ht=top.map(r=>`<b>${esc(r.k)}</b><br>${esc(refNome())}: <b>${pv(r.ref)}</b><br>${pe} média: ${pv(r.med)} · mediana ${pv(r.mdn)}<br>P25–P75: ${pv(r.p25)} a ${pv(r.p75)} · mín–máx: ${pv(r.mn)} a ${pv(r.max)}<br>Nós − ${PE(1)}: <b>${ok(r.dl)?sg(r.dl,2):"—"}</b> ${fin?"R$ mm":"p.p."} · ${r.nh}/${r.np} com`);
    plot(el,[{type:"scatter",mode:"lines",name:pe+" mín–máx",x:seg(r=>r.mn,r=>r.max),y:yy,line:{width:1.5,color:css("--peer")},opacity:.6,hoverinfo:"skip"},
      {type:"scatter",mode:"lines",name:pe+" P25–P75",x:seg(r=>r.p25,r=>r.p75),y:yy,line:{width:9,color:css("--peer")},opacity:.55,hoverinfo:"skip"},
      {type:"scatter",mode:"markers",name:pe+" média",x:top.map(r=>r.med),y:Y,customdata:cd,text:ht,marker:{symbol:"line-ns-open",size:17,color:css("--navy"),line:{width:2.5,color:css("--navy")}},hovertemplate:"%{text}<extra></extra>"},
      {type:"scatter",mode:"markers",name:refNome(),x:top.map(r=>r.ref),y:Y,customdata:cd,text:ht,marker:{size:11,color:css("--lar"),line:{width:1.5,color:css("--card")}},hovertemplate:"%{text}<extra></extra>"}],
      {hovermode:"closest",margin:{l:130,t:30},legend:{y:1,yanchor:"bottom",x:0},xaxis:{title:{text:un+(xcut?" · mín–máx cortado à direita: valor no hover":"")},showgrid:true,gridcolor:css("--line"),zeroline:true,zerolinecolor:css("--line"),...(xcut?{range:[cLo-(cHi-cLo)*.03,cHi*1.15]}:{})},
       yaxis:{automargin:true,type:"category",categoryorder:"array",categoryarray:Y,showgrid:true,gridcolor:css("--line")},_click:c=>drill(String(c).slice(1))})};
  const tS=tabela([{k:"nome",t:"Setor",l:1,f:v=>drillL(v)},cRef(se),cMed(),{k:"p25",t:"P25",u:unT(),f:v=>fV(v)},{k:"p75",t:"P75",u:unT(),f:v=>fV(v)},cNh,cDl(se)],se,{name:"setores",max:15});
  const bs=se[0];const take2=bs&&ok(bs.dl)?`Maior diferença: <b>${esc(bs.k)}</b>, ${fD(bs.dl)} ${fin?"R$ mm":"p.p."} (${fV(bs.ref)} contra ${fV(bs.med)} dos ${PE(1)}).`:"";
  const s2=sec("g-setor","02","Sobre e sub por setor",take2,`<div class="g2 eq">${card("Nós × "+PE(1)+" por setor",chart(gse,Math.max(300,top.length*30+70)),{info:"Faixa cinza = P25–P75 dos "+PE(1)+"; linha fina = mín–máx; traço = média dos "+PE(1)+" (zeros incluídos); ponto laranja = nós. Ordenado por |nós − "+PE(1)+"| (maior em cima). Passe o mouse para os números; clique para abrir os grupos do setor."})}${card("Setores",tS.html,{tb:tS.id,info:"Clique no setor para abrir os grupos dele em Posicionamento (filtro de setor)."})}</div>`,rng);
  // grupos
  const gr=linhas(s,"grupo").filter(r=>!r.ni);
  const cG=rows=>[{k:"nome",t:"Grupo",l:1,f:v=>gL(v)},{k:"se",t:"Setor",l:1},cRef(rows),cMed(),cNh,cDl(gr),{k:"lev",t:"DL/EBITDA",u:"(x)",f:xx},{k:"al",t:"Régua",l:1,f:v=>flg(v),tip:"Alerta da régua do setor (avalia_emissor)"}];
  const ow=gr.filter(r=>r.dl>1e-9).sort((a,b)=>b.dl-a.dl),uw=gr.filter(r=>r.ref>1e-9&&r.dl<-1e-9).sort((a,b)=>a.dl-b.dl),gap=gr.filter(r=>!(r.ref>1e-9)&&r.nh>0).sort((a,b)=>b.nh-a.nh||b.med-a.med);
  const t1=tabela(cG(ow),ow,{name:"grupos_acima",max:15}),t2=tabela(cG(uw),uw,{name:"grupos_abaixo",max:15}),t3=tabela(cG(gap).filter(c=>c.k!="ref"&&c.k!="dl"),gap,{name:"grupos_peers_tem",max:15});
  const take3=ow[0]?`Maior sobrealocação: <b>${esc(ow[0].k)}</b> ${fD(ow[0].dl)}; ${uw[0]?`maior sub: <b>${esc(uw[0].k)}</b> ${fD(uw[0].dl)}; `:""}<b>${gap.length}</b> grupos que ${PE(1)} têm e nós não.`:"";
  const s3=sec("g-grupos","03","Sobre e sub por grupo",take3,`<div class="g2 eq">${card("Onde estamos acima",t1.html,{tb:t1.id})}${card("Onde estamos abaixo",t2.html,{tb:t2.id})}</div>${card(PE()+" têm, nós não",t3.html,{tb:t3.id,info:"Ordenado por quantos fundos têm o grupo. Clique no grupo para o detalhe."})}`,rng);
  return s1+s2+s3}
function drill(k){S.set=new Set([k]);poda();S.agr="grupo";S.modo="todos";S.tab="pos";resetCache();go(true)}   // setor -> grupos do setor
// ================= 2 · POSICIONAMENTO =================
const MODOS=[["todos","Tudo"],["gap","Peers têm, nós não"],["sonos","Só nós temos"],["acima","Acima"],["abaixo","Abaixo"]];
function filtraModo(rows){const m=S.modo,mp=S.minP;return rows.filter(r=>{if(m=="gap")return !(r.ref>1e-9)&&r.nh>=Math.max(1,mp);if(m=="sonos")return r.ref>1e-9&&r.nh==0;
  if(r.nh<mp&&!(r.ref>1e-9))return false;if(m=="acima")return r.dl>1e-9;if(m=="abaixo")return r.dl<-1e-9;return true})}
function fluxo(m){if(m<1)return null;const a=snap(m-1),b=snap(m),A0=new Map(a.val.map(x=>[x.f.i,aggOf(x.h.L,KF.ativo)])),both=b.val.filter(x=>A0.has(x.f.i)),R=new Map();
  both.forEach(x=>{const P0=A0.get(x.f.i),P1=aggOf(x.h.L,KF.ativo),ks=new Set([...P0.keys(),...P1.keys()]);ks.forEach(k=>{const p0=P0.get(k)||0,p1=P1.get(k)||0,o=R.get(k)||R.set(k,{ai:k,ent:0,sai:0,d:0,f0:0,f1:0}).get(k);
    if(p1>1e-9&&!(p0>1e-9))o.ent++;if(p0>1e-9&&!(p1>1e-9))o.sai++;o.d+=p1-p0;o.f1+=p1/100*(x.h.pl||0)/1e6})});
  const n=both.length;return{n,m0:m-1,rows:[...R.values()].map(o=>({...o,nome:A[o.ai].l,g:A[o.ai].g,d:n?o.d/n:null,liq:o.ent-o.sai}))}}
const MKH=new Map();
function mkHold(m){if(!MB)return null;if(MKH.has(m))return MKH.get(m);const H=new Map();MER.forEach(f=>{if(f.r=="MASTER")return;const h=hU(f.i,m);if(!h||h.inv)return;   // só FICs: o master já está no look-through deles
  aggOf(h.L,KF.ativo).forEach((p,ai)=>{if(!(p>1e-9))return;const o=H.get(ai)||H.set(ai,{n:0,fin:0}).get(ai);o.n++;o.fin+=p/100*(h.pl||0)/1e6})});MKH.set(m,H);return H}
const fSp=(v,r)=>ok(v)?`<span title="fonte: ${esc(A[r.ai]?.src||"—")}">${br(v,2)}</span>`+(/emissão/.test(r.fl||"")?' <span class="warn" title="aproximado: '+esc(r.fl)+'">≈</span>':""):"—";
const fDu=(v,r)=>ok(v)?br(v,2)+(/dur=prazo/.test(r.fl||"")?' <span class="warn" title="prazo até o vencimento, não duration">≈</span>':""):"—";
function tabPos(){const s=snap(S.m),rng=baseTxt(s),kn=S.agr;if(!s.ref&&!s.val.length)return vazio("p-tab","Posicionamento");
  const prev=S.m>0?snap(S.m-1):null,pn=prev&&prev.val.length?new Map(linhas(prev,kn).map(r=>[r.k,r.nh])):null;
  let rows=filtraModo(linhas(s,kn)).map(r=>({...r,dnh:pn?r.nh-(pn.get(r.k)||0):null}));
  if(S.fs.size>1){const fin=S.met=="fin",AG=s.per.map(x=>[x.f.i,aggOf(fin?x.h.L.map(([ai,p])=>[ai,p/100*(x.h.pl||0)/1e6]):x.h.L,KF[kn])]);rows.forEach(r=>AG.forEach(([fi,G])=>r["n"+fi]=G.get(r.k)||0))}
  rows.sort(S.modo=="gap"?(a,b)=>b.nh-a.nh||b.med-a.med:(a,b)=>Math.abs(b.dl||0)-Math.abs(a.dl||0));
  const cols=[{k:"nome",t:{setor:"Setor",grupo:"Grupo",ativo:"Papel"}[kn],l:1,f:(v,r)=>kn=="ativo"?aL(r.ai)+(r.ni?' <span class="mu">(n/i)</span>':""):kn=="grupo"?gL(v):drillL(v)}];
  if(kn=="ativo")cols.push({k:"g",t:"Grupo",l:1,f:v=>gL(v)},{k:"s",t:"Setor",l:1},{k:"ix",t:"Index.",l:1},{k:"tx",t:"Taxa indicativa",l:1,tip:"No indexador do papel (ANBIMA)"},
    {k:"sp",t:"Spread",u:"(CDI+ % a.a.)",f:fSp,tip:"Fonte no hover (ANBIMA | ANBIMA+fluxo | view | taxa de emissão); ≈ = aproximado"},
    {k:"du",t:"Duration",u:"(anos)",f:fDu},{k:"par",t:"% PU par",f:v=>br(v,2)},{k:"v",t:"Venc.",f:dBR});
  if(kn=="grupo")cols.push({k:"se",t:"Setor",l:1});
  cols.push(cRef(rows));if(S.fs.size>1)s.per.forEach(x=>cols.push({k:"n"+x.f.i,t:esc(nmC(x.f)),u:unT(),f:v=>fV(v)}));
  cols.push(cMed(),cMdn(),{k:"p75",t:"P75",u:unT(),f:v=>fV(v)},{k:"max",t:"Máx",u:unT(),f:v=>fV(v)},{k:"mxn",t:"Maior "+PE(1).replace(/s$/,""),l:1,f:(v,r)=>fL(r.mxf)},cNh,cDl(rows),
    {k:"dnh",t:"Δ # com",f:v=>ok(v)?sg(v,0):"—",tip:prev?`Variação do nº de fundos com posição vs ${mBR(MS[S.m-1])}`:"sem mês anterior"});
  if(kn=="ativo")cols.push({k:"fl",t:"Avisos",l:1,f:v=>v?`<span class="warn" title="${esc(v)}">${esc(v)}</span>`:""});
  const tb=tabela(cols,rows,{name:"posicionamento_"+kn,max:S.n.pos??30});
  const ab=rows.filter(r=>r.dl>1e-9).length,be=rows.filter(r=>r.dl<-1e-9).length;
  const take=`<b>${rows.length}</b> ${({setor:"setores",grupo:"grupos",ativo:"papéis"})[kn]} na seleção: <b>${ab}</b> acima e <b>${be}</b> abaixo da média dos ${PE(1)}.`;
  const tools=`<span class="ctl" style="margin:0">${tg("data-modo",S.modo,MODOS.map(([k,t])=>[k,t.replace("Peers",PE())]))} mín. com <input class="sel" type="number" id="minp" min="0" value="${S.minP}" style="width:52px"></span>`;
  const s1=sec("p-tab","01","Nós × "+PE(1),take,card("Posicionamento por "+({setor:"setor",grupo:"grupo",ativo:"papel"})[kn],tb.html,{tb:tb.id,tools,info:"Clique desce: setor → grupos do setor → detalhe do grupo → papel. Spread, duration e taxa são snapshot da data base ANBIMA ("+dBR(D.dmkt||D.base)+"), também para meses CVM antigos. Clique no cabeçalho para ordenar."}),rng);
  // fluxo dos peers (presença) no mês
  const fx=fluxo(S.m);let s2="";
  if(fx){const cF=[{k:"nome",t:"Papel",l:1,f:(v,r)=>aL(r.ai)},{k:"g",t:"Grupo",l:1,f:v=>gL(v)},{k:"ent",t:"Entraram",u:"(#)"},{k:"sai",t:"Saíram",u:"(#)"},{k:"liq",t:"Líquido",u:"(#)",f:v=>sg(v,0)},{k:"d",t:"Δ média",u:"(p.p. PL)",f:v=>sg(v,2),tip:"Inclui marcação e amortização; não é fluxo por quantidade"},{k:"f1",t:"Σ "+PE(1),u:"(R$ mm)",f:v=>br(v,2)}];
    const cp=fx.rows.filter(r=>r.ent>0).sort((a,b)=>b.ent-a.ent||b.d-a.d),vd=fx.rows.filter(r=>r.sai>0).sort((a,b)=>b.sai-a.sai||a.d-b.d);
    const t1=tabela(cF,cp,{name:"entradas",max:15}),t2=tabela(cF,vd,{name:"saidas",max:15});
    const tk=(cp[0]?`Mais entradas: <b>${esc(cp[0].nome)}</b> (${cp[0].ent} ${PE(1)})`:`Sem entradas de ${PE(1)} em ${mBR(MS[S.m])}`)+(vd[0]?`; mais saídas: <b>${esc(vd[0].nome)}</b> (${vd[0].sai}), <b>${sum(vd,r=>r.sai)}</b> saídas no total.`:".");
    s2=sec("p-fluxo","02","Entradas e saídas dos "+PE(1),tk,`<div class="g2 eq">${card("Onde "+PE(1)+" entraram",t1.html,{tb:t1.id})}${card("De onde "+PE(1)+" saíram",t2.html,{tb:t2.id})}</div><p class="foot">${fx.n} fundos válidos em ${mBR(MS[fx.m0])} e ${mBR(MS[S.m])}. Entrou/saiu = posição passou de zero para positiva (ou o contrário). R$ por quantidade (QT_POS_FINAL × PU) ainda não está no arquivo.</p>`,rng)}
  // só nós temos
  const H=mkHold(S.m),so=linhas(s,"ativo","pct").filter(r=>r.ref>1e-9&&r.nh<=2&&!r.ni).map(r=>({...r,mn:H?H.get(r.ai)?.n??0:null,mf:H?H.get(r.ai)?.fin??0:null})).sort((a,b)=>b.ref-a.ref);
  const tSo=tabela([{k:"nome",t:"Papel",l:1,f:(v,r)=>aL(r.ai)},{k:"g",t:"Grupo",l:1,f:v=>gL(v)},cRef(so,"pct"),cNh,{k:"mn",t:"Mercado: # FICs",f:v=>ok(v)?br(v,0):"—"},{k:"mf",t:"Mercado",u:"(R$ mm)",f:v=>br(v,2)}],so,{name:"so_nos",max:15});
  const s3=sec("p-so","03","Só nós temos",so.length?`<b>${so.length}</b> papéis em que no máximo 2 ${PE(1)} nos acompanham; somam <b>${pc(sum(so,r=>r.ref))}</b> do PL.`:"",
    card("Papéis com poucos detentores",tSo.html,{tb:tSo.id,tools:H?"":`<button class="btn sm" data-loadm>Contar no mercado inteiro</button>`,info:"Papéis com ≤ 2 detentores no universo. Coluna Mercado = FICs do mercado inteiro com o papel (look-through; masters não somam de novo)."}),rng);
  // scatter spread × duration
  const sp=linhas(s,"ativo","pct").filter(r=>(r.ref>1e-9||r.nh>0)&&ok(spU(A[r.ai]))&&ok(duU(A[r.ai]))),lab=new Set(sp.slice().sort((a,b)=>Math.abs(b.dl||0)-Math.abs(a.dl||0)).slice(0,5).map(r=>r.ai));
  const sv=sp.map(r=>spU(A[r.ai])),cap=sv.some(v=>v>10)?Math.max(...sv.filter(v=>v<=10),1)*1.1:null,nfx=cap?sv.filter(v=>v>cap).length:0;   // spread > 10% (aviso) não achata o eixo: vai ao topo como ▲
  const gsc=el=>{const tr=[[0,PE()+" (não temos)","--peer"],[1,"Nós temos","--lar"]].map(([o,n,c])=>{const R=sp.filter(r=>(r.ref>1e-9)==!!o);return{type:"scatter",mode:"markers+text",name:n,x:R.map(r=>duU(A[r.ai])),y:R.map(r=>cap?Math.min(spU(A[r.ai]),cap):spU(A[r.ai])),customdata:R.map(r=>"a"+r.ai),
      text:R.map(r=>lab.has(r.ai)?A[r.ai].c:""),textposition:"top center",textfont:{size:9.5,color:css("--mu")},
      hovertext:R.map(r=>`${A[r.ai].l} · ${A[r.ai].g}<br>nós ${br(r.ref,2)}% · ${PE(1)} ${br(r.med,2)}% · ${r.nh} com<br>CDI+ ${br(spU(A[r.ai]),2)}%`),hovertemplate:"%{hovertext} · %{x:.2f} anos<extra></extra>",
      marker:{size:R.map(r=>7+Math.sqrt(Math.max(r.med||0,0))*8),color:css(c),opacity:.8,symbol:R.map(r=>cap&&spU(A[r.ai])>cap?"triangle-up":"circle"),line:{width:.5,color:css("--card")}}}});
    plot(el,tr,{hovermode:"closest",xaxis:{title:{text:"Duration (anos)"},showgrid:true,gridcolor:css("--line")},yaxis:{title:{text:"Spread (CDI+ % a.a.)"}},_click:c=>openD("a",+String(c).slice(1))})};
  const s4=sec("p-sc","04","Spread × duration",nfx?`<b>${nfx}</b> ${nfx==1?"papel":"papéis"} com spread acima de ${br(cap,1)}% no topo do gráfico (▲); valor real no hover.`:"",card("Papéis do universo",chart(gsc,380),{info:"Laranja = temos; tamanho = média dos "+PE(1)+" (% PL); rótulo nos 5 maiores |nós − "+PE(1)+"|. Clique no ponto para o detalhe. Sem papéis aproximados (salvo 'incluir aproximados')."}),rng);
  return s1+s2+s3+s4}
// ================= 3 · CONCENTRAÇÃO E EVOLUÇÃO =================
const RAP=[["1M",21],["3M",63],["6M",126],["1A",252],["Tudo",1e9]];
const evW=()=>{const b=Math.max(0,Math.min(S.ev[1],ND-1));return[Math.max(0,Math.min(S.ev[0],b)),b]};
function tabConc(){const s=snap(S.m),rng=baseTxt(s);if(!s.ref&&!s.val.length)return vazio("c-fundos","Concentração");
  const fin=S.met=="fin",lin=(f,h,t)=>{const p=perfil(h.L);return{f,n:nmC(f),t,...p,pl:h.pl,vv:fin?finL(h.L,h.pl):p.tot}};
  const rows=s.per.map(x=>lin(x.f,x.h,"Nosso")).concat(s.val.map(x=>lin(x.f,x.h,PE().replace(/s$/,""))),s.inv.map(x=>({f:x.f,n:nmC(x.f),t:PE().replace(/s$/,""),q:x.h.inv.reason||"quarentena"}))).sort((a,b)=>(b.hhi??-1)-(a.hhi??-1));
  const tb=tabela([{k:"n",t:"Fundo",l:1,f:(v,r)=>fL(r.f)},{k:"t",t:"Tipo",l:1},{k:"vv",t:"Debêntures",u:unT(),f:v=>fV(v)},{k:"na",t:"# papéis"},{k:"ng",t:"# grupos"},{k:"top1",t:"Maior grupo",l:1,f:v=>v?gL(v):"—"},
    {k:"top1p",t:"Maior",u:"(% book)",f:v=>pc(v,1)},{k:"t5",t:"Top 5",u:"(% book)",f:v=>pc(v,1)},{k:"hhi",t:"HHI",f:v=>br(v,0)},{k:"sp",t:"Spread",u:"(CDI+ % a.a.)",f:v=>br(v,2)},{k:"du",t:"Duration",u:"(anos)",f:v=>br(v,2)},
    {k:"lev",t:"DL/EBITDA",u:"(x)",f:xx},{k:"st",t:"Estressados",u:"(% PL)",f:v=>pc(v)},{k:"q",t:"Situação",l:1,f:v=>v?`<span class="warn" title="${esc(v)}">quarentena</span>`:"válido"}],rows,{name:"concentracao",max:S.n.conc??20,rc:r=>r.t=="Nosso"?"ours":r.q?"mut":""});
  const pr=s.ref?perfil(s.ref.L):null,ph=rows.filter(r=>r.t!="Nosso"&&ok(r.hhi)).map(r=>r.hhi).sort((a,b)=>a-b);
  const take=pr&&ok(pr.hhi)?`HHI de ${esc(refNome())}: <b>${br(pr.hhi,0)}</b>, mediana dos ${PE(1)} <b>${br(qs(ph,.5),0)}</b>; maior grupo <b>${esc(pr.top1)}</b> com ${pc(pr.top1p,1)} do book.`:"";
  const vr=rows.filter(r=>ok(r.t5));
  const gcs=el=>plot(el,[0,1].map(o=>{const R=vr.filter(r=>(r.t=="Nosso")==!!o);return{type:"scatter",mode:"markers+text",name:o?"Nossos":PE(),x:R.map(r=>r.ng),y:R.map(r=>r.t5),customdata:R.map(r=>"p"+r.f.i),text:R.map(r=>o?r.n:""),textposition:"top center",textfont:{size:9.5,color:css("--lar")},
      hovertext:R.map(r=>r.n),hovertemplate:"%{hovertext}<br>%{x} grupos · top 5 %{y:.1f}%<extra></extra>",marker:{size:10,color:css(o?"--lar":"--peer"),opacity:.85}}}),
    {hovermode:"closest",xaxis:{title:{text:"# grupos"},showgrid:true,gridcolor:css("--line")},yaxis:{title:{text:"Top 5 grupos (% book)"}},_click:c=>openD("p",+String(c).slice(1))});
  // maiores grupos: fatia do book (média só entre fundos com book > 0)
  const sh=new Map(),bk=L=>{const G=new Map();let T=0;L.forEach(([ai,p])=>{const a=A[ai];if(a.ni||!(p>0))return;G.set(a.g,(G.get(a.g)||0)+p);T+=p});return{G,T}};
  const R=s.ref?bk(s.ref.L):{G:new Map(),T:0},PB=s.val.map(x=>bk(x.h.L)).filter(x=>x.T>0);
  R.G.forEach((v,g)=>sh.set(g,{r:v/R.T*100,p:0}));PB.forEach(x=>x.G.forEach((v,g)=>{const o=sh.get(g)||sh.set(g,{r:0,p:0}).get(g);o.p+=v/x.T*100/PB.length}));
  const tg_=[...sh].map(([g,o])=>({g,...o})).sort((a,b)=>Math.max(b.r,b.p)-Math.max(a.r,a.p)).slice(0,15).reverse();
  const gtg=el=>plot(el,[{type:"bar",orientation:"h",name:PE()+" média",y:tg_.map(t=>t.g),x:tg_.map(t=>t.p),customdata:tg_.map(t=>"g"+t.g),marker:{color:css("--peer")},hovertemplate:"%{y}: %{x:.1f}% do book<extra></extra>"},
    {type:"bar",orientation:"h",name:refNome(),y:tg_.map(t=>t.g),x:tg_.map(t=>t.r),customdata:tg_.map(t=>"g"+t.g),marker:{color:css("--lar")},hovertemplate:"%{y}: %{x:.1f}% do book<extra></extra>"}],
    {barmode:"group",hovermode:"closest",margin:{l:150},xaxis:{title:{text:"% do book de debêntures"},showgrid:true,gridcolor:css("--line")},legend:{traceorder:"reversed"},_click:c=>openD("g",String(c).slice(1))});
  const s1=sec("c-fundos","01","Concentração por fundo",take,`<div class="g2">${card("Maiores grupos",chart(gtg,Math.max(320,tg_.length*28+70)),{info:"% do book identificado; média dos "+PE(1)+" com book > 0."+(fOn()?" Sobre o universo filtrado.":"")})}${card("Nº de grupos × top 5",chart(gcs,Math.max(320,tg_.length*28+70)),{info:"Laranja = nossos. Clique num ponto para abrir o fundo."})}</div>${card("Concentração",tb.html,{tb:tb.id,info:"HHI, maior grupo e top 5 sem 'não identificado'"+(fOn()?", sobre o universo filtrado (setores/grupos/tickers)":"")+". Quarentena aparece, mas nunca conta zero."})}`,rng);
  // evolução na janela escolhida
  const [i0,i1]=evW(),kn=S.agr,nmK=k=>kn=="ativo"?A[k].l:k,dop=sel=>DT.map((d,i)=>`<option value="${i}" ${i==sel?"selected":""}>${dBR(d)}</option>`).reverse().join("");
  const ctl=`<div class="ctl"><b>Período</b> ${RAP.map(([t,n])=>`<span class="btn sm ${i1==ND-1&&i0==Math.max(0,ND-1-n)?"on":""}" data-rap="${n}">${t}</span>`).join("")} de <select class="sel" id="ev0">${dop(i0)}</select> até <select class="sel" id="ev1">${dop(i1)}</select>
    <span style="margin-left:14px"><b>${PE()}</b></span> ${tg("data-pm",S.pm,[["faixa","Média + faixa P25–P75"],["ind","Um a um"]])}</div>`;
  const gev=el=>plot(el,evoTr(okA,true,{i0,i1,win:1,ind:S.pm=="ind",per:1}),evoL(true));
  const K=compo(okA,kn,i0,i1),n=i1-i0+1,ks=[...K.keys()].sort((a,b)=>K.get(b)[n-1]-K.get(a)[n-1]||sum(K.get(b))-sum(K.get(a))),top=ks.slice(0,10),rest=ks.slice(10);
  const gcp=el=>{const X=DT.slice(i0,i1+1),T=top.map((k,i)=>({nm:nmK(k),y:K.get(k),c:i?PAL[i%PAL.length]:css("--navyl")}));if(rest.length)T.push({nm:"Outros",y:X.map((_,j)=>sum(rest,k=>K.get(k)[j])),c:"#C9CCD3"});
    plot(el,T.map(o=>({type:"scatter",mode:"lines",stackgroup:"a",name:o.nm,x:X,y:o.y,line:{width:.5,color:o.c},hovertemplate:esc(o.nm)+": %{y:.2f}%<extra></extra>"})),{yaxis:{title:{text:"% PL"}},legend:{font:{size:9.5}}})};
  const ms=MS.map((_,m)=>m).filter(m=>idxAte(MF[m])>=0&&MF[m]>=DT[i0].slice(0,8)+"01"&&MF[m]<=DT[i1]),last=linhas(s,"setor","pct").filter(r=>ok(r.dl)&&r.k!="Confidencial").sort((a,b)=>Math.abs(b.dl)-Math.abs(a.dl)).slice(0,6).map(r=>r.k);
  const gdf=el=>{const M=ms.map(m=>new Map(linhas(snap(m,{d:idxAte(MF[m])}),"setor","pct").map(r=>[r.k,r.dl])));
    plot(el,last.map((k,i)=>({type:"scatter",mode:"lines+markers",name:k,x:ms.map(m=>MF[m]),y:M.map(x=>x.get(k)??null),line:{width:i?1.5:2.5,color:i?OKI[i%OKI.length]:css("--navyl")},marker:{size:4},meta:{hl:1,c:i?OKI[i%OKI.length]:css("--navyl"),w:2.5},hovertemplate:esc(k)+": %{y:.2f} p.p.<extra></extra>"})),
      {_hl:1,xaxis:{tickformat:"%b %Y",dtick:"M1"},yaxis:{title:{text:"Nós − "+PE(1)+" (p.p. PL)"},zeroline:true,zerolinecolor:css("--mu")}})};
  const s2=sec("c-evo","02","Evolução",`${esc(refNome())} diário × ${PE(1)} no fim de cada mês CVM, de <b>${dBR(DT[i0])}</b> a <b>${dBR(DT[i1])}</b>${fOn()?" (no filtro)":""}.`,
    ctl+`<div class="g2">${card("Exposição ao longo do tempo",chart(gev,340),{info:"% PL ao universo filtrado. Nós: diário (consolidado ponderado por PL; vários fundos = uma linha fina por fundo). "+PE()+": carteira CVM no fim de cada mês; média com zeros, mediana (tracejada) e faixa P25–P75 entre fundos válidos, ou um a um; barras = nº de fundos com posição."})}${card("Composição de "+esc(refNome())+" por "+({setor:"setor",grupo:"grupo",ativo:"papel"})[kn],ms.length||n?chart(gcp,340):"",{info:"% PL diário, 10 maiores no fim da janela + Outros. Agrupar no topo da página."})}</div>`+
    card("Diferença por setor",ms.length?chart(gdf,300):'<p class="empty">Sem mês CVM na janela.</p>',{info:"6 setores com maior |diferença| no mês selecionado; nossa carteira no fim de cada mês CVM da janela."}),rng);
  // o que mudou na janela
  const mu=mudou(i0,i1,kn),mm=Math.max(mx(mu.rows,"d"),mx(mu.rows,"pd")),dv_=v=>dvB(v,mm)+fD(v);
  const tv=tabela([{k:"nome",t:({setor:"Setor",grupo:"Grupo",ativo:"Papel"})[kn],l:1,f:(v,r)=>kn=="ativo"?aL(r.k):kn=="grupo"?gL(v):drillL(v)},{k:"a",t:"Nós "+dBR(DT[i0]),u:"(% PL)",f:v=>pc(v)},{k:"b",t:"Nós "+dBR(DT[i1]),u:"(% PL)",f:v=>pc(v)},{k:"d",t:"Δ nós",u:"(p.p.)",f:dv_},
    {k:"pa",t:PE()+" "+mBR(MS[mu.m0]),u:"(% PL)",f:v=>pc(v)},{k:"pb",t:PE()+" "+mBR(MS[mu.m1]),u:"(% PL)",f:v=>pc(v)},{k:"pd",t:"Δ "+PE(1),u:"(p.p.)",f:dv_}],mu.rows,{name:"o_que_mudou",max:S.n.mud??15});
  const big=mu.rows.slice().sort((a,b)=>Math.abs(b.d||0)-Math.abs(a.d||0))[0];
  const s3=sec("c-mud","03","O que mudou no período",big&&ok(big.d)?`Maior mudança nossa: <b>${esc(big.nome)}</b> ${fD(big.d)} p.p. entre ${dBR(DT[i0])} e ${dBR(DT[i1])}.`:"",
    card("Mudanças por "+({setor:"setor",grupo:"grupo",ativo:"papel"})[kn],tv.html,{tb:tv.id,info:"Nós: nas duas datas da janela. "+PE()+": média no último mês CVM até cada data, só entre fundos válidos nos dois meses (entrada/saída de fundos não vira realocação)."+(mu.m0==mu.m1?" Janela dentro do mesmo mês CVM: Δ "+PE(1)+" = 0.":"")}),rng);
  return s1+s2+s3}
function mudou(i0,i1,kn){const flt=fOn()?okA:null,kf=KF[kn],r0=refAt(i0,flt).ref,r1=refAt(i1,flt).ref,m0=Math.max(0,mesDe(DT[i0])),m1=Math.max(0,mesDe(DT[i1]));
  const R0=r0?aggOf(r0.L,kf):new Map(),R1=r1?aggOf(r1.L,kf):new Map(),a=snap(m0),b=snap(m1),A0=new Map(a.val.map(x=>[x.f.i,x])),both=b.val.filter(x=>A0.has(x.f.i)),P0=new Map(),P1=new Map(),n=both.length;
  both.forEach(x=>{aggOf(A0.get(x.f.i).h.L,kf).forEach((v,k)=>P0.set(k,(P0.get(k)||0)+v/n));aggOf(x.h.L,kf).forEach((v,k)=>P1.set(k,(P1.get(k)||0)+v/n))});
  const ks=new Set([...R0.keys(),...R1.keys(),...P0.keys(),...P1.keys()]);
  const rows=[...ks].map(k=>{const r={k,nome:kn=="ativo"?A[k].l:k,a:r0?R0.get(k)||0:null,b:r1?R1.get(k)||0:null,pa:n?P0.get(k)||0:null,pb:n?P1.get(k)||0:null};r.d=ok(r.a)&&ok(r.b)?r.b-r.a:null;r.pd=ok(r.pa)&&ok(r.pb)?r.pb-r.pa:null;return r})
    .filter(r=>Math.abs(r.d||0)+Math.abs(r.pd||0)>1e-6).sort((x,y)=>Math.abs(y.d||0)+Math.abs(y.pd||0)-Math.abs(x.d||0)-Math.abs(x.pd||0));
  return{m0,m1,n,rows}}
// ================= 4 · DESEMPENHO (cota CVM) =================
const EQJ=["1M","3M","6M","12M","YTD","Tudo"];
function iniEq(j,end,st){if(j=="Tudo")return st;if(j=="YTD")return end.slice(0,4)+"-01-01"<st?st:end.slice(0,4)+"-01-01";const n={"1M":1,"3M":3,"6M":6,"12M":12}[j];
  const e=new Date(end+"T12:00:00Z"),day=e.getUTCDate();e.setUTCDate(1);e.setUTCMonth(e.getUTCMonth()-n);const ld=new Date(Date.UTC(e.getUTCFullYear(),e.getUTCMonth()+1,0)).getUTCDate();e.setUTCDate(Math.min(day,ld));const s=e.toISOString().slice(0,10);return s<st?st:s}
function serieCotas(rows,start,end){const pts=(rows||[]).filter(([d,q])=>d>=start&&d<=end&&Number.isFinite(q)&&q>0).slice().sort((a,b)=>a[0]<b[0]?-1:1);if(!pts.length)return null;
  const b=pts[0][1],curve=pts.map(([d,q])=>[d,100*q/b,100*(q/b-1)]);if(curve.some(p=>!Number.isFinite(p[1])))return{first:pts[0][0],last:pts.at(-1)[0],invalid:true,curve:[],ret:null};
  return{first:pts[0][0],last:pts.at(-1)[0],curve,ret:curve.at(-1)[2],invalid:false}}
function metricas(c){if(!c||c.length<2)return{vol:null,mdd:null};const r=[];let pk=c[0][1],mdd=0;for(let i=1;i<c.length;i++){r.push(Math.log(c[i][1]/c[i-1][1]));pk=Math.max(pk,c[i][1]);mdd=Math.min(mdd,c[i][1]/pk-1)}
  const m=mean(r),sd=r.length>1?Math.sqrt(sum(r,x=>(x-m)**2)/(r.length-1)):null;return{vol:ok(sd)?sd*Math.sqrt(252)*100:null,mdd:mdd*100}}
const NQ=D.NQ||{},CDI=D.CDI||[];let CC=null,EQW=null;
function cdiAt(d){if(!CC){CC=new Map();let c=1;for(const [x,r] of CDI){c*=1+r;CC.set(x,c)}}if(CC.has(d))return CC.get(d);let v=null;for(const [x] of CDI){if(x>d)break;v=CC.get(x)}return v}
function vsCDI(ret,d0,d1){const a=cdiAt(d0),b=cdiAt(d1);if(!a||!b||!ok(ret)||d0<CDI[0]?.[0])return{cdi:null,pc:null,mais:null};const cdi=(b/a-1)*100,n=CDI.filter(([d])=>d>d0&&d<=d1).length;
  return{cdi,pc:cdi>0?ret/cdi*100:null,mais:n>=15?(((1+ret/100)/(1+cdi/100))**(252/n)-1)*100:null}}   // CDI+ a.a. só com ≥ ~1 mês
function bookAte(f,end){for(let k=NM-1;k>=0;k--){if(MF[k]>end)continue;const h=hP(f.i,k);if(h)return h}return null}
function lastQ(q,end){let r=null;for(const x of q||[])if(x[0]<=end&&Number.isFinite(x[1])&&x[1]>0&&(!r||x[0]>r[0]))r=x;return r}
function tabDes(){EQW=null;if(S.u=="mercado")return sec("d-eq","01","Desempenho","",`<p class="empty">Desempenho por cota existe só para peers: as cotas diárias do mercado inteiro não são coletadas. Escolha “Peers do fundo”, “Peers gerais” ou um grupo de peers. Retorno × risco abaixo usa os retornos da referência ref/.</p>`)+secRisco("02");
  const E=D.EQ;if(!E)return sec("d-eq","01","Desempenho","",'<p class="empty">Arquivo sem cotas; gere novamente.</p>');
  const end=S.eqE&&S.eqE>=E.start&&S.eqE<=E.end?S.eqE:E.end;let start=S.eqJ?iniEq(S.eqJ,end,E.start):S.eqS||E.start;if(start<E.start)start=E.start;EQW=[start,end];
  const ctl=`<div class="ctl"><b>Janela</b> ${tg("data-eqj",S.eqJ,EQJ.map(j=>[j,j=="YTD"?"No ano":j]))} <span>de <input type="date" id="eqs" min="${E.start}" max="${E.end}" value="${start}"> até <input type="date" id="eqe" min="${E.start}" max="${E.end}" value="${end}"></span>
    <span style="margin-left:10px">${tg("data-eqmode",S.eqMode,[["base","Base 100"],["ret","Retorno acumulado (%)"]])}</span><span>${tg("data-eqlim",S.eqLim,[["10","Top 10"],["all","Todos"]])}</span><span>${tg("data-eqw",S.eqW,[["pond","Book ponderado"],["simples","Média simples"]])}</span></div>`;
  if(start>end)return sec("d-eq","01","Desempenho por cota","",ctl+'<p class="empty">Intervalo inválido: início depois do fim.</p>');
  const U=peersOn(),R=new Map(),W=S.eqW=="pond";
  U.forEach(f=>{if(E.status?.[f.c]!=="FIC")return;const r=serieCotas(E.quotes?.[f.c],start,end);if(r&&!r.invalid&&r.curve.length>=2)R.set(f.c,r)});
  // elegível: cobre o período (±10 dias). O antigo usava a interseção de todos: um peer novo encurtava a janela de todos.
  const el=[...R].filter(([,r])=>r.first<=addD(start,10)&&r.last>=addD(end,-10));let com=el.length?new Set(el[0][1].curve.map(p=>p[0])):new Set();
  el.slice(1).forEach(([,r])=>{const s=new Set(r.curve.map(p=>p[0]));com=new Set([...com].filter(d=>s.has(d)))});const ds=[...com].sort(),d0=ds[0],d1=ds.at(-1);
  const bkF=(p,bk)=>({sp:p?(W?p.sp:p.spm):null,du:p?(W?p.du:p.dum):null,lev:p?(W?p.lev:p.levm):null,stp:p?.st??null,stb:p?.stb??null,levc:p?.levc??null,levsc:p?.levsc??null,spcov:p?.spcov??null,ducov:p?.ducov??null,levcc:p?.levcc??null,levscc:p?.levscc??null,
    bm:bk?MS[bk.m]:"",bst:!bk?"sem carteira disponível":bk.inv?"carteira em quarentena":"carteira disponível"});
  const rows=U.map(f=>{const st=E.status?.[f.c]||"sem cadastro",r=R.get(f.c),e=el.some(([c])=>c==f.c)&&ds.length>=2,c=e?serieCotas(E.quotes[f.c],d0,d1):null,mt=metricas(c?.curve),bk=bookAte(f,end),p=bk&&!bk.inv?perfil(bk.L):null,lq=st=="FIC"?lastQ(E.quotes?.[f.c],end):null;
    return{f,n:nmC(f),st:st!="FIC"?st:!r?"sem cotas válidas":!e?"cobertura parcial (fora do ranking)":"ok",ret:c?.ret??null,vol:mt.vol,mdd:mt.mdd,c,q:lq?.[1]??null,qd:lq?.[0]||"",first:r?.first||"",...bkF(p,bk),inv:(E.invalid?.[f.c]||[]).filter(([d])=>d>=start&&d<=end)}});
  const rk=rows.filter(r=>ok(r.ret)).sort((a,b)=>b.ret-a.ret);rk.forEach((r,i)=>{r.rk=i+1;r.pct=rk.length>1?Math.round((rk.length-1-i)/(rk.length-1)*100):null});
  // nossos: mesma fonte (INF_DIARIO), mesmas datas comuns; posição contada entre os peers ranqueados (+1)
  const nos=ds.length<2?[]:NOS.filter(f=>S.fs.has(f.i)&&NQ[f.i]?.quotes?.length).map(f=>{const q=NQ[f.i].quotes,r=serieCotas(q,start,end),e=r&&!r.invalid&&r.first<=addD(start,10)&&r.last>=addD(end,-10),c=e?serieCotas(q,d0,d1):null,mt=metricas(c?.curve),h=hN(f.i,idxAte(end)),p=h?perfil(h.L):null,lq=lastQ(q,end),
    acima=c?rk.filter(x=>x.ret>c.ret).length:0;return{f,nos:1,n:nmC(f),st:!r?"sem cotas":!e?"cobertura parcial":"ok",ret:c?.ret??null,vol:mt.vol,mdd:mt.mdd,c,q:lq?.[1]??null,qd:lq?.[0]||"",first:r?.first||"",...bkF(p,null),bm:"",bst:h?"carteira SQL "+dBR(DT[h.d]):"sem carteira",inv:[],
      rk:c?acima+1:null,pct:c&&rk.length?Math.round((rk.length-acima)/rk.length*100):null,rkN:rk.length+1}});
  rows.push(...nos);rows.forEach(r=>{if(r.c)Object.assign(r,vsCDI(r.ret,r.c.first,r.c.last))});
  const tod=rows.filter(r=>ok(r.ret)&&r.rk).sort((a,b)=>b.ret-a.ret);tod.forEach((r,i)=>{r.rk=i+1;r.rkN=tod.length});
  const rets=rk.map(r=>r.ret).sort((a,b)=>a-b),md=qs(rets,.5),best=rk[0],cd=ds.length>1?vsCDI(0,d0,d1).cdi:null,n1=nos.find(r=>ok(r.ret));
  const jn=S.eqJ?(S.eqJ=="YTD"?"no ano":S.eqJ):"no período";
  const take=rk.length?`Em ${jn} (${dBR(d0)}–${dBR(d1)}), `+(n1?`<b>${esc(n1.n)}</b> rendeu <b>${pc(n1.ret)}</b>${ok(n1.pc)?` (${br(n1.pc,0)}% do CDI)`:""}, posição <b>${n1.rk}/${n1.rkN}</b>; `:"")+`a mediana dos ${PE(1)} rendeu <b>${pc(md)}</b>${ok(cd)?` e o CDI <b>${pc(cd)}</b>`:""}; melhor peer: <b>${esc(best.n)}</b> com <b>${pc(best.ret)}</b>.`+
    (Object.keys(NQ).length?"":" Cotas dos nossos: falta fundos_cnpj.json.")+(CDI.length?"":" CDI indisponível no arquivo."):"Sem duas datas comuns para comparar: escolha outra janela ou menos fundos.";
  const vi=S.eqMode=="base"?1:2,top10=S.eqLim=="10",shown=top10?rk.slice(0,10):rk;
  const gq=el=>{const T=shown.map((r,i)=>({type:"scatter",mode:"lines",name:r.n,x:r.c.curve.map(p=>p[0]),y:r.c.curve.map(p=>p[vi]),line:{width:top10?1.4:1,color:top10?PAL[(i+1)%PAL.length]:css("--peer")},opacity:top10?.9:.7,showlegend:top10,meta:{hl:1,c:PAL[(i+1)%PAL.length],w:2.2},hovertemplate:esc(r.n)+": %{y:.2f}<extra></extra>"}));
    if(rk.length){const M=ds.map((d,i)=>qs(rk.map(r=>r.c.curve[i]?.[vi]).filter(ok).sort((a,b)=>a-b),.5));T.push({type:"scatter",mode:"lines",name:"Mediana "+PE(1),x:ds,y:M,line:{width:2.5,color:css("--navyl"),dash:"dash"},meta:{hl:1,c:css("--navyl"),w:2.5},hovertemplate:"Mediana: %{y:.2f}<extra></extra>"})}
    nos.filter(r=>r.c).forEach(r=>T.push({type:"scatter",mode:"lines",name:r.n,x:r.c.curve.map(p=>p[0]),y:r.c.curve.map(p=>p[vi]),line:{width:2.5,color:css("--lar")},meta:{hl:1,c:css("--lar"),w:2.8,on:1},hovertemplate:esc(r.n)+": %{y:.2f}<extra></extra>"}));
    const c0=cdiAt(d0);if(c0&&ds.length)T.push({type:"scatter",mode:"lines",name:"CDI",x:ds,y:ds.map(d=>{const c=cdiAt(d);return c?(vi==1?100*c/c0:100*(c/c0-1)):null}),line:{width:2,color:css("--cdi"),dash:"dot"},meta:{hl:1,c:css("--cdi"),w:2.2},hovertemplate:"CDI: %{y:.2f}<extra></extra>"});
    plot(el,T,{_hl:1,hovermode:"closest",yaxis:{title:{text:vi==1?"Cota (base 100)":"Retorno acumulado (%)"}}})};
  const gsr=el=>{const R2=rk.concat(nos).filter(r=>ok(r.sp)&&ok(r.ret));plot(el,[{type:"scatter",mode:"markers",x:R2.map(r=>r.sp),y:R2.map(r=>r.ret),customdata:R2.map(r=>"p"+r.f.i),hovertext:R2.map(r=>r.n),hovertemplate:"%{hovertext}<br>retorno %{y:.2f}% · CDI+ %{x:.2f}<extra></extra>",marker:{size:10,color:R2.map(r=>css(r.nos?"--lar":"--peer")),line:{width:1,color:css("--navyl")}},showlegend:false}],
    {hovermode:"closest",xaxis:{title:{text:"Spread do book (CDI+ % a.a.)"},showgrid:true,gridcolor:css("--line")},yaxis:{title:{text:"Retorno na janela (%)"}},_click:c=>openD("p",+String(c).slice(1))})};
  const wn=W?"pond.":"média simples";
  rows.sort((a,b)=>(b.ret??-1e9)-(a.ret??-1e9));
  const tb=tabela([{k:"n",t:"Fundo",l:1,f:(v,r)=>(r.nos?'<span class="dot" title="nosso"></span> ':"")+fL(r.f)},{k:"q",t:"Última cota",f:(v,r)=>ok(v)?`${br(v,6)} <span class="mu">${dBR(r.qd)}</span>`:"—",tip:"Última cota publicada até o fim da janela (data)"},{k:"ret",t:"Retorno",u:"(%)",f:v=>pc(v)},{k:"pc",t:"% CDI",f:v=>ok(v)?br(v,0)+"%":"—"},{k:"mais",t:"CDI+",u:"(% a.a.)",f:v=>br(v,2)},
    {k:"rk",t:"Posição",f:(v,r)=>v?`${v}/${r.rkN}`:"—",tip:"Posição entre peers e nossos selecionados com cota na janela"},{k:"pct",t:"Percentil",f:v=>ok(v)?br(v,0):"—",tip:"% dos peers ranqueados com retorno abaixo (o próprio fundo não conta)"},{k:"vol",t:"Vol",u:"(% a.a.)",f:v=>br(v,2)},{k:"mdd",t:"Drawdown máx",u:"(%)",f:v=>br(v,2)},
    {k:"sp",t:"Carrego deb.",u:`(CDI+ % a.a., ${wn})`,f:v=>br(v,2)},{k:"du",t:"Duration deb.",u:`(anos, ${wn})`,f:v=>br(v,2)},{k:"lev",t:"DL/EBITDA",u:`(x, ${wn})`,f:xx},{k:"stp",t:"Estressados",u:"(% PL)",f:v=>pc(v)},{k:"stb",t:"Estressados",u:"(% book deb.)",f:v=>pc(v)},
    {k:"levc",t:"DL/EBITDA disp.",u:"(% book)",f:v=>pc(v),tip:"Σ % PL com DL/EBITDA válido / book positivo"},{k:"levsc",t:"DL/EBITDA disp.",u:"(% estressados)",f:v=>pc(v),tip:"Idem, só entre os estressados; sem estressados = —"},{k:"st",t:"Cotas",l:1,f:v=>v=="ok"?"ok":`<span class="warn">${esc(v)}</span>`}],
    rows,{name:"desempenho",max:S.n.des??(top10?10:20)});
  const tav=tabela([{k:"n",t:"Fundo",l:1,f:(v,r)=>fL(r.f)},{k:"st",t:"Cotas",l:1},{k:"first",t:"Início real",f:dBR},{k:"qd",t:"Última publicação",f:dBR},{k:"spcov",t:"Carrego",u:"(% book)",f:v=>pc(v)},{k:"ducov",t:"Duration",u:"(% book)",f:v=>pc(v)},
    {k:"levc",t:"DL/EBITDA",u:"(% book)",f:v=>pc(v)},{k:"levsc",t:"DL/EBITDA",u:"(% book estressado)",f:v=>pc(v)},{k:"levcc",t:"DL/EBITDA",u:"(% códigos)",f:v=>pc(v)},{k:"levscc",t:"DL/EBITDA",u:"(% códigos estressados)",f:v=>pc(v)},
    {k:"bm",t:"Carteira",l:1,f:(v,r)=>(v?mBR(v)+" · ":"")+esc(r.bst)}],rows,{name:"disponibilidade_indicadores",max:15});
  const bad=rows.flatMap(r=>r.inv.map(([d,m])=>({n:r.n,c:cnpjF(r.f.c),d,m}))),tbad=tabela([{k:"n",t:"Fundo",l:1},{k:"c",t:"CNPJ",l:1},{k:"d",t:"Data",f:dBR},{k:"m",t:"Motivo",l:1}],bad,{name:"cotas_invalidas"});
  const off=(E.sources||[]).filter(s=>s.offline),conf=U.filter(f=>E.status?.[f.c]==="FIC").length;
  const s1=sec("d-eq","01","Desempenho por cota",take,ctl+card(vi==1?"Cota base 100":"Retorno acumulado",chart(gq,380),{info:"Cota líquida CVM (INF_DIARIO), sem interpolação; só datas comuns entre os fundos que cobrem a janela. Nossos (laranja) pela mesma fonte; CDI pontilhado (mesma série do attribution). Top 10 = 10 melhores peers da janela (cores e legenda); a mediana usa todos. Aportes e resgates não são retorno; é o retorno do fundo inteiro, não só das debêntures."})+
      card("Ranking e book de debêntures",tb.html,{tb:tb.id,info:"Clique no fundo para abrir as debêntures dele. Carrego = spread CDI+ indicativo, não previsão de retorno. Book: última carteira CVM até o fim da janela, com marcação e crédito da data base (snapshot). Ponderado = por % PL; média simples = por posição (DL/EBITDA por emissor único). Ausências não viram zero."})+
      card("Retorno × spread do book",chart(gsr,320),{info:"Spread/duration/DL-EBITDA: última carteira CVM até o fim da janela, com marcação da data base (snapshot)."}),`${esc(UN())} · ${dBR(d0||start)}–${dBR(d1||end)}`);
  const s2=sec("d-disp","02","Fontes e disponibilidade",`<b>${conf}</b> FICs confirmados no cadastro de ${U.length} ${PE(1)} selecionados${bad.length?`; <b>${bad.length}</b> cotas inválidas excluídas`:""}${off.length?`; <b>${off.length}</b> meses offline`:""}.`,
    card("Disponibilidade dos indicadores",tav.html,{tb:tav.id,info:"Disponibilidade = Σ % PL com o indicador válido / total positivo do book (todos ou só estressados); % códigos conta tickers distintos. Sem estressados = —, não 0% nem 100%. Indicadores vigentes na data base; prazo até o vencimento não substitui duration."})+
    (bad.length?card("Cotas inválidas",tbad.html,{tb:tbad.id}):"")+[...(E.warnings||[]),...off.map(s=>`Cotas ${s.month}: offline, snapshot de ${s.checked_at}; atualização não confirmada.`)].map(w=>`<p class="foot">⚠ ${esc(w)}</p>`).join(""),"");
  return s1+s2+secRisco("03")}
// ================= RISCO DA CARTEIRA (v6) =================
// DL/EBITDA do emissor: o do painel (CVM DFP/ITR calculado aqui); sem ele, o da referência pública ref/ (mesma fórmula, CVM).
// Retorno: cota CVM do arquivo (peers e nossos, mesma janela do Desempenho); fundos sem cota no arquivo (mercado) = ref/ (CVM INF_DIARIO).
const RK=D.RK||{lev:{},ac:{},fr:{},fu:{},dt:""};
const cnpjOf=a=>CR.assets?.[a.c]||RK.ac?.[a.c]||"";
function levInfo(a){const v=levOf(a);if(ok(v))return{v,src:"painel"};const r=RK.lev?.[cnpjOf(a)];if(!r)return{v:null,src:""};return{v:ok(r[0])?r[0]:null,src:"ref",neg:/EBITDA negativo/.test(r[5]||""),per:r[1]}}
const RKD={l1:3,l2:4,sp:"",met:"lev",j:"12M"};S.rk={...RKD,...(LS("rk")||{})};
const RKM=()=>[["lev","DL/EBITDA pond. (x)",xx],["p3",`% PL com DL/EBITDA > ${br(S.rk.l1,1)}x`,v=>pc(v)],["p4",`% PL com DL/EBITDA > ${br(S.rk.l2,1)}x`,v=>pc(v)],["phs","% PL em spread alto",v=>pc(v)],
  ["pnf","% PL sem demonstrações",v=>pc(v)],["pst","% PL em monitorados",v=>pc(v)],["t5","Top 5 emissores (% book)",v=>pc(v,1)],["du","Duration (anos)",v=>br(v,2)],["sp","Spread (CDI+ % a.a.)",v=>br(v,2)]];
const nid=a=>/^\(?confidencial|^sem codigo/i.test(a.c);
// corte de spread alto: valor digitado (CDI+ % a.a.) ou P90 dos papéis carregados pelo universo e por nós na foto
function spCut(s){const x=parseFloat(String(S.rk.sp??"").replace(",","."));if(isFinite(x))return{v:x,t:"CDI+ "+br(x,2)+" (digitado)"};
  const V=new Set();s.val.forEach(y=>y.h.L.forEach(([ai,p])=>{if(p>0)V.add(ai)}));(s.ref?.L||[]).forEach(([ai])=>V.add(ai));
  const q=qs([...V].map(ai=>spU(A[ai])).filter(ok).sort((a,b)=>a-b),.9);return{v:q,t:ok(q)?"P90 dos papéis carregados = CDI+ "+br(q,2):"sem spreads"}}
// risco de um papel: pontos (ordenação) e motivo
function rA(a,sc){const li=levInfo(a),sp=spU(a),st=isSt(a),hi=li.neg||ok(li.v)&&li.v>S.rk.l2,md=!hi&&ok(li.v)&&li.v>S.rk.l1,hs=ok(sp)&&ok(sc)&&sp>sc,w=[];
  if(st)w.push("monitorado");if(li.neg)w.push("EBITDA negativo");else if(hi)w.push(`DL/EBITDA > ${br(S.rk.l2,1)}x`);else if(md)w.push(`DL/EBITDA > ${br(S.rk.l1,1)}x`);if(hs)w.push("spread alto");
  return{pt:(st?8:0)+(hi?4:md?2:0)+(hs?3:0),why:w.join(" · "),lev:li.v,ls:li.src,neg:!!li.neg}}
// métricas de risco de um book (% PL, só posições compradas)
function riskOf(L,sc){const o={tot:0,lev:null,p3:0,p4:0,phs:0,pnf:0,pst:0,t5:null,du:null,sp:null,levc:null};let lw=0,ll=0,dw=0,dd=0,sw=0,ss=0;const E=new Map();
  for(const [ai,p] of L){if(!(p>0))continue;const a=A[ai],li=levInfo(a),sp=spU(a),du=duU(a);o.tot+=p;
    if(ok(li.v)){lw+=p;ll+=p*li.v;if(li.v>S.rk.l1)o.p3+=p;if(li.v>S.rk.l2)o.p4+=p}else if(li.neg){o.p3+=p;o.p4+=p}else if(!nid(a))o.pnf+=p;
    if(ok(sp)){sw+=p;ss+=p*sp;if(ok(sc)&&sp>sc)o.phs+=p}if(ok(du)){dw+=p;dd+=p*du}if(isSt(a))o.pst+=p;
    const k=cnpjOf(a)||"g:"+a.g;E.set(k,(E.get(k)||0)+p)}
  const es=[...E.values()].sort((x,y)=>y-x);Object.assign(o,{lev:lw?ll/lw:null,du:dw?dd/dw:null,sp:sw?ss/sw:null,t5:o.tot>0?sum(es.slice(0,5))/o.tot*100:null,levc:o.tot>0?lw/o.tot*100:null});return o}
function rPos(L,sc){return[...aggOf(L,KF.ativo)].filter(([,p])=>p>0).map(([ai,p])=>{const a=A[ai],r=rA(a,sc);return{ai,nome:a.l,g:a.g,iss:CR.issuerNames?.[a.c]||"",p,sp:a.sp,du:a.du,...r}}).filter(r=>r.pt>0).sort((a,b)=>b.pt-a.pt||b.p-a.p)}
// retorno por janela: cota do arquivo quando cobre a janela inteira; senão ref/ (só fundos que não são nossos)
const RJ={"3M":1,"6M":2,"12M":3};
function retF(f,j){const E=D.EQ,q=f.t=="n"?NQ[f.i]?.quotes:E?.status?.[f.c]=="FIC"?E?.quotes?.[f.c]:null;
  if(E&&q?.length){const st=iniEq(j,E.end,"0000-01-01");if(st>=addD(E.start,-10)){const r=serieCotas(q,st<E.start?E.start:st,E.end);if(r&&!r.invalid&&r.first<=addD(st,10)&&r.last>=addD(E.end,-10))return{v:r.ret,src:"cota "+dBR(r.last)}}}
  const x=f.t=="n"?null:RK.fr?.[f.c];return x&&ok(x[RJ[j]])?{v:x[RJ[j]],src:"ref "+dBR(RK.dt),salto:x[7]}:{v:null,src:""}}
function riskRows(s,sc){const R=(x,nos)=>{const o=riskOf(x.h.L,sc),r=retF(x.f,S.rk.j),u=RK.fu?.[x.f.c];return{f:x.f,nos,n:nmC(x.f),ges:u?.[1]||"",ret:r.v,rsrc:r.src,salto:!!r.salto,
    r3:retF(x.f,"3M").v,r6:retF(x.f,"6M").v,r12:retF(x.f,"12M").v,L:x.h.L,...o}};
  return s.val.map(x=>R(x,0)).concat(s.per.map(x=>R(x,1)))}
const rkCtl=()=>`<div class="ctl"><b>Retorno</b> ${tg("data-rkj",S.rk.j,[["3M","3M"],["6M","6M"],["12M","12M"]])} <b style="margin-left:8px">Risco no eixo</b> <select class="sel" data-rk="met">${RKM().map(([k,l])=>`<option value="${k}" ${S.rk.met==k?"selected":""}>${esc(l)}</option>`).join("")}</select>
  <span>DL/EBITDA acima de <input type="text" data-rk="l1" value="${br(S.rk.l1,1)}" size="3" title="Limite 1 (x)"> e <input type="text" data-rk="l2" value="${br(S.rk.l2,1)}" size="3" title="Limite 2 (x)"> x</span>
  <span>spread alto acima de <input type="text" data-rk="sp" value="${esc(S.rk.sp??"")}" placeholder="P90" size="5" title="CDI+ % a.a.; vazio = P90 dos papéis carregados"></span><span class="btn sm" data-rkrst title="Limites e eixo padrão">padrão</span></div>`;
const quad=(rows,met)=>{const px=rows.filter(r=>!r.nos&&ok(r.ret)&&ok(r[met]));return{x:qs(px.map(r=>r[met]).sort((a,b)=>a-b),.5),y:qs(px.map(r=>r.ret).sort((a,b)=>a-b),.5),n:px.length}};
function secRisco(num){const s=snap(S.m),rng=baseTxt(s),sc=spCut(s),rows=riskRows(s,sc.v),met=S.rk.met,M=RKM().find(x=>x[0]==met)||RKM()[0],lab=M[1],j=S.rk.j;
  const Q=quad(rows,met),P=rows.filter(r=>!r.nos),rt=P.map(r=>r.ret).filter(ok).sort((a,b)=>a-b),p75=qs(rt,.75);
  rows.forEach(r=>{r.q=ok(r.ret)&&ok(r[met])&&ok(Q.x)&&ok(Q.y)?(r.ret>=Q.y?"alto retorno":"baixo retorno")+" · "+(r[met]>Q.x?"alto risco":"baixo risco"):"";r.pct=ok(r.ret)&&rt.length>1?Math.round(rt.filter(v=>v<r.ret).length/(rt.length-1)*100):null});
  const g=el=>{const pp=rows.filter(r=>ok(r.ret)&&ok(r[met])),px=pp.filter(r=>!r.nos),pn=pp.filter(r=>r.nos);
    const tr=[{type:"scatter",mode:"markers",name:PE(),x:px.map(r=>r[met]),y:px.map(r=>r.ret),customdata:px.map(r=>"p"+r.f.i),hovertext:px.map(r=>r.n+(r.ges?" · "+r.ges:"")+(r.salto?" · salto de cota":"")),
      hovertemplate:"%{hovertext}<br>"+esc(lab)+": %{x:.2f} · retorno "+j+" %{y:.2f}%<extra></extra>",marker:{size:9,color:css("--peer"),opacity:.8,line:{width:.6,color:css("--card")}}},
      {type:"scatter",mode:"markers+text",name:"Nossos",x:pn.map(r=>r[met]),y:pn.map(r=>r.ret),text:pn.map(r=>r.n),textposition:"top center",textfont:{size:10.5,color:css("--tx")},customdata:pn.map(r=>"p"+r.f.i),hovertext:pn.map(r=>r.n),
      hovertemplate:"%{hovertext}<br>"+esc(lab)+": %{x:.2f} · retorno "+j+" %{y:.2f}%<extra></extra>",marker:{size:13,color:css("--lar"),line:{width:1.5,color:css("--navyl")}}}];
    const mu=css("--mu"),sh=ok(Q.x)&&ok(Q.y)?[{type:"line",xref:"x",yref:"paper",x0:Q.x,x1:Q.x,y0:0,y1:1,line:{color:mu,width:1,dash:"dot"}},{type:"line",xref:"paper",yref:"y",x0:0,x1:1,y0:Q.y,y1:Q.y,line:{color:mu,width:1,dash:"dot"}}]:[];
    const an=sh.length?[[1,1,"right","top","alto retorno · alto risco"],[0,1,"left","top","alto retorno · baixo risco"],[1,0,"right","bottom","baixo retorno · alto risco"],[0,0,"left","bottom","baixo retorno · baixo risco"]]
      .map(([x,y,xa,ya,t])=>({xref:"paper",yref:"paper",x,y,xanchor:xa,yanchor:ya,text:t,showarrow:false,font:{size:10,color:mu}})):[];
    plot(el,tr,{hovermode:"closest",xaxis:{title:{text:lab},showgrid:true,gridcolor:css("--line"),zeroline:false},yaxis:{title:{text:"Retorno "+j+" (%)"}},shapes:sh,annotations:an,legend:{y:-0.2},_click:c=>openD("p",+String(c).slice(1))})};
  // fundos de alto retorno (≥ P75 dos fundos do universo) com papéis arriscados
  const hr=ok(p75)?P.filter(r=>ok(r.ret)&&r.ret>=p75&&(r.p3>1e-9||r.phs>1e-9||r.pst>1e-9)).map(r=>{const rp=rPos(r.L,sc.v);return{...r,rp:rp.slice(0,3).map(x=>`${x.nome.split(" ")[0]} ${pc(x.p)}`).join(", "),rpt:rp.slice(0,8).map(x=>`${x.nome}: ${pc(x.p)} (${x.why})`).join("\n"),nrp:rp.length}}).sort((a,b)=>b.ret-a.ret):[];
  const th=tabela([{k:"n",t:"Fundo",l:1,f:(v,r)=>fL(r.f)},{k:"ret",t:"Retorno "+j,u:"(%)",f:v=>pc(v)},{k:"pct",t:"Percentil",f:v=>ok(v)?br(v,0):"—"},{k:"p4",t:`DL/EBITDA > ${br(S.rk.l2,1)}x`,u:"(% PL)",f:v=>pc(v)},{k:"phs",t:"Spread alto",u:"(% PL)",f:v=>pc(v)},{k:"pst",t:"Monitorados",u:"(% PL)",f:v=>pc(v)},
    {k:"rp",t:"Papéis arriscados",l:1,f:(v,r)=>`<span title="${esc(r.rpt)}">${esc(v)}${r.nrp>3?` <small class="mu">+${r.nrp-3}</small>`:""}</span>`,csv:(v,r)=>r.rpt.replace(/\n/g," | ")}],hr,{name:"alto_retorno_papeis_arriscados",max:S.n.rkh??10});
  const tr_=tabela([{k:"n",t:"Fundo",l:1,f:(v,r)=>(r.nos?'<span class="dot" title="nosso"></span> ':"")+fL(r.f)},{k:"ges",t:"Gestor",l:1,f:v=>v?`<span title="${esc(v)}">${esc(v.length>22?v.slice(0,21)+"…":v)}</span>`:"—"},
    {k:"r3",t:"3M",u:"(%)",f:v=>pc(v)},{k:"r6",t:"6M",u:"(%)",f:v=>pc(v)},{k:"r12",t:"12M",u:"(%)",f:v=>pc(v)},{k:"tot",t:"Debêntures",u:"(% PL)",f:v=>pc(v)},{k:"lev",t:"DL/EBITDA",u:"(x, pond.)",f:xx},
    {k:"p3",t:`> ${br(S.rk.l1,1)}x`,u:"(% PL)",f:v=>pc(v)},{k:"p4",t:`> ${br(S.rk.l2,1)}x`,u:"(% PL)",f:v=>pc(v)},{k:"phs",t:"Spread alto",u:"(% PL)",f:v=>pc(v)},{k:"pnf",t:"Sem demonstr.",u:"(% PL)",f:v=>pc(v),tip:"Emissor sem DL/EBITDA no painel nem na referência (SPE, securitizadora, emissor fechado); confidencial e sem código não entram"},
    {k:"pst",t:"Monitorados",u:"(% PL)",f:v=>pc(v)},{k:"t5",t:"Top 5 emissores",u:"(% book)",f:v=>pc(v,1)},{k:"du",t:"Duration",u:"(anos)",f:v=>br(v,2)},{k:"q",t:"Quadrante",l:1,f:v=>v?esc(v):"—"},{k:"rsrc",t:"Fonte retorno",l:1,f:(v,r)=>esc(v||"—")+(r.salto?' <span class="warn" title="Cota com salto > 5% em 24M (amortização, evento de crédito ou fundo fechado): retorno da cota não é o do cotista">salto</span>':"")}],
    rows.slice().sort((a,b)=>(b.nos||0)-(a.nos||0)||(b.ret??-1e9)-(a.ret??-1e9)),{name:"risco_carteira",max:S.n.rk??15});
  const nr=rows.filter(r=>!r.nos&&ok(r.ret)).length,nrs=rows.filter(r=>!r.nos&&/^ref/.test(r.rsrc)).length,n1=rows.find(r=>r.nos&&ok(r[met]));
  const take=`${P.length} ${PE(1)} válidos em ${mL(S.m)}, ${nr} com retorno ${j}${nrs?` (${nrs} pela referência ref/)`:""}; spread alto = ${esc(sc.t)}.`+(n1?` <b>${esc(n1.n)}</b>: ${esc(lab)} <b>${M[2](n1[met])}</b> vs mediana dos ${PE(1)} <b>${M[2](Q.x)}</b>.`:"")+(hr.length?` <b>${hr.length}</b> fundo(s) no quartil de cima de retorno carregam papéis arriscados.`:"");
  return sec("d-risco",num,"Retorno × risco da carteira",take,rkCtl()+`<div class="g2 eq">${card("Retorno "+j+" × "+esc(lab),chart(g,360),{info:"Cada ponto é um fundo do universo selecionado (cinza) ou nosso (laranja). Linhas pontilhadas = medianas dos "+PE(1)+"; os quadrantes são relativos a elas. Clique no ponto: gaveta do fundo com as posições mais arriscadas. Risco pela última carteira CVM do mês escolhido (nossos: SQL na data); indicadores de crédito e spread da data base."})}`+
    card("Fundos de alto retorno com papéis arriscados",th.html,{tb:th.id,info:`Retorno ${j} ≥ P75 dos ${PE(1)} (${ok(p75)?pc(p75):"—"}) e alguma posição com DL/EBITDA > ${br(S.rk.l1,1)}x (ou EBITDA negativo), spread alto ou ativo monitorado. Papéis: os 3 mais arriscados (hover: até 8, com o motivo).`})+`</div>`+
    card("Risco da carteira por fundo",tr_.html,{tb:tr_.id,info:"% PL somados só sobre debêntures compradas (look-through CVM). DL/EBITDA ponderado por % PL entre os papéis com indicador (painel; sem ele, referência CVM ref/). EBITDA negativo conta nos dois limites. Top 5 emissores = maiores CNPJs emissores / book de debêntures. Retorno: cota CVM do arquivo quando cobre a janela; senão a referência ref/ (INF_DIARIO, data na coluna)."}),rng)}
// por papel: quem carrega (Crédito e monitorados)
function secCarrega(num){const s=snap(S.m),rng=baseTxt(s),sc=spCut(s),B=new Map(),RF=s.ref?aggOf(s.ref.L,KF.ativo):new Map(),RT=new Map();
  s.val.forEach(x=>{aggOf(x.h.L,KF.ativo).forEach((p,ai)=>{if(!(p>0))return;const b=B.get(ai)||B.set(ai,[]).get(ai);if(!RT.has(x.f.i))RT.set(x.f.i,retF(x.f,"12M").v);b.push({f:x.f,p,fin:x.h.pl>0?p/100*x.h.pl/1e6:null,r:RT.get(x.f.i)})})});
  const ids=new Set([...B.keys(),...RF.keys()]);const rows=[...ids].map(ai=>{const a=A[ai],r=rA(a,sc.v);if(!(r.pt>0))return null;const H=(B.get(ai)||[]).sort((x,y)=>y.p-x.p),rr=H.map(h=>h.r).filter(ok).sort((x,y)=>x-y);
    return{ai,c:a.c,g:a.g,iss:CR.issuerNames?.[a.c]||"",lev:r.lev,ls:r.ls,neg:r.neg,sp:a.sp,du:a.du,why:r.why,pt:r.pt,nh:H.length,fin:H.some(h=>ok(h.fin))?sum(H,h=>h.fin):null,pm:H.length?mean(H.map(h=>h.p)):null,rmd:qs(rr,.5),nos:RF.get(ai)||0,
      top:H.slice(0,3).map(h=>`${nmC(h.f)} ${pc(h.p)}${ok(h.r)?" · 12M "+pc(h.r):""}`).join(" | "),tt:H.slice(0,15).map(h=>`${nmC(h.f)}: ${pc(h.p)} PL${ok(h.fin)?", R$ "+br(h.fin,1)+" mm":""}${ok(h.r)?", 12M "+pc(h.r):""}`).join("\n")}}).filter(Boolean).sort((a,b)=>b.pt-a.pt||(b.fin??0)-(a.fin??0));
  const t=tabela([{k:"c",t:"Papel",l:1,f:(v,r)=>aL(r.ai)},{k:"g",t:"Grupo",l:1,f:v=>gL(v)},{k:"why",t:"Por quê",l:1,f:v=>`<span class="warn">${esc(v)}</span>`},{k:"lev",t:"DL/EBITDA",u:"(x)",f:(v,r)=>r.neg?'<span class="warn">neg.</span>':xx(v)+(r.ls=="ref"?' <small class="mu" title="Referência pública ref/ (CVM)">ref</small>':"")},
    {k:"sp",t:"Spread",u:"(CDI+)",f:fSp},{k:"du",t:"Duration",u:"(anos)",f:fDu},{k:"nh",t:"# "+PE(1)},{k:"fin",t:"Total",u:"(R$ mm)",f:v=>br(v,1)},{k:"pm",t:"Média detentores",u:"(% PL)",f:v=>pc(v)},{k:"rmd",t:"Retorno 12M",u:"(mediana detent., %)",f:v=>pc(v)},
    {k:"top",t:"Quem carrega",l:1,f:(v,r)=>`<span title="${esc(r.tt)}">${esc(v||"—")}</span>`,csv:(v,r)=>r.tt.replace(/\n/g," | ")},{k:"nos",t:"Nós",u:"(% PL)",f:v=>v>1e-9?'<span class="dot"></span> '+pc(v):"—"}],rows,{name:"quem_carrega_arriscados",max:S.n.rkc??15});
  return sec("k-carrega",num,"Papéis arriscados: quem carrega",`<b>${rows.length}</b> papéis com DL/EBITDA > ${br(S.rk.l1,1)}x (ou EBITDA negativo), spread alto (${esc(sc.t)}) ou monitorados, nas carteiras de ${PE(1)} válidos em ${mL(S.m)} ou na nossa. Limites editáveis em Desempenho.`,
    card("Por papel",t.html,{tb:t.id,info:"Ordem: monitorado, DL/EBITDA acima do limite 2, spread alto, limite 1; depois o total em R$. Quem carrega: 3 maiores posições em % PL (hover: até 15, com R$ e retorno 12M). Clique no papel: gaveta com todos os detentores."}),rng)}
// gaveta do fundo: posições mais arriscadas
function rkDr(L){const s=snap(S.m),sc=spCut(s),o=riskOf(L,sc.v),rp=rPos(L,sc.v);if(!o.tot)return"";
  const t=tabela([{k:"nome",t:"Papel",l:1,f:(v,y)=>aL(y.ai)},{k:"why",t:"Por quê",l:1,f:v=>`<span class="warn">${esc(v)}</span>`},{k:"p",t:"Posição",u:"(% PL)",f:v=>pc(v)},{k:"lev",t:"DL/EBITDA",u:"(x)",f:(v,r)=>r.neg?"neg.":xx(v)+(r.ls=="ref"?" <small class=\"mu\">ref</small>":"")},{k:"sp",t:"Spread",u:"(CDI+)",f:fSp},{k:"du",t:"Duration",u:"(anos)",f:fDu}],rp,{name:"posicoes_arriscadas",max:10});
  return ds("Posições mais arriscadas",`<div class="kpis">${kpS("DL/EBITDA pond. c/ ref",xx(o.lev),pc(o.levc)+" do book com indicador",1)}${kpS(`> ${br(S.rk.l2,1)}x`,pc(o.p4),`> ${br(S.rk.l1,1)}x: ${pc(o.p3)} PL`)}${kpS("Spread alto",pc(o.phs),esc(sc.t))}${kpS("Sem demonstr.",pc(o.pnf),"% PL")}${kpS("Top 5 emissores",pc(o.t5,1),"% book")}</div>`+
    (rp.length?t.html:'<p class="empty">Nenhuma posição acima dos limites.</p>'))}
// Dados e método: referência pública
function secRef(num){const R=D.REF;if(!R)return sec("x-ref",num,"Referência pública (ref/)","",'<p class="empty">Arquivo gerado sem a pasta ref/: visões de risco usam só o DL/EBITDA do painel.</p>',"");
  const m=R.mudancas||{},c=R.checagem||{},dts=Object.values(R.origem||{}).map(x=>String(x).split(" ")[1]).filter(Boolean).sort(),dt=dts.at(-1)||"";
  const take=`Referência: atualizada em <b>${dBR(dt)}</b> · mudanças desde a última${m.data?` (lidas em ${dBR(m.data)})`:""}: <b>${m.n_novas||0}</b> novas debêntures, <b>${m.n_lev||0}</b> DL/EBITDA alterados.`;
  const tl=tabela([{k:"n",t:"Emissor",l:1},{k:"c",t:"CNPJ",l:1},{k:"a",t:"Antes",u:"(x)",f:(v,r)=>xx(v)+` <span class="mu">${esc(r.pa||"")}</span>`},{k:"b",t:"Agora",u:"(x)",f:(v,r)=>xx(v)+` <span class="mu">${esc(r.pb||"")}</span>`},{k:"d",t:"Δ",u:"(x)",f:v=>ok(v)?sg(v,2):"—"}],
    (m.lev||[]).map(([c_,n,a,pa,b,pb])=>({n,c:cnpjF(c_),a,pa,b,pb,d:ok(a)&&ok(b)?b-a:null})),{name:"ref_dl_ebitda_alterados",max:10});
  const tn=tabela([{k:"c",t:"Debênture",l:1,f:v=>AC.has(v)?aL(AC.get(v).i):esc(v)},{k:"e",t:"Emissor",l:1}],(m.novas||[]).map(([c_,e])=>({c:c_,e})),{name:"ref_novas_debentures",max:10});
  const s=snap(S.m),T={p:0,r:0,x:0};s.val.forEach(x=>x.h.L.forEach(([ai,p])=>{if(!(p>0))return;const a=A[ai],li=levInfo(a);if(li.src=="painel")T.p+=p;else if(ok(li.v)||li.neg)T.r+=p;else T.x+=p}));const tt=T.p+T.r+T.x;
  const li=[[c.dia?dBR(c.dia):"—","checagem diária: "+(c.resultado||c.pulada||"—")+" (no máximo 1 por dia, em segundo plano; sem rede pula e mantém a referência)"],
    ...Object.entries(R.origem||{}).map(([k,v])=>[esc(v),k]),
    [tt?pc(T.p/tt*100,0)+" · "+pc(T.r/tt*100,0)+" · "+pc(T.x/tt*100,0):"—",`do book dos ${PE(1)} válidos em ${mL(S.m)} com DL/EBITDA do painel · só da referência · sem indicador`],
    [RK.dt?dBR(RK.dt):"—","data das cotas da referência (retorno dos fundos sem cota no arquivo)"]];
  return sec("x-ref",num,"Referência pública (ref/)",take,`<ul class="lst">${li.map(([n,t])=>`<li><span class="n" style="min-width:130px;text-align:left">${n}</span><span>${esc(t)}</span></li>`).join("")}</ul>`+
    `<div class="g2 eq" style="margin-top:16px">${card("DL/EBITDA alterados",tl.html,{tb:tl.id,info:`Emissores cujo DL/EBITDA mudou ≥ 0,1x (ou passou a ter/deixou de ter) desde a leitura anterior da referência${m.anterior?" ("+dBR(m.anterior)+")":""}.`})}${card("Novas debêntures",tn.html,{tb:tn.id,info:"Códigos que entraram na referência desde a leitura anterior (SND)."})}</div>`+
    `<p class="foot">Pasta ref/ ao lado do script (SND, B3, CVM, ANBIMA públicos; regras em ref/REGRAS_*.md). Atualizar: python ref/atualizar_referencia.py (incremental) ou --full. A checagem diária grava o delta em cache/ref, nunca no repo.</p>`,"")}
document.addEventListener("click",e=>{const t=e.target.closest("[data-rkj],[data-rkrst]");if(!t)return;if(t.dataset.rkj){S.rk.j=t.dataset.rkj;LS("rk",S.rk)}else{S.rk={...RKD};LS("rk",null)}go()});
document.addEventListener("change",e=>{const t=e.target;if(!t.matches?.("[data-rk]"))return;const k=t.dataset.rk;let v=t.value;
  if(k=="l1"||k=="l2"){v=parseFloat(String(v).replace(",","."));if(!isFinite(v)||v<0){t.value=br(S.rk[k],1);return}}
  if(k=="sp"&&String(v).trim()&&!isFinite(parseFloat(String(v).replace(",",".")))){t.value=S.rk.sp||"";return}
  S.rk[k]=v;if(S.rk.l2<S.rk.l1)[S.rk.l1,S.rk.l2]=[S.rk.l2,S.rk.l1];LS("rk",S.rk);go()});
// ================= 5 · CRÉDITO E MONITORADOS =================
// por CNPJ emissor; respeita os filtros; sem filtro inclui códigos monitorados sem carteira
function qualidadeEmissores(scope,missing){const G=new Map(),W=S.watch,assets=new Map(A.filter(okA).map(a=>[a.c,a]));if(!fOn())W.forEach(c=>{if(!assets.has(c))assets.set(c,{c,g:""})});
  assets.forEach(a=>{const parts=/^sem codigo/i.test(a.c)?[a.c]:a.c.split("/").map(c=>c.trim()),mon=parts.some(c=>W.has(c));if(scope=="watch"&&!mon||scope=="other"&&mon)return;
    const cnpj=CR.assets?.[a.c]||"",rec=CR.issuers?.[cnpj],av=ok(rec?.value);if(missing&&av)return;const key=cnpj||"sem-cnpj:"+a.c;
    if(!G.has(key))G.set(key,{cnpj,iss:new Set(),grp:new Set(),cods:new Set(),mon:new Set(),al:new Set(),status:av?"Sim":cnpj?"Não":CR.assetIssues?.[a.c]||"CNPJ não identificado",value:av?rec.value:null,date:rec?.date||""});
    const r=G.get(key),nm=CR.issuerNames?.[a.c];if(nm)r.iss.add(nm);if(a.g)r.grp.add(a.g);(rec?.alerts||[]).forEach(m=>r.al.add(m));if(rec?.reason)r.al.add(rec.reason);
    if(!av)r.al.add(rec?.reason||(r.status=="Não"?"DL/EBITDA indisponível":r.status));if(CR.assetIssues?.[a.c])r.al.add(CR.assetIssues[a.c]);parts.forEach(c=>{r.cods.add(c);if(W.has(c))r.mon.add(c)})});
  const tx=v=>[...v].sort(cmpS).join(" | ");return[...G.values()].map(r=>({...r,gl:[...r.grp].sort(cmpS),alL:[...r.al].sort(cmpS),cnpjF:cnpjF(r.cnpj),iss:tx(r.iss),grp:tx(r.grp),cods:tx(r.cods),mon:tx(r.mon),al:tx(r.al)})).sort((a,b)=>a.iss.localeCompare(b.iss)||a.cnpj.localeCompare(b.cnpj))}
// alerta compacto: ponto colorido (vermelho = ALERTA, âmbar = atenção/dado faltando, cinza = informativo) + 1–3 palavras; texto inteiro no hover e na gaveta
function alK(t){t=String(t||"");const m=t.match(/:\s*([^=:]+?)\s*=/),met=m?m[1].replace(/\s+(trimestral|anual|LTM|YTD)\b.*$/i,"").split(/\s+/).slice(0,3).join(" ").slice(0,18).trim():"régua";
  if(/^ALERTA/i.test(t))return[met,2];if(/^ATEN/i.test(t))return[met,1];if(/^Régua não avaliada/i.test(t))return["régua n/a",0];if(/CNPJ/i.test(t))return["CNPJ",1];if(/SND/.test(t))return["SND",1];
  if(/individua/i.test(t))return["individual",0];if(/EBITDA|DL\/|alavanc|D&A|DFC|DFP|ITR/i.test(t))return["DL/EBITDA",1];return[t.split(/[\s:;,.]+/).slice(0,2).join(" ").slice(0,16)||"aviso",1]}
function alM(L,g){L=(L||[]).filter(Boolean);if(!L.length)return"";const K=new Map();L.forEach(t=>{const [k,sv]=alK(t);K.set(k,Math.max(K.get(k)??0,sv))});const ks=[...K].sort((a,b)=>b[1]-a[1]),sv=ks[0][1];
  const n2=ks.length>1&&(ks[0][0]+ks[1][0]).length<=15?2:1,tx=ks.slice(0,n2).map(x=>x[0]).join(" · ")+(ks.length>n2?` <small>+${ks.length-n2}</small>`:""),tt=esc(L.join("\n"))+(g?"\n(clique: gaveta do grupo)":"");
  return g?`<a class="lk alm s${sv}" data-g="${esc(g)}" title="${tt}"><i></i>${tx}</a>`:`<span class="alm s${sv}" title="${tt}"><i></i>${tx}</span>`}
const levC=c=>{const r=CR.issuers?.[CR.assets?.[c]];return ok(r?.value)?r.value:null};
function tabCred(){const s=snap(S.m),rng=baseTxt(s);
  // 01 emissores
  const ir=qualidadeEmissores(S.crs,S.crsMiss),cv=ir.filter(r=>ok(r.value)).length;
  const te=tabela([{k:"iss",t:"Emissor",l:1},{k:"cnpjF",t:"CNPJ",l:1},{k:"cnpj",t:"CNPJ (só números)",l:1,hide:1},{k:"grp",t:"Grupo",l:1,f:(v,r)=>r.gl.length?r.gl.map(g=>GR.has(g)?gL(g):esc(g)).join(", "):"—"},{k:"cods",t:"Debêntures",l:1,f:v=>`<span title="${esc(v)}">${esc(v)}</span>`},{k:"mon",t:"Monitoradas",l:1},
    {k:"status",t:"DL/EBITDA disponível",l:1,f:v=>v=="Sim"?"Sim":`<span class="warn">${esc(v)}</span>`},{k:"value",t:"DL/EBITDA",u:"(x)",f:xx},{k:"date",t:"Data financeira",f:dBR},{k:"al",t:"Alertas",l:1,f:(v,r)=>alM(r.alL,r.gl.find(g=>GR.has(g))),tip:"Ponto vermelho = ALERTA da régua; âmbar = atenção ou dado faltando; cinza = informativo. Texto inteiro no hover, no CSV e na gaveta do grupo."}],ir,{name:"emissores_credito",max:S.n.emi??15});
  const tools=`<select class="sel" id="crs">${[["all","Todas"],["watch","Monitoradas / estressadas"],["other","Não monitoradas"]].map(([k,t])=>`<option value="${k}" ${S.crs==k?"selected":""}>${t}</option>`).join("")}</select><label class="mu"><input type="checkbox" id="crsm" ${S.crsMiss?"checked":""}> só sem DL/EBITDA</label><button class="btn sm" data-csvs title="Emissor, Debêntures, Grupo, CNPJ, CNPJ formatado, DL/EBITDA, Alertas">CSV simples</button>`;
  const s1=sec("k-emi","01","Emissores e DL/EBITDA",`DL/EBITDA disponível em <b>${cv}</b> de ${ir.length} emissores (CVM DFP/ITR)${fOn()?" no filtro":""}.`,card("Por CNPJ emissor",te.html,{tb:te.id,tools,info:"Por CNPJ, sem agrupar pelo grupo econômico. Respeita os filtros; sem filtro, inclui códigos monitorados sem carteira. Disponível = DL/EBITDA numérico. DL = 2.01.04 + 2.02.01 − 1.01.01; EBITDA LTM = DRE 3.05 + D&A (DFC). Indicador vigente na data base."}),"CVM pública");
  // 02 monitorados: carteiras do universo no mês escolhido
  const W=S.watch,hold=[],byA=new Map();
  s.val.forEach(x=>{const G=aggOf(x.h.L,KF.ativo),tot=sum([...G.values()].filter(p=>p>0));G.forEach((p,ai)=>{if(!(p>0))return;const a=A[ai];(byA.get(ai)||byA.set(ai,new Set()).get(ai)).add(x.f.i);
    hold.push({f:x.f,n:nmC(x.f),ai,c:a.c,g:a.g,iss:CR.issuerNames?.[a.c]||"",s:a.s,p,bk:tot>0?p/tot*100:null,sp:a.sp,du:a.du,fl:a.fl,lev:levOf(a),mon:isSt(a)})})});
  const known=new Set(A.flatMap(a=>a.c.split("/").map(c=>c.trim().toUpperCase()))),fora=[...W].filter(c=>!known.has(c)).sort();
  const cods=new Set([...byA.keys()]);A.forEach(a=>{if(isSt(a)&&okA(a))cods.add(a.i)});
  const rowsA=[...cods].map(ai=>{const a=A[ai];return{ai,c:a.c,g:a.g,iss:CR.issuerNames?.[a.c]||"",s:a.s,nh:byA.get(ai)?.size||0,sp:a.sp,du:a.du,fl:a.fl,lev:levOf(a),mon:isSt(a)}})
    .concat(fOn()?[]:fora.map(c=>({ai:null,c,g:"",iss:CR.issuerNames?.[c]||"",s:"",nh:0,sp:null,du:null,fl:"",lev:levC(c),mon:true})));
  const esc_=r=>(S.crA=="watch"?r.mon:S.crA=="other"?!r.mon:true)&&(!S.crMiss||!ok(r.lev));
  const vA=rowsA.filter(esc_).sort((a,b)=>b.nh-a.nh||a.c.localeCompare(b.c)),vH=hold.filter(esc_).sort((a,b)=>a.c.localeCompare(b.c)||b.p-a.p);
  const wr=rowsA.filter(r=>r.mon),wc=wr.filter(r=>ok(r.lev)).length;
  const tA=tabela([{k:"c",t:"Ativo",l:1,f:(v,r)=>r.ai!=null?aL(r.ai):esc(v)+' <span class="mu">(sem carteira)</span>'},{k:"g",t:"Grupo",l:1,f:v=>v?gL(v):"—"},{k:"iss",t:"Emissor",l:1},{k:"s",t:"Setor",l:1},{k:"nh",t:"# "+PE(1)+" detentores"},
    {k:"sp",t:"Spread",u:"(CDI+ % a.a.)",f:fSp},{k:"du",t:"Duration",u:"(anos)",f:fDu},{k:"lev",t:"DL/EBITDA",u:"(x)",f:xx}],vA,{name:"ativos_monitorados",max:S.n.mon??15});
  const tH=tabela([{k:"n",t:"Fundo",l:1,f:(v,r)=>fL(r.f)},{k:"c",t:"Ativo",l:1,f:(v,r)=>aL(r.ai)},{k:"g",t:"Grupo",l:1,f:v=>gL(v)},{k:"iss",t:"Emissor",l:1},{k:"p",t:"Posição",u:"(% PL)",f:v=>pc(v)},{k:"bk",t:"Book",u:"(% deb.)",f:v=>pc(v)},
    {k:"sp",t:"Spread",u:"(CDI+ % a.a.)",f:fSp},{k:"du",t:"Duration",u:"(anos)",f:fDu},{k:"lev",t:"DL/EBITDA",u:"(x)",f:xx}],vH,{name:"quem_detem",max:S.n.hold??15});
  const ctl=`<div class="ctl"><b>Ativos</b> <select class="sel" id="cra">${[["watch","Monitorados"],["other","Restante do book"],["all","Todo o book + monitorados"]].map(([k,t])=>`<option value="${k}" ${S.crA==k?"selected":""}>${t}</option>`).join("")}</select>
    <label><input type="checkbox" id="cram" ${S.crMiss?"checked":""}> só emissores sem DL/EBITDA</label><span>· vale para as duas tabelas</span></div>`;
  const lista=card("Lista de monitorados",`<textarea class="wl" id="wl">${esc([...W].join(" "))}</textarea><div class="ctl" style="margin-top:8px"><button class="btn" id="wlok">Aplicar</button><button class="btn" id="wlexp">Exportar JSON</button><button class="btn" id="wlrst">Voltar à lista do arquivo</button><span id="wlmsg" class="warn"></span></div>`,
    {info:"Códigos B3 separados por espaço, vírgula ou quebra de linha. Vale nesta página (guardada no navegador). Para as próximas gerações, substitua peers/configuracoes/ativos_monitorados.json pelo JSON exportado."});
  const s2=sec("k-mon","02","Ativos monitorados",`<b>${W.size}</b> códigos monitorados; DL/EBITDA disponível em <b>${wc}/${wr.length}</b> (${wr.length?pc(wc/wr.length*100,0):"—"}); <b>${vA.length}</b> ativos exibidos com <b>${vH.length}</b> posições de ${PE(1)} em ${mL(S.m)}.`,
    ctl+card("Ativos e emissores",tA.html,{tb:tA.id,info:"Contagem por ticker, sem duplicar por fundo detentor; inclui códigos monitorados sem posição. Indicadores atuais (data base); não são o retorno histórico destes ativos."})+
    card("Quem detém cada ativo exibido",tH.html,{tb:tH.id,info:"Carteiras dos "+PE(1)+" válidos em "+mL(S.m)+" (inclusive fora do Top 10 de Desempenho). Book = % do book positivo de debêntures do fundo."})+
    (fora.length?`<p class="foot">⚠ Ativos fora das carteiras carregadas: ${esc(fora.join(", "))}.</p>`:"")+lista,rng);
  return s1+s2+secCarrega("03")}
// ================= 6 · DADOS E MÉTODO =================
function tabDados(){const s=snap(S.m),rng=baseTxt(s),mm=S.m<0?NM-1:S.m;
  // 01 notas: avisos por ativo com R$ nos nossos e no universo
  const Ex=new Map(),add=(L,pl,k)=>L.forEach(([ai,p])=>{const e=Ex.get(ai)||Ex.set(ai,{n:0,fp:0,fn:0}).get(ai);e.n++;e[k]+=p/100*(pl||0)/1e6});
  s.per.forEach(x=>add(x.h.L,x.h.pl,"fn"));s.val.forEach(x=>add(x.h.L,x.h.pl,"fp"));
  const tp=sum([...Ex.values()],e=>e.fp),tn=sum([...Ex.values()],e=>e.fn);
  const av=[...Ex].filter(([ai])=>A[ai].fl).map(([ai,e])=>({ai,nome:A[ai].l,fl:A[ai].fl,g:A[ai].g,s:A[ai].s,...e})).sort((a,b)=>b.fp+b.fn-a.fp-a.fn);
  const RS=[["sem classificação",/sem classifica/],["sem código (CVM/SND)",/sem código/],["ticker composto",/composto/],["confidencial",/confidencial/],["sem marcação",/sem marcação/],["ANBIMA sem taxa (só % par)",/ANBIMA sem taxa/],
    ["taxa de emissão",/emissão/],["duration = prazo",/dur=prazo/],["sem spread",/sem spread/],["spread via view",/view/],["spread extremo",/spread >/],["marcação defasada",/marcação de /],["sem duration",/sem duration/]]
    .map(([n,re])=>{const R=av.filter(r=>re.test(r.fl));return{n,q:R.length,fp:sum(R,r=>r.fp),fn:sum(R,r=>r.fn),pp:tp?sum(R,r=>r.fp)/tp*100:null,pn:tn?sum(R,r=>r.fn)/tn*100:null}}).filter(r=>r.q);
  const plA=NOS.filter(f=>S.fs.has(f.i)).reduce((n,f)=>n+[...(D.FD?.[f.i]||"")].filter((c,d)=>c=="1"&&!(D.NPL?.[f.i]?.[d]>0)).length,0),v=D.Q?.val||{};
  const chk=[[phNull,"posições de peers com % PL nulo (descartadas)"],[s.inv.length,`fundos em quarentena em ${mL(S.m)} (nunca contam zero)`],[s.miss.length,`fundos sem carteira em ${mL(S.m)}`],
    [br(CONF[mm],1)+"%",`do financeiro dos peers em ${mBR(MS[mm])} está confidencial`],[plA,"dias com PL ausente nos nossos selecionados (consolidado vira média simples)"],
    [(()=>{const v=s.val.map(x=>D.PU_NA?.[x.f.i]?.[x.h.m]).filter(ok);return v.length?br(mean(v),1)+"%":"—"})(),`do PL dos ${PE(1)} válidos (média) em cotas de fundos sem CDA, não abertas no look-through (FIDC/FII/FIAGRO) em ${mL(S.m)}; explica % PL em debêntures baixo`],
    [v.n?`${br(v.med,1)} bps`:"—",`smell test spread DI+ (fluxo B3 × ANBIMA): mediana em ${v.n||0} ativos, máx ${br(v.max,1)} bps · mercado ANBIMA de ${dBR(D.dmkt)}`]];
  const t1=tabela([{k:"n",t:"Problema",l:1},{k:"q",t:"# papéis"},{k:"fp",t:PE(),u:"(R$ mm)",f:v=>br(v,1)},{k:"pp",t:PE(),u:"(% R$)",f:v=>pc(v)},{k:"fn",t:"Nossos",u:"(R$ mm)",f:v=>br(v,1)},{k:"pn",t:"Nossos",u:"(% R$)",f:v=>pc(v)}],RS,{name:"avisos_resumo"});
  const t2=tabela([{k:"nome",t:"Papel",l:1,f:(v,r)=>aL(r.ai)},{k:"fl",t:"Avisos",l:1,f:v=>`<span class="warn">${esc(v)}</span>`},{k:"g",t:"Grupo",l:1,f:v=>gL(v)},{k:"s",t:"Setor",l:1},{k:"n",t:"# fundos"},{k:"fp",t:PE(),u:"(R$ mm)",f:v=>br(v,1)},{k:"fn",t:"Nossos",u:"(R$ mm)",f:v=>br(v,1)}],av,{name:"ativos_aviso",max:15});
  const s1=sec("x-notas","01","Notas de dados",`<b>${av.length}</b> papéis com aviso na foto atual; <b>${s.inv.length}</b> fundos em quarentena.`,
    `<ul class="lst">${chk.map(([n,t])=>`<li><span class="n">${esc(String(n))}</span><span>${esc(t)}</span></li>`).join("")}</ul><div class="g2 eq" style="margin-top:16px">${card("Resumo dos avisos",t1.html,{tb:t1.id})}${card("Papéis com aviso",t2.html,{tb:t2.id})}</div>`,rng);
  // 02 cobertura (seleção, mês e filtros) e quarentena
  const U=peersOn(),mer=S.u=="mercado",cob=mer?(D.Qm||[]).map(r=>({m:r[0],n:r[1],fin:r[2],sem:r[3],av:r[4]})):MS.map((mes,m)=>{let pr=0,n=0,q=0,fl=0,fin=0,sem=0;const avs=[];U.forEach(f=>{const h=hP(f.i,m);
      if(!h||h.inv){avs.push(nmC(f)+": "+(h?.inv?"quarentena":D.PC?.[f.i]?.[m]=="missing_pl"?"PL ausente":"carteira ausente"));if(h){pr++;q++}return}pr++;n++;if(h.L.some(([ai])=>okA(A[ai])))fl++;
      h.L.forEach(([ai,p])=>{const v=p/100*(h.pl||0);fin+=v;if(/^sem codigo/i.test(A[ai].c))sem+=v})});
      return{m:mes,sel:U.length,pr,n,q,x:U.length-pr,fl,fin:n?fin/1e9:null,sem:fin?sem/fin*100:null,conf:CONF[m],av:avs.join(" | ")}}).reverse();
  const tc=tabela(mer?[{k:"m",t:"Mês",l:1,f:mBR},{k:"n",t:"Fundos presentes"},{k:"fin",t:"Financeiro válido",u:"(R$ bi)",f:v=>br(v,2)},{k:"sem",t:"Sem código",u:"(%)",f:v=>pc(v,2)},{k:"av",t:"Cobertura / quarentena",l:1,wr:1}]:
    [{k:"m",t:"Mês",l:1,f:mBR},{k:"sel",t:"Selecionados"},{k:"pr",t:"Presentes"},{k:"n",t:"Válidos",u:"(denominador)"},{k:"q",t:"Quarentena"},{k:"x",t:"Sem carteira"},{k:"fl",t:"Válidos com ativos filtrados",tip:"Válidos com pelo menos uma posição nos setores/grupos/tickers filtrados"},
     {k:"fin",t:"Financeiro válido",u:"(R$ bi)",f:v=>br(v,2)},{k:"conf",t:"Confidencial",u:"(%)",f:v=>pc(v,1)},{k:"sem",t:"Sem código",u:"(%)",f:v=>pc(v,2)},{k:"av",t:"Sem carteira / quarentena",l:1,wr:1}],cob,{name:"cobertura_cvm"});
  const qr=[];U.forEach(f=>MS.forEach((mes,m)=>{const q=qP(f.i,m);if(q)qr.push({n:nmC(f),m:mes,r:q.reason||"",src:(q.sources||[]).map(x=>x.cnpj+": "+x.reason).join(" | "),pl:q.pl,dir:q.direct_fin,safe:q.safe_fin})}));
  const tq=tabela([{k:"n",t:"Fundo",l:1},{k:"m",t:"Mês",l:1,f:mBR},{k:"r",t:"Motivo",l:1},{k:"src",t:"CNPJ de origem",l:1},{k:"pl",t:"PL publicado",u:"(R$ mm)",f:v=>ok(v)?br(v/1e6,2):"—"},{k:"dir",t:"Deb. diretas",u:"(R$ mm)",f:v=>ok(v)?br(v/1e6,2):"—"},{k:"safe",t:"Componente seguro",u:"(R$ mm, não é total)",f:v=>ok(v)?br(v/1e6,2):"—"}],qr,{name:"quarentena",max:15});
  const s2=sec("x-cob","02","Cobertura CVM e quarentena",`${PE()} válidos em ${mL(S.m)}: <b>${s.val.length}</b> de ${U.length}${s.inv.length?`; <b>${s.inv.length}</b> em quarentena`:""}${s.miss.length?`; <b>${s.miss.length}</b> sem carteira`:""}.`,
    card("Cobertura por mês",tc.html,{tb:tc.id,info:"Médias usam só fundos-mês válidos; ausência do papel em fundo válido = 0; carteira ausente ou quarentena nunca = 0. Grupos de peers: união de CNPJs, sem duplicar fundos. Filtros não recuperam um total incompleto."})+
    (mer?`<p class="foot">Universo: FICs do cadastro CVM e masters FIF não-FIC investidos por FICs, conforme as cotas do mês. Classificação pelo cadastro atual; não certifica o cadastro histórico.${D.MU?.warning?" "+esc(D.MU.warning):""}</p>`:"")+
    (qr.length?card("Quarentena (fundo × mês)",tq.html,{tb:tq.id,info:"% PL e financeiro total indisponíveis. Fundos continuam visíveis; PL publicado não é substituído; componentes diretos/seguros são só diagnóstico, não exposição completa."}):""),rng);
  // 03 grupos de peers
  const nm=new Map(FIX.map(f=>[f.c,f])),gp=PGK.flatMap(g=>PG[g].map(c=>{const k=String(c).replace(/\D/g,"");return{g,f:nm.get(k),n:nmC(nm.get(k)),k,c:cnpjF(k)}})).sort((a,b)=>cmpS(a.g,b.g)||cmpS(a.n,b.n));
  const tgp=tabela([{k:"g",t:"Fundo de referência",l:1},{k:"n",t:"Peer",l:1,f:(v,r)=>fL(r.f)},{k:"k",t:"CNPJ (só números)",l:1},{k:"c",t:"CNPJ formatado",l:1}],gp,{name:"grupos_de_peers",max:15});
  const s3=sec("x-pg","03","Grupos de peers",`${PGK.map(g=>`<b>${esc(g)}</b>: ${PG[g].length}`).join(" · ")} peers aprovados (${gp.length} vínculos).`,card("Vínculos",tgp.html,{tb:tgp.id,info:"Lista completa dos grupos aprovados, independente dos filtros. Um peer pode pertencer a mais de um fundo."}),"");
  // 04 grupos econômicos e setores
  const ge=[...GR].map(([g,as])=>({g,as:as.filter(okA)})).filter(x=>x.as.length).map(({g,as})=>({g,s:[...new Set(as.map(a=>a.s))].sort(cmpS).join(" | "),n:as.length,na:as.filter(a=>a.fl).length,iss:[...new Set(as.map(a=>CR.issuerNames?.[a.c]).filter(Boolean))].length})).sort((a,b)=>cmpS(a.g,b.g));
  const tge=tabela([{k:"g",t:"Grupo econômico",l:1,f:v=>gL(v)},{k:"s",t:"Setor(es)",l:1},{k:"n",t:"# debêntures"},{k:"na",t:"# com aviso"},{k:"iss",t:"# emissores"}],ge,{name:"grupos_setores",max:15});
  const mp=A.filter(okA).sort((a,b)=>cmpS(a.g,b.g)||cmpS(a.s,b.s)||cmpS(a.c,b.c)).map(a=>({ai:a.i,c:a.c,g:a.g,s:a.s,fl:a.fl,iss:CR.issuerNames?.[a.c]||""}));
  const tm=tabela([{k:"c",t:"Debênture",l:1,f:(v,r)=>aL(r.ai)},{k:"iss",t:"Emissor",l:1},{k:"g",t:"Grupo econômico",l:1,f:v=>gL(v)},{k:"s",t:"Setor",l:1},{k:"fl",t:"Avisos",l:1,f:v=>v?`<span class="warn">${esc(v)}</span>`:""}],mp,{name:"mapeamento_grupos",max:15});
  const s4=sec("x-map","04","Grupos econômicos e mapeamento",`${mp.length} debêntures em ${ge.length} grupos${fOn()?" (no filtro)":""}; todo o histórico disponível.`,`<div class="g2 eq">${card("Grupos econômicos e setores",tge.html,{tb:tge.id,info:"Clique no grupo para ver as debêntures dele. Respeita os filtros de setor, grupo e ticker."})}${card("Debêntures por grupo",tm.html,{tb:tm.id,info:"Mapeamento completo papel → emissor → grupo → setor; o CSV tem todas."})}</div>`,"");
  // 05 como calculamos
  const g0=linhas(s,"grupo","pct").filter(r=>!r.ni&&ok(r.dl)).sort((a,b)=>Math.abs(b.dl)-Math.abs(a.dl))[0];
  const como=[["% PL","perc_nav × 100 (look-through dos nossos via SQL; dos peers via CDA BLC até 10 níveis, sem abrir FIDC/FII/FIAGRO)."],["R$ mm","% PL / 100 × PL do fundo (métrica R$ no topo); nossos consolidados = soma dos fundos."],["Média dos "+PE(1),"Σ % PL / nº de fundos válidos (zeros incluídos). Mediana e P75 também com zeros."+(g0?` Ex.: ${g0.k}: nós ${br(g0.ref,2)} − ${PE(1)} ${br(g0.med,2)} = ${sg(g0.dl,2)} p.p.`:"")],
    ["Consolidado","Vários fundos nossos: Σ (% PL × PL) / Σ PL, i.e. Σ R$ / Σ PL."],["Filtros","Setores, grupos e tickers recortam o universo antes de qualquer conta (KPIs, tabelas, concentração, evolução, crédito); as gavetas mostram o item inteiro."],
    ["Concentração","fatia = exposição do grupo / book identificado; HHI = Σ fatia² × 10.000; sem confidencial, sem classificação, sem código e ticker composto."],
    ["Spread / duration","Ponderados por % PL; spread CDI+ ANBIMA (ou convertido via curva), duration Macaulay DU/252. Taxa de emissão e prazo até o vencimento só com 'incluir aproximados'. Snapshot da data base."],
    ["Active share","½ Σ |w_peer − w_nós| com pesos normalizados no book de debêntures (0 = igual, 1 = nada em comum); overlap = Σ min(w)."],
    ["Desempenho","Cota CVM líquida (INF_DIARIO, nossos e peers pela mesma fonte), sem interpolação; só datas comuns entre fundos que cobrem a janela; vol = desvio dos log-retornos × √252; % CDI = retorno / CDI do período; CDI+ = ((1+r)/(1+CDI))^(252/du) − 1."],
    ["Estressados","Lista editável de ativos monitorados. % PL = soma das exposições; % book deb. = essa soma / book positivo de debêntures (inclui exposição via cotas)."]];
  const s5=sec("x-como","05","Como calculamos","",`<ul class="lst">${como.map(([a,b])=>`<li><span class="n" style="min-width:130px;text-align:left">${esc(a)}</span><span>${esc(b)}</span></li>`).join("")}</ul><p class="foot">Escopo: DEB + DEBIN (a CVM não separa incentivada).</p>`,"");
  const wr=[...(CR.warnings||[]),...(D.EQ?.warnings||[]),...Object.values(D.FONTES||{}).map(f=>f?.warning).filter(Boolean),D.MU?.warning].filter(Boolean);
  const s6=sec("x-fon","06","Fontes e avisos",`Gerado em ${esc(D.gerado||"—")}; marcação ANBIMA de ${dBR(D.dmkt)}; nossos ${dBR(DT[0])}–${dBR(DT[ND-1])}; CVM ${mBR(MS[0])}–${mBR(MS[NM-1])}.`,
    `<ul class="lst">${wr.map(w=>`<li><span class="flag">⚠</span><span>${esc(String(w).replace(/\s*\(cache [^)]*\)/g,""))}</span></li>`).join("")||"<li>Sem avisos.</li>"}</ul>`,"");
  return s1+s2+s3+s4+s5+s6+secRef("07")}
// ================= GAVETA (papel, grupo, fundo) =================
const DR={on:false,type:null,key:null,list:[],stack:[]};
function openD(t,k,list){if(k==null||(t=="a"&&!A[k])||(t=="p"&&!F[k])||(t=="g"&&!GR.has(k)))return;if(DR.on&&(DR.type!=t||DR.key!=k))DR.stack.push({type:DR.type,key:DR.key});if(!DR.on)DR.stack=[];if(list)DR.list=list;DR.type=t;DR.key=k;DR.on=true;drawer()}
function closeDR(){DR.on=false;DR.stack=[];const el=$("#drw");el.classList.remove("on");$("#dim").classList.remove("on");setTimeout(()=>{if(!DR.on){purge(el);el.innerHTML="";gcTB()}},200);hashSet()}
function drawer(){const el=$("#drw");purge(el);CH=[];try{el.innerHTML=({a:drA,g:drG,p:drP})[DR.type](DR.key)}catch(err){console.error(err);el.innerHTML=`<p class="neg">Erro: ${esc(err.message)}</p><button class="btn" data-dclose>Fechar</button>`}
  el.classList.add("on");$("#dim").classList.add("on");el.scrollTop=0;arm();gcTB();setTimeout(()=>fitT(el),220);hashSet();el.focus()}
const dHead=(eb,t,sub,chips)=>`<div class="dh"><div style="min-width:0">${DR.stack.length?`<span class="back" data-back>‹ voltar</span> · `:""}<span class="eb" style="display:inline-flex;cursor:default">${eb}</span><h2>${t}</h2><div class="mu">${sub}</div></div>
  <div class="nav">${DR.list.length>1?`<button class="btn" data-dnav="-1" title="Anterior (←)">‹</button><button class="btn" data-dnav="1" title="Próximo (→)">›</button>`:""}<button class="btn" data-dclose title="Fechar (Esc)">✕</button></div></div><div style="margin-top:10px">${chips}</div>`;
const kpS=(l,v,s,p)=>`<div class="kpi${p?" p":""}"><div class="l">${l}</div><div class="v" style="font-size:20px">${v}</div><div class="s">${s||""}</div></div>`;
const ds=(t,b)=>`<div class="ds"><h4>${t}</h4>${b}</div>`;
const chip=(t,c="")=>`<span class="chip ${c}">${t}</span>`;
function holdAt(L,pred){let s=0;for(const [ai,p] of L)if(pred(A[ai]))s+=p;return s}
function drA(ai){const a=A[ai],s=snap(S.m,{raw:1}),pv=S.m>0?snap(S.m-1,{raw:1}):null,{c:cn,r:ir}=issOf(a),lev=ok(ir?.value)?ir.value:null,P=x=>x.i==ai;
  const fonte=a.dt?"ANBIMA "+dBR(a.dt):/emissão/.test(a.fl)?"taxa de emissão":"sem marcação";
  const chips=chip("Grupo "+gL(a.g))+chip(esc(a.s))+(a.ix?chip(esc(a.ix)):"")+(a.v?chip("venc. "+dBR(a.v)):"")+chip(esc(fonte),a.dt?"":"w")+(isSt(a)?chip("monitorado","w"):"")+(a.ni?chip("não identificado: fora dos rankings","w"):"");
  const h=dHead("Papel",esc(a.l),`${esc(CR.issuerNames?.[a.c]||"")}${cn?" · "+cnpjF(cn):""} · ${esc(a.c)}`,chips);
  const k=`<div class="kpis" style="margin-top:14px">${kpS("Taxa indicativa",esc(a.tx||"—"),a.dt?"ANBIMA "+dBR(a.dt):"",1)}${kpS("Spread",ok(a.sp)?"CDI+ "+br(a.sp,2):"—","% a.a."+(a.src?" · "+esc(a.src):"")+(/emissão/.test(a.fl)?" · aproximado":""))}${kpS("Duration",br(a.du,2),"anos"+(/dur=prazo/.test(a.fl)?" · prazo, não duration":""))}${kpS("% PU par",br(a.par,2),ok(a.par)&&!ok(a.sp)&&/ANBIMA sem taxa/.test(a.fl)?"marcado por % PU par":"")}${kpS("DL/EBITDA",xx(lev),ir?.date?"emissor · "+dBR(ir.date):"emissor")}</div>`;
  // quem tem (mesmo mês CVM): nossos primeiro, depois universo com Δ vs mês anterior
  const d=s.d,rN=NOS.map(f=>{const x=hN(f.i,d);const p=x?holdAt(x.L,P):0;return p>1e-9?{f,t:"Nosso",p,fin:x.pl>0?p/100*x.pl/1e6:null,dt:dBR(DT[d]),st:"",o:1}:null}).filter(Boolean);
  const P0=new Map(pv?pv.val.map(x=>[x.f.i,holdAt(x.h.L,P)]):[]);
  const rP=s.val.map(x=>{const p=holdAt(x.h.L,P),p0=P0.get(x.f.i);const st=p0==null?(p>1e-9?"—":""):p>1e-9&&!(p0>1e-9)?"Entrou":!(p>1e-9)&&p0>1e-9?"Saiu":p-p0>1e-3?"Aumentou":p0-p>1e-3?"Reduziu":p>1e-9?"Igual":"";
    return p>1e-9||st=="Saiu"?{f:x.f,t:PE().replace(/s$/,""),p,fin:x.h.pl>0?p/100*x.h.pl/1e6:null,dt:mBR(MS[x.h.m]),st,dp:p0!=null?p-p0:null,o:0}:null}).filter(Boolean).sort((a,b)=>b.p-a.p);
  const hold=rP.filter(r=>r.p>1e-9),H=mkHold(S.m)?.get(ai);
  const tq=tabela([{k:"n",t:"Fundo",l:1,f:(v,r)=>fL(r.f)},{k:"t",t:"Tipo",l:1},{k:"p",t:"Posição",u:"(% PL)",f:v=>pc(v)},{k:"fin",t:"Financeiro",u:"(R$ mm)",f:v=>br(v,2)},{k:"dt",t:"Carteira",l:1},{k:"dp",t:"Δ vs mês ant.",u:"(p.p.)",f:v=>ok(v)?sg(v,2):"—"},{k:"st",t:"Mudança",l:1}],rN.map(r=>({...r,n:nmC(r.f)})).concat(rP.map(r=>({...r,n:nmC(r.f)}))),{name:"quem_tem",rc:r=>r.o?"ours":"",max:20});
  const ser=el=>plot(el,evoTr(P,true),evoL(true));
  // quem pode comprar: tem o grupo, não tem o papel
  const qc=s.val.map(x=>({f:x.f,g:holdAt(x.h.L,y=>y.g==a.g),p:holdAt(x.h.L,P)})).filter(r=>r.g>1e-9&&!(r.p>1e-9)).sort((x,y)=>y.g-x.g);
  const tqc=tabela([{k:"n",t:"Fundo",l:1,f:(v,r)=>fL(r.f)},{k:"g",t:"No grupo",u:"(% PL)",f:v=>pc(v)}],qc.map(r=>({...r,n:nmC(r.f)})),{name:"podem_comprar",max:10});
  // irmãos
  const L=linhas(s,"ativo","pct"),LM=new Map(L.map(r=>[r.ai,r])),ir_=(GR.get(a.g)||[]).filter(x=>x.i!=ai).map(x=>{const r=LM.get(x.i);return{ai:x.i,nome:x.l,tx:x.tx,sp:x.sp,du:x.du,v:x.v,ref:r?.ref??0,nh:r?.nh??0}}).sort((x,y)=>(x.v||"9").localeCompare(y.v||"9"));
  const tir=tabela([{k:"nome",t:"Papel",l:1,f:(v,r)=>aL(r.ai)},{k:"tx",t:"Taxa",l:1},{k:"sp",t:"Spread",u:"(CDI+)",f:v=>br(v,2)},{k:"du",t:"Duration",u:"(anos)",f:v=>br(v,2)},{k:"v",t:"Venc.",f:dBR},{k:"ref",t:"Nós",f:v=>v>1e-9?'<span class="dot" title="temos"></span> '+pc(v):"—"},{k:"nh",t:"# com"}],ir_,{name:"irmaos"});
  const fl=[...a.fl.split(", ").filter(Boolean),CR.assetIssues?.[a.c]].filter(Boolean);
  return h+k+ds("Quem tem · "+mL(s.m),`<p class="foot" style="margin:0 0 8px">${hold.length} de ${s.val.length} ${PE(1)} válidos · Σ ${PE(1)} ${br(sum(hold,r=>r.f.r=="MASTER"?0:r.fin),2)} R$ mm${S.u=="mercado"?" (só FICs)":""}${H?` · Mercado inteiro: ${H.n} FICs, ${br(H.fin,2)} R$ mm`:MB?" · Mercado inteiro: nenhum fundo":` · <a class="lk" data-loadm>contar no mercado inteiro</a>`}. Δ em % PL inclui marcação e amortização.</p>`+tq.html)+
    ds("% PL ao longo do tempo",chart(ser,280))+(qc.length?ds("Fundos com o grupo, sem o papel",tqc.html):"")+(ir_.length?ds("Papéis irmãos · "+esc(a.g),tir.html):"")+(fl.length?ds("Notas de dados",`<ul class="lst">${fl.map(t=>`<li><span class="flag">⚠</span><span>${esc(t)}</span></li>`).join("")}</ul>`):"")}
function drG(g){const s=snap(S.m,{raw:1}),r=linhas(s,"grupo","pct").find(x=>x.k==g)||{ref:0,med:null,nh:0,np:s.val.length},P=a=>a.g==g,iss=gIss(g);
  const chips=chip(esc(GS.get(g)||""))+((GR.get(g)||[]).length?chip((GR.get(g)||[]).length+" papéis"):"")+(r.ni?chip("não identificado: fora dos rankings","w"):"")+(gAl(g).length?chip("alerta da régua","w"):"");
  const h=dHead("Grupo econômico",esc(g),iss.map(x=>esc(x.n||cnpjF(x.c))).join(" · ")||"emissor não identificado",chips);
  const k=`<div class="kpis" style="margin-top:14px">${kpS(esc(refNome()),pc(r.ref),"% PL",1)}${kpS(PE()+" média",pc(r.med),`mediana ${pc(r.mdn)} · P75 ${pc(r.p75)}`)}${kpS("Máx",pc(r.max),r.mxf?esc(nmC(r.mxf)):"")}${kpS("# com",`${r.nh}/${r.np}`,ok(r.pct)?`nós acima de ${br(r.pct,0)}%`:"")}${kpS("DL/EBITDA",xx(gLev(g)),"maior entre os CNPJs")}</div>`;
  const L=linhas(s,"ativo","pct").filter(x=>A[x.ai].g==g).sort((a,b)=>Math.max(b.ref||0,b.med||0)-Math.max(a.ref||0,a.med||0));
  const tp=tabela([{k:"nome",t:"Papel",l:1,f:(v,x)=>aL(x.ai)},{k:"sp",t:"Spread",u:"(CDI+)",f:v=>br(v,2)},{k:"du",t:"Duration",u:"(anos)",f:v=>br(v,2)},{k:"v",t:"Venc.",f:dBR},cRef(L,"pct"),cMed("pct"),cMdn("pct"),cNh,cDl(L,"pct")],L,{name:"papeis_grupo"});
  // matriz fundo × papel (nossos + top 10 do universo)
  const pp=L.slice(0,8),pv=S.m>0?snap(S.m-1,{raw:1}):null,G0=new Map(pv?pv.val.map(x=>[x.f.i,holdAt(x.h.L,P)]):[]);
  const fr=s.per.map(x=>({f:x.f,o:1,L:x.h.L})).concat(s.val.map(x=>({f:x.f,o:0,L:x.h.L,tot:holdAt(x.h.L,P)})).filter(x=>x.tot>1e-9).sort((a,b)=>b.tot-a.tot).slice(0,10));
  const mrows=fr.map(x=>{const o={f:x.f,n:nmC(x.f),o:x.o,tot:holdAt(x.L,P)};pp.forEach(p=>o["a"+p.ai]=holdAt(x.L,y=>y.i==p.ai));o.d=x.o||!G0.has(x.f.i)?null:o.tot-G0.get(x.f.i);return o});
  const tmx=tabela([{k:"n",t:"Fundo",l:1,f:(v,x)=>fL(x.f)},...pp.map(p=>({k:"a"+p.ai,t:esc(A[p.ai].c),u:"(% PL)",f:v=>v>1e-9?br(v,2):'<span class="mu">0</span>'})),{k:"tot",t:"Grupo",u:"(% PL)",f:v=>pc(v)},{k:"d",t:"Δ mês",u:"(p.p.)",f:v=>ok(v)?sg(v,2):"—"}],mrows,{name:"matriz_grupo",rc:x=>x.o?"ours":""});
  const ser=el=>plot(el,evoTr(P,true),evoL(true));
  const ei=iss.map(x=>{const L=[...(x.r?.alerts||[]),x.r?.reason].filter(Boolean);return{n:x.n,c:x.c,v:x.r?.value??null,d:x.r?.date||"",cods:x.cods.join(", "),al:L.join(" | "),alL:L}});
  const te=tabela([{k:"n",t:"Emissor",l:1},{k:"c",t:"CNPJ",l:1,f:v=>cnpjF(v)},{k:"v",t:"DL/EBITDA",u:"(x)",f:xx},{k:"d",t:"Data",f:dBR},{k:"cods",t:"Papéis",l:1},{k:"al",t:"Régua / avisos",l:1,f:(v,r)=>alM(r.alL)}],ei,{name:"emissores_grupo"});
  const ea=ei.filter(x=>x.alL.length),eal=ea.length?ds("Alertas por emissor",`<ul class="lst">${ea.map(x=>x.alL.map(t=>`<li><span class="n" style="min-width:0">${alM([t])}</span><span><b>${esc(x.n||cnpjF(x.c))}</b> · ${esc(t)}</span></li>`).join("")).join("")}</ul>`):"";
  return h+k+ds("Papéis do grupo · "+mL(s.m),tp.html)+ds("Quem tem · nossos + 10 maiores "+PE(1),tmx.html)+ds("% PL ao longo do tempo",chart(ser,280))+ds("Emissores (CNPJ) · DL/EBITDA",iss.length?te.html:'<p class="empty">Sem CNPJ de emissor mapeado.</p>')+eal}
function asOv(L1,L2,kf){const n=L=>{const G=aggOf(L.filter(([,p])=>p>0),kf),T=sum([...G.values()]);if(T>0)G.forEach((v,k)=>G.set(k,v/T));return G};const a=n(L1),b=n(L2);if(!a.size||!b.size)return{as:null,ov:null,c:0};
  let d=0,o=0,c=0;new Set([...a.keys(),...b.keys()]).forEach(k=>{const x=a.get(k)||0,y=b.get(k)||0;d+=Math.abs(x-y);o+=Math.min(x,y);if(x>0&&y>0)c++});return{as:d/2,ov:o,c}}
function drP(fi){const f=F[fi],s=snap(S.m,{raw:1}),nos=f.t=="n",x=nos?hN(fi,s.d):hU(fi,S.m),E=D.EQ,xm=x&&!nos?x.m:S.m;
  const st=!x?(nos?"sem posição na data":D.PC?.[fi]?.[S.m]=="missing_pl"?"PL ausente":"sem carteira no mês"):x.inv?"quarentena: "+(x.inv.reason||""):"válido";
  const chips=(nos?chip("Nosso fundo","on"):chip(f.t=="m"?"Mercado":"Peer"))+pgDe(f.c).map(g=>chip("peers "+esc(g))).join("")+chip(esc(st),st=="válido"?"":"w")+chip(nos?"carteira "+dBR(DT[s.d]):"CVM "+(xm>=0?mBR(MS[xm]):"—"))+(x?.pl>0?chip("PL R$ "+br(x.pl/1e6,0)+" mm"):"")+(D.PU_NA?.[fi]?.[xm]>0?chip(`${br(D.PU_NA[fi][xm],1)}% PL em cotas não abertas`,"w"):"");
  const h=dHead(nos?"Nosso fundo":"Fundo "+(f.t=="m"?"do mercado":"peer"),esc(nmC(f)),f.c?cnpjF(f.c):"",chips);
  if(!x||x.inv)return h+ds("Situação",`<p class="empty">${esc(st)}. Fundo sem carteira válida em ${mL(S.m)}: fica fora das médias (nunca conta zero).</p>`);
  const p=perfil(x.L),r=s.ref?perfil(s.ref.L):null,pm=s.val.map(v=>perfil(v.h.L)),md=k=>qs(pm.map(v=>v[k]).filter(ok).sort((a,b)=>a-b),.5);
  const M=[["Debêntures (% PL)","tot",v=>pc(v)],["Não identificado (% PL)","ni",v=>pc(v)],["# papéis","na",v=>br(v,0)],["# grupos","ng",v=>br(v,0)],["Maior grupo (% book)","top1p",v=>pc(v,1)],["Top 5 (% book)","t5",v=>pc(v,1)],["HHI","hhi",v=>br(v,0)],["Spread (CDI+ % a.a.)","sp",v=>br(v,2)],["Duration (anos)","du",v=>br(v,2)],["DL/EBITDA (x)","lev",xx],["Estressados (% PL)","st",v=>pc(v)]];
  const tpf=`<table class="t ns"><thead><tr><th class="l">Métrica</th><th>${esc(nmC(f))}</th><th>${esc(refNome())}</th><th>${PE()} mediana</th></tr></thead><tbody>${M.map(([l,k,fm])=>`<tr><td class="l">${l}</td><td><b>${fm(p[k])}</b></td><td>${fm(r?.[k])}</td><td>${fm(md(k))}</td></tr>`).join("")}</tbody></table>`;
  const ap=s.ref?asOv(x.L,s.ref.L,KF.ativo):{},ag=s.ref?asOv(x.L,s.ref.L,KF.grupo):{};
  const as_=nos&&S.fs.size==1&&S.fs.has(fi)?"":`<div class="kpis" style="margin-top:12px">${kpS("Active share · papel",ok(ap.as)?br(ap.as*100,0)+"%":"—",`overlap ${ok(ap.ov)?br(ap.ov*100,0)+"%":"—"} · ${ap.c||0} em comum`,1)}${kpS("Active share · grupo",ok(ag.as)?br(ag.as*100,0)+"%":"—",`overlap ${ok(ag.ov)?br(ag.ov*100,0)+"%":"—"} · ${ag.c||0} em comum`)}</div>`;
  const RF=s.ref?aggOf(s.ref.L,KF.ativo):new Map(),tot=p.tot,G=aggOf(x.L,KF.ativo);
  const top=[...G].map(([ai,v])=>{const a=A[ai];return{ai,nome:a.l,g:a.g,iss:CR.issuerNames?.[a.c]||"",s:a.s,p:v,bk:tot>0?v/tot*100:null,st:isSt(a)?"Sim":"",sp:a.sp,du:a.du,fl:a.fl,lev:levOf(a),v:a.v,nos:RF.get(ai)||0}}).sort((a,b)=>b.p-a.p);
  const tt=tabela([{k:"nome",t:"Papel",l:1,f:(v,y)=>aL(y.ai)},{k:"g",t:"Grupo",l:1,f:v=>gL(v)},{k:"iss",t:"Emissor",l:1},{k:"s",t:"Setor",l:1},{k:"p",t:"Posição",u:"(% PL)",f:v=>pc(v)},{k:"bk",t:"Book",u:"(% deb.)",f:v=>pc(v,1)},{k:"st",t:"Estressado",l:1,f:v=>v?'<span class="warn">Sim</span>':""},
    {k:"sp",t:"Spread",u:"(CDI+)",f:fSp},{k:"du",t:"Duration",u:"(anos)",f:fDu},{k:"lev",t:"DL/EBITDA",u:"(x)",f:xx},{k:"v",t:"Venc.",f:dBR},{k:"nos",t:"Nós",u:"(% PL)",f:v=>v>1e-9?'<span class="dot"></span> '+pc(v):"—"}],top,{name:"posicoes_fundo",max:15});
  let mud="";if(!nos&&xm>0){const x0=hP(fi,xm-1);if(x0&&!x0.inv){const G0=aggOf(x0.L,KF.ativo),ks=new Set([...G.keys(),...G0.keys()]);
    const ch=[...ks].map(ai=>{const a0=G0.get(ai)||0,a1=G.get(ai)||0;return{ai,nome:A[ai].l,a0,a1,d:a1-a0,st:a1>1e-9&&!(a0>1e-9)?"Entrou":a0>1e-9&&!(a1>1e-9)?"Saiu":""}}).filter(c=>Math.abs(c.d)>1e-4).sort((a,b)=>(b.st?1:0)-(a.st?1:0)||Math.abs(b.d)-Math.abs(a.d));
    const tc=tabela([{k:"nome",t:"Papel",l:1,f:(v,y)=>aL(y.ai)},{k:"a0",t:mBR(MS[xm-1]),u:"(% PL)",f:v=>pc(v)},{k:"a1",t:mBR(MS[xm]),u:"(% PL)",f:v=>pc(v)},{k:"d",t:"Δ",u:"(p.p.)",f:v=>sg(v,2)},{k:"st",t:"Situação",l:1}],ch,{name:"mudancas_fundo",max:15});
    mud=ds("Mudanças vs "+mBR(MS[xm-1]),`<p class="foot" style="margin:0 0 8px">${pl(ch.filter(c=>c.st=="Entrou").length,"entrada")} · ${pl(ch.filter(c=>c.st=="Saiu").length,"saída")}. Δ em % PL inclui marcação e amortização.</p>`+tc.html)}}
  let ret="";const q=nos?NQ[fi]?.quotes:E?.quotes?.[f.c];if(q&&q.length){const J=["1M","3M","6M","12M","YTD"],rr=J.map(j=>serieCotas(q,iniEq(j,E.end,E.start),E.end)),c12=serieCotas(q,iniEq("12M",E.end,E.start),E.end);
    const gq=el=>plot(el,c12?[{type:"scatter",mode:"lines",name:nmC(f),x:c12.curve.map(v=>v[0]),y:c12.curve.map(v=>v[1]),line:{width:2,color:css("--navyl")},hovertemplate:"%{y:.2f}<extra></extra>"}]:[],{yaxis:{title:{text:"Cota (base 100)"}},showlegend:false});
    ret=ds("Retorno por cota (CVM)",`<div class="kpis">${J.map((j,i)=>kpS(j,pc(rr[i]?.ret),rr[i]?(x=>(ok(x.pc)?br(x.pc,0)+"% CDI · ":""))(vsCDI(rr[i].ret,rr[i].first,rr[i].last))+dBR(rr[i].first)+"–"+dBR(rr[i].last):"")).join("")}</div>${chart(gq,240)}<p class="foot">Cota líquida CVM (INF_DIARIO)${CDI.length?"; % do CDI no período de cada janela":"; CDI indisponível no arquivo"}.</p>`)}
  return h+ds("Perfil lado a lado · "+(nos?dBR(DT[s.d]):mBR(MS[xm])),tpf)+rkDr(x.L)+as_+ds("Posições em debêntures",`<p class="foot" style="margin:0 0 8px">Carteira ${nos?"SQL de "+dBR(DT[s.d]):"CVM de "+mBR(MS[xm])}. Spreads, durations e DL/EBITDA indicativos de ${dBR(D.dmkt||D.base)}; não são taxas históricas da carteira.</p>`+tt.html)+mud+ret}
function navDR(k){if(!DR.list.length)return;const i=DR.list.indexOf(DR.key),j=(i+k+DR.list.length)%DR.list.length;DR.key=DR.list[j];drawer()}
// ================= eventos =================
document.addEventListener("click",e=>{const t=e.target;
  const lm=t.closest("[data-loadm]");if(lm){e.preventDefault();lm.textContent="Carregando…";loadMarket().then(()=>{MKH.clear();go();if(DR.on)drawer()}).catch(err=>{lm.textContent="Falhou: "+err.message});return}
  const dl=t.closest("#drw [data-a],#drw [data-g],#drw [data-p],main [data-a],main [data-g],main [data-p]");
  if(dl&&!t.closest("input")){e.preventDefault();e.stopPropagation();const ty=dl.dataset.a!=null?"a":dl.dataset.g!=null?"g":"p",k=ty=="g"?dl.dataset.g:+dl.dataset[ty];
    const box=dl.closest("table,ul,.card,section");const list=ty=="g"||!box||$("#drw").contains(dl)?null:[...new Set([...box.querySelectorAll(`[data-${ty}]`)].map(x=>+x.dataset[ty]))];
    if($("#ppp").contains(dl))$("#ppp").classList.remove("on");if(list)DR.list=list;else if(!DR.on)DR.list=[];openD(ty,k);return}
  const c=t.closest(".csv[data-tb]");if(c){e.stopPropagation();csv(c.dataset.tb);return}
  const dr=t.closest("[data-drill]");if(dr){e.preventDefault();drill(dr.dataset.drill);return}
  if(t.closest("[data-csvs]")){const tb=Object.values(TB).find(x=>x.o.name=="emissores_credito");if(tb)csvOut([["iss","Emissor"],["cods","Debêntures"],["grp","Grupo"],["cnpj","CNPJ"],["cnpjF","CNPJ formatado"],["value","DL/EBITDA"],["al","Alertas"]].map(([k,t])=>({k,t})),tb.rows,"emissores_credito");return}
  const ra=t.closest("[data-rap]");if(ra){const n=+ra.dataset.rap;S.ev=[Math.max(0,ND-1-n),ND-1];go();return}
  const pm=t.closest("[data-pm]");if(pm){S.pm=pm.dataset.pm;go();return}
  const em=t.closest("[data-eqmode]");if(em){S.eqMode=em.dataset.eqmode;go();return}
  const el_=t.closest("[data-eqlim]");if(el_){S.eqLim=el_.dataset.eqlim;S.n.des=null;go();return}
  const ew=t.closest("[data-eqw]");if(ew){S.eqW=ew.dataset.eqw;go();return}
  const th=t.closest("table.t th[data-sc]");if(th){const id=th.closest("table").id;if(TB[id]){ordena(id,+th.dataset.sc);return}}
  const mo=t.closest("[data-modo]");if(mo){S.modo=mo.dataset.modo;go();return}
  const ej=t.closest("[data-eqj]");if(ej){S.eqJ=ej.dataset.eqj;S.eqS=null;go();return}
  const eb=t.closest("section.sl>.eb");if(eb){const s=eb.parentElement,id=s.dataset.sec,cl=s.classList.toggle("closed");const o=LS("sec")||{};o[id]=!cl;LS("sec",o);eb.querySelector(".tg").textContent=cl?"▸":"▾";if(!cl){if(window.Plotly)$$(".js-plotly-plot",s).forEach(p=>Plotly.Plots.resize(p));layoutFix(s)}return}
  if(t.closest("[data-dclose]")||t.id=="dim"){closeDR();return}
  if(t.closest("[data-back]")){const p=DR.stack.pop();if(p){DR.type=p.type;DR.key=p.key;drawer()}return}
  const dn=t.closest("[data-dnav]");if(dn){navDR(+dn.dataset.dnav);return}
  if(t.id=="wlok"){const cs=$("#wl").value.toUpperCase().split(/[\s,;]+/).filter(Boolean),bad=cs.filter(c=>!/^[A-Z0-9]{5,12}$/.test(c));if(bad.length){$("#wlmsg").textContent="Códigos inválidos: "+bad.join(", ");return}S.watch=new Set(cs);LS("watch",[...S.watch].sort());go();return}
  if(t.id=="wlrst"){S.watch=new Set((CR.watchlist||[]).map(c=>c.toUpperCase()));LS("watch",null);go();return}
  if(t.id=="wlexp"){const a=document.createElement("a");a.href=URL.createObjectURL(new Blob([JSON.stringify([...S.watch].sort(),null,2)],{type:"application/json"}));a.download="ativos_monitorados.json";a.click();setTimeout(()=>URL.revokeObjectURL(a.href),2000);return}});
document.addEventListener("change",e=>{const t=e.target,s=t.closest("[data-topn]");
  if(s){const t_=TB[s.dataset.topn];if(!t_)return;t_.o.max=+s.value||0;const map={risco_carteira:"rk",alto_retorno_papeis_arriscados:"rkh",quem_carrega_arriscados:"rkc",posicionamento_setor:"pos",posicionamento_grupo:"pos",posicionamento_ativo:"pos",concentracao:"conc",o_que_mudou:"mud",desempenho:"des",emissores_credito:"emi",ativos_monitorados:"mon",quem_detem:"hold"};if(map[t_.o.name])S.n[map[t_.o.name]]=t_.o.max;redrawTB(s.dataset.topn);return}
  if(t.matches("[data-apx]")){S.apx=t.checked;go();return}
  if(t.id=="minp"){S.minP=Math.max(0,+t.value||0);go();return}
  if(t.id=="ev0"||t.id=="ev1"){const v=+t.value,[a,b]=evW();S.ev=t.id=="ev0"?[v,Math.max(v,b)]:[Math.min(a,v),v];go();return}
  if((t.id=="eqs"||t.id=="eqe")&&t.validity.valid&&t.value){const E=D.EQ,w=EQW||[E.start,E.end];S.eqJ="";S.eqS=t.id=="eqs"?t.value:w[0];S.eqE=t.id=="eqe"?t.value:w[1];go();return}
  if(t.id=="crs"){S.crs=t.value;go();return}
  if(t.id=="crsm"){S.crsMiss=t.checked;go();return}
  if(t.id=="cra"){S.crA=t.value;go();return}
  if(t.id=="cram"){S.crMiss=t.checked;go();return}});
document.addEventListener("keydown",e=>{const typing=/INPUT|SELECT|TEXTAREA/.test(document.activeElement?.tagName||"");
  if(e.key=="Escape"){if(DR.on){closeDR();e.preventDefault()}else fecha();return}
  if(!typing&&(e.key=="/"||(e.key.toLowerCase()=="k"&&(e.ctrlKey||e.metaKey)))){e.preventDefault();$("#q").focus();$("#q").select();return}
  if(DR.on&&!typing&&(e.key=="ArrowLeft"||e.key=="ArrowRight")){e.preventDefault();navDR(e.key=="ArrowRight"?1:-1)}});
matchMedia("(prefers-color-scheme: dark)").addEventListener?.("change",()=>{if((LS("tema")||"auto")=="auto"){tema();go()}});
// ================= início =================
tema();setFz();initTop();initBusca();
if(!A.length||(!NOS.length&&!FIX.length))$("#main").innerHTML='<section class="sl"><p class="empty">Arquivo sem carteiras.</p></section>';
else{const h=hashGet();go(true);if(h)openD(h[0],h[1])}
</script></body></html>"""

if __name__ == "__main__":
    main()
