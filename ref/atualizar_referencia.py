"""Atualiza a referencia publica (ref/) numa chamada so: debentures -> emissores -> debentures (setor do grupo) -> fundos.

    python ref/atualizar_referencia.py                     incremental (padrao): cada builder so refaz o que mudou na fonte
    python ref/atualizar_referencia.py --full              refaz tudo (rebaixa e recalcula)
    python ref/atualizar_referencia.py --so emissores      so uma parte (debentures, emissores, fundos; separadas por virgula)
    python ref/atualizar_referencia.py --saida PASTA       grava em outra pasta (o peers_setores.py usa <cache>/ref para o
                                                           delta da checagem diaria; a pasta do repo nao e tocada)

Builders (cada um tambem roda sozinho; regras em REGRAS_*.md):
  build_debentures.py  SND + B3 ISIN + CVM cadastro + ANBIMA -> debentures.csv.gz (codigo -> ISIN, CNPJ do emissor, setor)
  build_emissores.py   CVM DFP/ITR/FRE/FCA -> emissores_financeiros.csv.gz (DL/EBITDA LTM) e emissores_grupo_setor.csv.gz
  build_fundos.py      CVM cadastro/CDA/INF_DIARIO/EXTRATO -> fundos_universo.csv.gz e fundos_retornos.csv.gz
So dados publicos. Requests sequenciais e com timeout; se uma fonte recusa, o builder anota no manifesto e segue com o
arquivo anterior. Nao agenda nada: quem chama e voce (ou a checagem diaria do painel, em segundo plano).
"""
import argparse
import importlib.util
import json
import os
import shutil
import sys
import time
import traceback
from pathlib import Path

AQUI = Path(__file__).resolve().parent
PARTES = ("debentures", "emissores", "fundos")
# arquivos que os builders leem da propria pasta (sementes do modo incremental em outra pasta)
SEMENTES = ("debentures.csv.gz", "debentures_manifest.json", "debentures_conflitos.csv", "emissores_setor_cvm.csv.gz",
            "emissores_financeiros.csv.gz", "emissores_grupo_setor.csv.gz", "emissores_manifest.json",
            "emissores_controlador_curado.csv", "fundos_universo.csv.gz", "fundos_retornos.csv.gz", "fundos_manifest.json")


def modulo(nome):
    spec = importlib.util.spec_from_file_location(nome, AQUI / f"{nome}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def semeia(saida):
    """Outra pasta: copia o estado atual do repo (copy2 mantem a data) para o incremental partir dele."""
    saida.mkdir(parents=True, exist_ok=True)
    for nome in SEMENTES:
        if (AQUI / nome).exists() and not (saida / nome).exists():
            shutil.copy2(AQUI / nome, saida / nome)


def limpa_manifestos(saida):
    """Manifestos vao para o repo publico: sem caminhos locais (usuario/maquina)."""
    for p in saida.glob("*_manifest.json"):
        try:
            d = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        sujo = [k for k, v in d.items() if isinstance(v, str) and (":\\" in v or v.startswith("/home/") or "/Users/" in v)]
        for k in sujo:
            d[k] = "(caminho local omitido)"
        if sujo:
            p.write_text(json.dumps(d, ensure_ascii=False, indent=1), encoding="utf-8")


def roda(parte, saida, full):
    t0 = time.perf_counter()
    if parte == "debentures":
        m = modulo("build_debentures")
        _, _, man = m.build(saida, full)
        res = man.get("resumo", {})
        txt = f"{res.get('linhas')} codigos; {res.get('novos_nesta_rodada', 0)} novos, {res.get('alterados_nesta_rodada', 0)} alterados"
    elif parte == "emissores":
        m = modulo("build_emissores")
        m.REF = saida
        fo, g = m.main(forcar=full)
        txt = f"{len(fo)} linhas financeiras; {len(g)} emissores"
    else:
        m = modulo("build_fundos")
        m.REF, m.MANIFEST = saida, saida / "fundos_manifest.json"
        m.main(forca=full)
        txt = "ver fundos_manifest.json"
    return f"{parte}: {txt} ({time.perf_counter() - t0:.0f}s)"


def main():
    ap = argparse.ArgumentParser(description="Atualiza a referencia publica (ref/)")
    ap.add_argument("--full", action="store_true", help="refaz tudo")
    ap.add_argument("--incremental", action="store_true", help="padrao; aceito por compatibilidade")
    ap.add_argument("--so", default=",".join(PARTES), help="partes: " + ", ".join(PARTES))
    ap.add_argument("--saida", default=str(AQUI))
    a = ap.parse_args()
    saida = Path(a.saida).resolve()
    partes = [p.strip() for p in a.so.split(",") if p.strip()]
    if any(p not in PARTES for p in partes):
        sys.exit(f"--so aceita {', '.join(PARTES)}")
    if saida != AQUI:
        semeia(saida)
    trava = saida / ".atualizando"
    if trava.exists() and time.time() - trava.stat().st_mtime < 3 * 3600:
        sys.exit(f"outra atualizacao em andamento ({trava}); apague o arquivo se ela morreu")
    trava.write_text(str(os.getpid()), encoding="utf-8")
    # emissores usa a lista de debentures; debentures usa o setor do grupo (emissores): roda debentures de novo no fim
    ordem = [p for p in PARTES if p in partes] + (["debentures"] if "emissores" in partes else [])
    falhas = 0
    try:
        feitas = set()
        for parte in ordem:
            try:
                print(time.strftime("%H:%M:%S"), roda(parte, saida, a.full and parte not in feitas), flush=True)
                feitas.add(parte)
            except Exception as erro:                                  # noqa: BLE001 (uma fonte fora nao derruba as outras)
                falhas += 1
                print(time.strftime("%H:%M:%S"), f"{parte}: FALHOU ({type(erro).__name__}: {erro}); arquivo anterior mantido",
                      flush=True)
                traceback.print_exc()
        limpa_manifestos(saida)
    finally:
        trava.unlink(missing_ok=True)
    sys.exit(1 if falhas else 0)


if __name__ == "__main__":
    main()
