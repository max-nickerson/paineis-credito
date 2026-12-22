# Regras: financeiros, grupo e setor dos emissores de debêntures

Gerado por `ref/build_emissores.py` (versão de regras `REGRAS = 5`). Só usa dados públicos:
CVM dados abertos (`CIA_ABERTA` DFP, ITR, FRE, FCA, CAD) e SND (debentures.com.br, características).
Resultado é dado, não recomendação de investimento.

## Saídas

| arquivo | conteúdo |
|---|---|
| `emissores_financeiros.csv.gz` | 1 linha por CNPJ emissor x período (últimos 8 trimestres + DFPs do intervalo) |
| `emissores_grupo_setor.csv.gz` | 1 linha por CNPJ emissor: quem empresta as demonstrações, grupo econômico, setor (fonte + confiança) |
| `emissores_setor_cvm.csv.gz` | setor CVM (SETOR_ATIV) por raiz de CNPJ registrada |
| `emissores_controlador_curado.csv` | 92 ligações SPE/holding -> controlador listado, curadas à mão a partir do FRE/IPE (público) |
| `emissores_manifest.json` | arquivos CVM usados (data/tamanho da listagem), assinatura por empresa, cobertura |

## Universo
Emissores = CNPJs da lista de características do SND (debêntures ativas), mais os CNPJs de
`ref/debentures.csv.gz` que não estejam lá (excluídas "EXCLU..."). CNPJ vazio/zerado é descartado
(antes do REGRAS 5 ele virava raiz `00000000` e casava com o Banco do Brasil).
Volume = quantidade em mercado x VNA (SND).

## Incremental
Para cada raiz de CNPJ, assinatura = hash de (tipo, data de referência, VERSAO, DT_RECEB) de todos os
documentos DFP/ITR no índice da CVM. Só empresas com assinatura nova/alterada são recalculadas; o zip da
CVM só é baixado de novo se a data/tamanho na listagem do diretório mudar. Mudar `REGRAS` força recálculo
total. `--forcar` também.

## Documento e base
- Último `VERSAO` de cada (empresa, documento, data). Se há DFP e ITR na mesma data, fica o DFP.
- Consolidado (`*_con_*`) se a empresa entregou consolidado naquele documento; senão individual,
  com `base = "individual (sem consolidado)"`. Consolidado "vazio" (ativo < 1% do individual) é descartado.
- Escala: documento cujo ativo fica 10^3 longe da mediana da própria empresa é corrigido (MIL/UNIDADE
  trocado na entrega) e avisado.

## Contas (plano padrão CVM; `plano_padrao = False` para bancos/seguradoras, rótulo diferente)

| linha | regra |
|---|---|
| Ativo total | BPA `1` |
| Caixa e aplicações | BPA `1.01.01` + `1.01.02` + contas em `1.01.03/07/08` cujo nome casa "títulos e/de valores", "aplicação financeira", "investimentos de curto" (exclui restrito/vinculado/garantia/derivativo) |
| Dívida CP | BPP `2.01.04` (Empréstimos e financiamentos) + contas fora dele em `2.01.*` cujo nome é dívida (empréstimo, financiamento, debênture, nota promissória/comercial, CRI, bonds) ou arrendamento |
| Dívida LP | BPP `2.02.01` + o mesmo critério em `2.02.*` (fora de `2.02.05/06`) |
| Arrendamentos | `2.01.04.03` + `2.02.01.03` + contas "arrendamento/leasing/direito de uso" fora delas |
| Dívida bruta | CP + LP (inclui arrendamentos). Conta-pai e filha nunca somam duas vezes |
| Dívida líquida | bruta - caixa; `divida_liquida_ex_arrend` tira os arrendamentos |
| PL | BPP `2.03` (inclui minoritários no consolidado) |
| Receita | DRE `3.01` |
| EBIT | DRE `3.05` (resultado antes do resultado financeiro e tributos; **inclui equivalência patrimonial**) |
| Equivalência | DRE `3.04.06` |
| Lucro | DRE `3.11` (lucro consolidado do período) |
| Despesa financeira | DRE `3.06.02` |
| D&A | DFC (método indireto) `6.01.*`: soma das contas com "depreciação/amortização/exaustão" (exclui amortização de custos de captação, juros, ágio de dívida, direito de concessão financeiro etc.). Se não houver, ou se a DVA `7.04.01` for > 1,2x a DFC, usa DVA `7.04.01` (`fonte_da`) |
| EBITDA | EBIT + D&A (definição ICVM 527, com equivalência). `ebitda_ex_equivalencia_ltm` = EBITDA - `3.04.06` |

## LTM
- DFP: ano cheio.
- ITR: acumulado do ano (coluna de período mais longo) + último DFP - acumulado do mesmo período do ano
  anterior. O acumulado anterior vem do ITR do ano anterior; se faltar, da coluna comparativa do próprio ITR.
  Se o ITR anterior diverge da comparativa em >10% na receita (reapresentação), usa a comparativa e avisa.
- Sem DFP anterior = LTM não calculado (`metodo_ltm = "sem DFP anterior"`).
- Contagens na geração: 3.328 linhas YTD+DFP-YTD(ITR), 1.170 DFP, 160 via comparativa, 82 sem DFP anterior.

## Sinalizações
- `ebitda_negativo` (EBITDA LTM <= 0: múltiplo fica vazio), "EBITDA LTM incompleto" em `avisos` (sem D&A ou sem LTM).
- `dl_ebitda`, `dl_ex_arrend_ebitda`, `dl_ebitda_ex_equivalencia` só com EBITDA > 0. `dl_pl` = DL/PL.

## Controlador (SPE/holding sem demonstrações próprias)
Ordem: (1) demonstrações próprias se a raiz entrega DFP/ITR; (2) mapa curado; (3) FRE
"participação em sociedades" do controlador (>= 50%), subindo até 4 níveis até achar quem entrega DFP/ITR.
Linha marcada `usa_demonstracoes_controlador = True` com `cnpj_demonstracoes` do controlador e `relacao`
(controlada / controlada indireta). Os números são do controlador consolidado, não da SPE.

## Grupo econômico
Sobe pelos acionistas controladores do FRE (>50% ON, até 6 níveis) e fica com o mais alto que é listado
(CAD com ticker). `alta` = própria ou via controlador identificado; `media` = registrado na CVM sem
controlador listado; `baixa` = regra de nome (1ª palavra distintiva do nome).

## Setor
SETOR_ATIV do cadastro CVM do emissor (`alta`), do controlador ou do grupo (`media`); se a companhia é
"Emp. Adm. Part." (holding) a confiança cai para `media`; nome do emissor contraria o setor do controlador
(ex.: transmissora de um grupo diversificado) -> regra de nome (`media`); sem nada -> regra de nome (`baixa`).
Serve como versão automática de `classificacao_ativos_usuario.json` para ativos fora do cadastro interno.

## Cobertura (geração de 2026-12-22, dados até 3T26)
- 1.647 CNPJs emissores, 5.290 códigos SND, volume em mercado R$ 1.585,5 bi.
- 601 emissores com demonstrações (433 próprias, 168 do controlador); 533 com DL/EBITDA no último período.
- % do volume com demonstrações: 73,9%; com DL/EBITDA: 69,1%; não financeiros com DL/EBITDA: 78,5%.
- Grupo: alta 311, média 338, baixa 998 emissores. Setor por volume: alta 65,8%, média 17,6%, baixa 12,6%, sem setor 4,0%.
- O que falta é quase todo SPE/securitizadora/emissor fechado sem controlador registrado na CVM.

## Conferência manual (3T26, LTM, R$ bi) contra releases/imprensa

| emissor | nosso DL | nosso DL ex-arrend | nosso DL/EBITDA | publicado | leitura |
|---|---|---|---|---|---|
| Sabesp | 37,3 (bruta 46,4) | 37,3 | 2,27x | DL 37,3; bruta 46,4; 2,7x EBITDA ajustado | dívida bate; EBITDA IFRS > ajustado (margem de construção/não recorrentes) |
| Rumo | 22,7 | 18,4 | 3,11x / 2,52x ex-arrend | DL 17,8; 2,2x EBITDA ajustado | dívida ex-arrend ~bate; release ajusta EBITDA e DL (derivativos) |
| Localiza | 35,3 | 33,9 | 2,26x | DL 33,1 | bate ex-arrend; ~2,1-2,2x reportado no 1-2T26 |
| Simpar | 45,2 | 43,2 | 3,22x | DL 39,2 ex-BBC; 2,7x (EBITDA contratual) | nosso inclui o banco BBC e não usa EBITDA de covenant |
| Eneva | 21,2 | 17,3 | 3,69x / 3,01x ex-arrend | DL 17,3; 3,0x | bate exatamente ex-arrend |
| Hapvida | 7,9 | 5,3 | 2,66x / 1,78x ex-arrend | DL 5,3; 1,67x (covenant) | bate ex-arrend |
| Rede D'Or | 10,9 | 7,0 | 0,83x | DL 22,3; 1,65x | **não bate**: caixa inclui aplicações garantidoras da SulAmérica (seguradora consolidada). Usar com cuidado em grupos com seguradora/banco |
| Cosan | 43,4 | 36,9 | 6,16x; 2,95x ex-equivalência | DL "corporação" 9,5 | escopos diferentes (nosso = consolidado; release = holding). Equivalência negativa (Raízen) distorce o EBITDA ICVM 527: usar `dl_ebitda_ex_equivalencia` |
| Petrobras | 299,9 (bruta 362,5) | 70,2 | 1,04x | bruta US$ 70 bi (~R$ 370 bi), DL US$ 57,8 bi (~R$ 307 bi), ambas com arrendamentos | bruta e líquida batem (~2-3%) |
| Vale | 67,8 (bruta 93,9) | 64,7 | 1,56x | não achado 3T26 | FY2024 conferido: bruta R$ 96 bi (~US$ 15,5 bi), lucro R$ 30,4 bi (~US$ 5,9 bi) |

Conclusão: dívida bruta/líquida bate com os releases quando se compara ex-arrendamentos (a maioria dos
releases exclui IFRS 16). Diferenças de múltiplo vêm de EBITDA ajustado vs. EBITDA contábil, perímetro
(banco/seguradora/holding) e covenant. Fontes: InfoMoney, Visnoinvest, Genial Análise, brapi, BP Money,
acionista.com.br, JB, futurodasaude, euqueroinvestir (páginas públicas, dez/2026).
