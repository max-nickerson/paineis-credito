# Universo de debêntures — regras (`debentures.csv.gz`)

Builder: `build_debentures.py` (`python build_debentures.py` incremental; `--full` refaz; `--cda cda_fi_AAAAMM.zip ...` lê zips da CDA já baixados). O painel só **lê** o arquivo (`carrega()`), nunca baixa. Só dados públicos.

## Universo
- SND (debentures.com.br, export de características, públicas + privadas): todos os **Registrados** + **Excluídos** cuja saída/vencimento ou emissão seja ≥ 1/jan de (ano − 3). Uma linha por código; se o código foi reutilizado, fica o registro ativo (ou a emissão mais nova) e o caso vai para `debentures_conflitos.csv`.
- Códigos que aparecem na CVM CDA (BLC_4, fundos) e não estão no SND entram com `fonte_registro = CVM CDA` (só código/ISIN/emissor B3).

## De onde vem cada campo
| Campo | Fonte |
|---|---|
| codigo, emissor, indexador, % indexador, taxa_juros (spread/taxa de emissão), remuneracao, data_emissao, vencimento, vencimento_atual, volume_emissao (qtd × VN emissão), qtd, VN, incentivada (Lei 12.431, S/N), garantia, emissão/série, registro CVM, situação, data/motivo de saída | SND |
| isin | SND; se vazio, ISIN mais informado pelos fundos na CDA (`isin_cda` guarda o da CDA) |
| cnpj_emissor | SND; se vazio, B3 base de ISINs (NUMERACA → EMISSOR) |
| cnpj_isin_b3 | B3 base de ISINs (emissor original do ISIN) |
| setor / setor_fonte | CVM `cad_cia_aberta` SETOR_ATIV pelo CNPJ (exato; senão raiz de 8 dígitos se única). SND e ANBIMA **não** publicam setor |
| setor_grupo / setor_grupo_fonte | `emissores_grupo_setor.csv.gz` (build_emissores.py), se existir: taxonomia do painel, via controlador |
| anbima_ultima_data | último arquivo diário ANBIMA (dbAAMMDD.txt) em que o código apareceu |
| visto_em / alterado_em | controle do builder |

## Precedência e confiança do CNPJ (`cnpj_confianca`)
- **alta**: SND e B3 concordam (mesma raiz; matriz × filial conta como igual).
- **media**: só SND (ISIN sem CNPJ na B3).
- **baixa**: só B3 (sem CNPJ no SND, em geral linhas vindas da CDA).
- **conflito**: SND ≠ B3, ou código reutilizado no SND com CNPJs diferentes. Vale o **SND** (devedor atual; a B3 guarda o emissor original — incorporação/reorganização). Todos listados em `debentures_conflitos.csv` com o valor escolhido.
- ISIN SND × CDA diferentes: vale o SND (a CDA costuma trazer o ISIN antigo); listado. Fundos que informam ISINs diferentes para o mesmo código: vale o mais informado; listado.
- Substitui `emissores_confirmados.json`: usar `codigo → cnpj_emissor` com confiança alta/media; `conflito`/`baixa` só após conferir a lista de conflitos.

## Incremental / emissões novas
- Toda rodada baixa os Registrados do SND (detector): código novo ⇒ `visto_em = hoje`; mudança em ISIN, emissor, CNPJ, indexador, taxas, datas, volume ou situação ⇒ `alterado_em = hoje`. Resumo em `debentures_manifest.json` (`novos_nesta_rodada`, `alterados_nesta_rodada`).
- Excluídos do SND só são rebaixados se algum código sumiu dos Registrados ou a cópia tem ≥ 30 dias.
- B3 ISIN só é rebaixada se há ISIN nunca procurado (ou arquivo da B3 mudou e há ISIN sem CNPJ). CVM cadastro usa If-Modified-Since. ANBIMA: só dias mais novos que o último lido.
- Fonte fora do ar: mantém o dado anterior e registra o erro no manifesto (`fontes.*.erro`, `resumo.log`).
- Requisições sequenciais, pausa de 1 s, timeouts. Manifesto guarda URL, horário, bytes e sha256 de cada download.
