# Universo de fundos peers de crédito privado (`fundos_universo.csv.gz`)

Gerado por `build_fundos.py` só com dados públicos da CVM (dados.cvm.gov.br) e o cadastro de debêntures do SND
(só para marcar debêntures incentivadas). Nada de base interna: os nossos fundos continuam vindo do SQL interno,
este arquivo é o mercado.

## Nível do fundo
Uma linha por **classe que o investidor compra** (FIC / classe de topo, CVM 175). Masters e sub-fundos não entram
como linha: são abertos por look-through e aparecem em `master_chain`.

## Regra (todas precisam valer; parâmetros no topo do script e no manifest)

| regra | definição | por quê |
|---|---|---|
| `tipo_fif` | `Tipo_Classe` = "Classes de Cotas de Fundos FIF" | FIDC/FII/FIP ficam fora (cota de FIDC conta como crédito dentro do fundo) |
| `ativo` | `Situacao` = Em Funcionamento Normal | |
| `classificacao` | Renda Fixa ou Multimercado | |
| `nao_exclusivo` | `Exclusivo` ≠ S, salvo previdência | FIE de PGBL/VGBL é exclusivo da seguradora mas é produto de varejo |
| `topo` | cotas detidas por outros fundos (CDA) < 50% **ou** ≥ 50 cotistas diretos | master típico tem 1–13 cotistas (mediana 2); feeder com milhares de cotistas diretos fica |
| `investidor` | previdência **ou** ≥ 50 cotistas | fora previdência, < 50 cotistas é restrito de fato (family office, tesouraria) |
| `credito` | crédito privado look-through ≥ **35%** do PL | |
| `pl` | PL ≥ **R$ 50 mm** (INF_DIARIO na data base) | |

**Crédito privado** = debêntures + CRI + CRA + outros recebíveis + nota comercial/promissória + outros créditos
(CCB, CPR, CDCA, CCI…) + cotas de FIDC, **com look-through** de todas as camadas de fundos
(E = D + W·D + W²·D + …, W = participação de cada fundo no PL dos fundos investidos, a partir da CDA).
Crédito bancário (LF, CDB, LCA/LCI/LIG) fica separado em `pct_credito_bancario`, fora do corte.

**Mês da CDA**: o mais recente com ≤ 5% do valor em posições confidenciais (os 3 últimos meses publicados vêm com
~26% confidencial). Na geração atual: 2026-08.

## Calibração
Testada contra uma lista interna de 61 peers conhecidos (não publicada aqui). Recall por parâmetro (CDA 2026-08):

| crédito mín. | PL mín. | fundos | peers achados |
|---|---|---|---|
| 30% | 50 mm | 1241* | 56 |
| 35% | 50 mm | 1156* | 55 |
| 40% | 50 mm | 1070* | 52 |
| 50% | 50 mm | 907* | 40 |

\* antes do filtro de cotistas. Escolhido: 35% / R$ 50 mm + regra de topo/cotistas → **872 fundos, 57 de 61 peers**.
Os 4 que ficam fora, e por quê:
- 1 virou classe FIDC (FIC-FIDC) em 2025 e não aparece na CDA de FIF;
- 1 tem 33% de crédito privado + 36% de LF (corte de 35%);
- 2 previdências exclusivas com PL de R$ 7 mm e R$ 27 mm (corte de PL; uma delas também tem 23% de crédito).

## Colunas
Cadastro (registro_fundo_classe): `cnpj_classe`, `nome`, `gestor`, `administrador`, `cnpj_fundo`, `classificacao`,
`classificacao_anbima`, `publico_alvo`, `data_inicio`. INF_DIARIO: `pl`, `data_pl`, `cotistas` (classe sem linha
própria: soma das subclasses). EXTRATO: `taxa_adm_pct`, `taxa_perf_pct`, `taxa_perf_ref`, `aplic_min`,
`dias_pagto_resgate` (taxa adm > 10 descartada: veio em R$). CDA: `pct_*` (fração do PL, look-through),
`de_outros_fundos`, `master_principal`, `master_chain` (fundos abertos que pesam ≥ 5% do PL, maior primeiro, com %),
`abre_em_universo` (abre em outro fundo do universo: **cuidado ao somar PL**, há dupla contagem).
Flags: `previdencia` (subclasse previdenciária no cadastro ou nome PREV/PGBL/VGBL/FIE), `incentivado_12431`
(nome com INCENTIVAD/INFRA/12.431 ou ≥ 50% do PL em debêntures marcadas incentivadas no SND).

## Retornos (`fundos_retornos.csv.gz`)
Pela cota do INF_DIARIO, até a `data_base` (último dia em que ≥ 80% dos fundos já informaram): `ret_1m`, `3m`, `6m`,
`12m`, `24m`, `ret_ano`, `vol_12m` (anualizada), `max_drawdown_12m`, `dias_queda_12m`. Cota de referência = última até a
data alvo, com no máximo 7 dias de folga (senão vazio). Pico isolado de cota (> 20% fora da mediana de 5 dias) é
descartado (`cotas_descartadas`). `salto_cota_24m` = algum dia com variação > 5%: amortização, evento de crédito ou
fundo fechado — nesses o retorno pela cota **não** é o retorno do investidor. `defasada` = última cota > 5 dias antes
da data base.

## Atualização
`python build_fundos.py` lê as datas da listagem da CVM; se nenhum arquivo usado mudou e a regra é a mesma, não faz
nada. Brutos em `%LOCALAPPDATA%/cvm_cache_fundos` (fora do repo e do OneDrive). `--forca` refaz tudo.
O diagnóstico de todas as classes (`candidatos_AAAAMM.parquet`, com a regra que cada uma falhou) fica no cache,
para recalibrar.

Dados, não recomendação de investimento.
