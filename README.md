# Painéis de crédito

Três scripts que geram uma página HTML cada:

- `painel_attribution.py`: attribution dos fundos (Attribution, Top / Bottom, Trades, Posição, Concentração)
- `peers_setores.py`: nossos fundos x peers (CVM), por setor, grupo e papel; retorno × risco da carteira dos peers
- `carteira_altitude_ajustada.py`: carteira, fluxos e checagens da Altitude

## Rodar

1. Coloque os scripts na mesma pasta do `sql_func.py` (não incluído), com a pasta `ref/` ao lado.
2. Copie `config_local.example.py` para `config_local.py` e preencha os nomes dos databases.
3. `python painel_attribution.py` (idem para os outros). O HTML sai na mesma pasta.

Sem credenciais ou strings de conexão no repo: a conexão vem do `sql_func.py` local.

## `ref/`: referência pública

Tabelas geradas só com dados públicos (SND, B3, CVM, ANBIMA). O `peers_setores.py` só lê:

| Arquivo | Conteúdo |
|---|---|
| `debentures.csv.gz` | código → ISIN, emissor, CNPJ do emissor (com confiança), setor, indexador, datas |
| `emissores_financeiros.csv.gz` | DL/EBITDA LTM e contas por emissor (CVM DFP/ITR, 8 trimestres) |
| `emissores_grupo_setor.csv.gz` | grupo econômico e setor por CNPJ emissor |
| `fundos_universo.csv.gz` / `fundos_retornos.csv.gz` | fundos de crédito privado (CVM) e retornos 1M–24M pela cota |

Regras e cobertura: `ref/REGRAS_*.md`.

**Atualizar** (quando quiser; nada é agendado):

```
python ref/atualizar_referencia.py          # incremental: só o que mudou na fonte
python ref/atualizar_referencia.py --full   # refaz tudo
```

No dia a dia o painel faz no máximo uma checagem leve por dia, em segundo plano. Se houver novidade, ele roda o
incremental e grava o delta no cache local, não no repo. Sem rede, ele pula a checagem e usa o `ref/` que tem.
A aba Dados e método mostra a data da referência e o que mudou.

## Arquivos que você fornece (`peers_setores.py`)

Ficam em `<CE_DADOS_DIR>\peers\configuracoes\`, fora do repo.

- `peers_grupos.json` (**obrigatório**): os grupos de peers de cada fundo. Gere com
  `python peers_setores.py --importar-peers Tabela_de_Peers_de_Mercado.xlsx` ou escreva à mão:

  ```json
  {"versao": 1,
   "grupos": {"Dual":      [{"cnpj": "00.000.000/0001-00", "nome": "Fundo A"}],
              "Precision": [{"cnpj": "11.111.111/0001-11", "nome": "Fundo B"}],
              "Prev":      [{"cnpj": "22.222.222/0001-22", "nome": "Fundo C"}]},
   "excluidos": []}
  ```

- `ativos_monitorados.json` (opcional): é a lista de códigos B3 dos ativos monitorados. Também dá para editar na própria página e exportar.

  ```json
  ["ABCD11", "EFGH21"]
  ```

Opcionais: `emissores_confirmados.json` e `classificacao_ativos_usuario.json`. Quando existem, mandam sobre a
referência automática. Sem eles, o CNPJ do emissor e o grupo/setor que faltam vêm de `ref/`.
