# Painéis de crédito

Três scripts que geram uma página HTML cada:

- `painel_attribution.py`: attribution dos fundos (Attribution, Top / Bottom, Trades, Posição, Concentração)
- `peers_setores.py`: nossos fundos x peers (CVM), por setor, grupo e papel
- `carteira_altitude_ajustada.py`: carteira, fluxos e checagens da Altitude

## Rodar

1. Coloque os scripts na mesma pasta do `sql_func.py` (não incluído).
2. Copie `config_local.example.py` para `config_local.py` e preencha os nomes dos databases.
3. `python painel_attribution.py` (idem para os outros). O HTML sai na mesma pasta.

Sem credenciais ou strings de conexão no repo: a conexão vem do `sql_func.py` local.
