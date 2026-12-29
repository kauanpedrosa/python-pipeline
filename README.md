# Python Pipeline

Pipeline de processamento de dados em Python que lê registros de um arquivo JSON, valida o identificador (`id`) de cada registro com expressão regular e persiste os registros únicos em um banco SQLite, ignorando duplicados. Ao final, imprime um resumo em JSON com as contagens do processamento.

## Problema que resolve

Arquivos JSON de entrada frequentemente contêm registros repetidos ou com identificadores malformados. Este projeto demonstra um fluxo de ingestão simples e seguro para esse cenário: somente registros com `id` válido entram no banco, cada `id` é armazenado uma única vez e executar o pipeline novamente sobre o mesmo arquivo não altera os dados já gravados (processamento idempotente).

## Tecnologias

- **Python 3.10+** — somente biblioteca padrão, sem dependências externas
- **`json`** — leitura do arquivo de entrada e serialização do payload armazenado
- **`re`** — validação do identificador por expressão regular
- **`sqlite3`** — persistência local em SQLite
- **`argparse`** — interface de linha de comando
- **`unittest`** — testes automatizados

## Funcionalidades

- Lê um arquivo JSON em dois formatos: um array de objetos ou um objeto com a chave `records` contendo o array.
- Valida o `id` de cada registro com a regex `^[A-Za-z0-9][A-Za-z0-9_-]{1,63}$`: de 2 a 64 caracteres, começando com letra ou dígito ASCII e contendo apenas letras, dígitos, `_` ou `-`.
- Registros inválidos (sem `id`, com `id` que não é string ou fora do padrão) são ignorados e contados, sem interromper o processamento dos demais.
- Persiste os registros válidos em SQLite na tabela `records`, com `id` como chave primária, o registro completo em JSON na coluna `payload` e a data/hora da primeira inserção em `created_at`.
- Trata duplicados com `INSERT OR IGNORE`: se o `id` já existe — seja repetido no mesmo arquivo ou gravado em uma execução anterior — o registro é contado como duplicado e o conteúdo já armazenado é mantido (o primeiro registro vence; não há atualização).
- Insere o lote em uma única transação: se algo falhar durante a gravação, nada é gravado parcialmente.
- Imprime o resumo do processamento em JSON (`received`, `inserted`, `invalid`, `duplicates`).
- Erros de leitura, JSON malformado ou estrutura inesperada encerram o programa com código de saída `1` e uma mensagem `Error: ...` no stderr.

## Estrutura do projeto

```
python-pipeline/
├── pipeline.py        # código do pipeline (leitura, validação, persistência e CLI)
├── sample-data.json   # dados de exemplo (sintéticos), com um duplicado e um inválido
├── test_pipeline.py   # testes automatizados com unittest
└── README.md
```

## Requisitos

- Python 3.10 ou mais recente.
- Nenhuma dependência externa: não é necessário `pip install`.

## Como executar

Na pasta do projeto:

```bash
python3 pipeline.py sample-data.json --database data/pipeline.db
```

- O primeiro argumento é o arquivo JSON de entrada.
- `--database` define o caminho do banco SQLite (a pasta é criada se não existir). Se omitido, o padrão é `pipeline.db` na pasta atual.
- `python3 pipeline.py --help` mostra as opções disponíveis.

> Em alguns sistemas o comando do Python é `python` em vez de `python3`.

### Exemplo com os dados de amostra

O `sample-data.json` contém 4 registros: dois válidos (`user_001` e `user_002`), um duplicado (`user_001` novamente) e um com `id` inválido (`"invalid id!"`).

Primeira execução:

```json
{
  "received": 4,
  "inserted": 2,
  "invalid": 1,
  "duplicates": 1
}
```

Executando novamente sobre o mesmo banco, nada novo é inserido — os registros válidos passam a contar como duplicados e o conteúdo do banco não muda:

```bash
python3 pipeline.py sample-data.json --database data/pipeline.db
```

```json
{
  "received": 4,
  "inserted": 0,
  "invalid": 1,
  "duplicates": 3
}
```

Para conferir o que foi gravado:

```bash
python3 -c "import sqlite3; c = sqlite3.connect('data/pipeline.db'); print(c.execute('SELECT id, payload FROM records ORDER BY id').fetchall())"
```

```
[('user_001', '{"id": "user_001", "name": "Alex", "role": "developer"}'), ('user_002', '{"id": "user_002", "name": "Sam", "role": "designer"}')]
```

Note que o payload de `user_001` é o do primeiro registro (`"Alex"`), e não o do duplicado (`"Alex Duplicate"`).

## Formato de entrada

Array de objetos:

```json
[
  {"id": "user_001", "name": "Alex", "role": "developer"},
  {"id": "user_002", "name": "Sam", "role": "designer"}
]
```

Ou objeto com a chave `records` (formato do `sample-data.json`):

```json
{
  "records": [
    {"id": "user_001", "name": "Alex", "role": "developer"}
  ]
}
```

Regras:

- Cada registro deve ser um objeto JSON.
- Somente o campo `id` é validado; os demais campos são aceitos como estão e preservados no `payload` gravado (com as chaves ordenadas e caracteres Unicode sem escape).
- O `id` deve ser uma string de 2 a 64 caracteres, começar com letra ou dígito ASCII e conter apenas letras, dígitos, `_` ou `-`. Por exemplo, `user_01` e `A-1` são válidos; `a` (curto demais), `_abc` (começa com `_`), `bad id` (espaço) e `usuário_01` (letra acentuada) são inválidos.

## Banco de dados

Tabela criada automaticamente se não existir:

```sql
CREATE TABLE IF NOT EXISTS records (
    id TEXT PRIMARY KEY,
    payload TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
)
```

- `id` — identificador validado; a chave primária garante a unicidade.
- `payload` — registro completo serializado em JSON.
- `created_at` — momento da primeira inserção (`CURRENT_TIMESTAMP` do SQLite, em UTC); não muda em reexecuções.

## Testes

```bash
python3 -m unittest -v
```

Os testes cobrem a validação de identificadores (incluindo os limites de 2 e 64 caracteres, `id` ausente e `id` não-string), a leitura dos dois formatos de entrada e a rejeição de estruturas inválidas, o tratamento de duplicados, a idempotência ao reprocessar a mesma entrada, a preservação do payload e o comportamento da CLI com o `sample-data.json`.

## Limitações

- É um pipeline local de demonstração, não um serviço de ingestão em produção: não há agendamento, armazenamento remoto, migrações de schema nem logging estruturado.
- O arquivo de entrada é carregado inteiro na memória; não há leitura em streaming para arquivos muito grandes.
- Apenas o `id` é validado — não há validação de schema dos demais campos.
- Duplicados são ignorados, nunca atualizados: se um registro com o mesmo `id` chegar com dados novos, o conteúdo antigo permanece.
- Os motivos de invalidação de cada registro não são listados na saída; o resumo traz apenas as contagens.
- Identificadores aceitam apenas caracteres ASCII.

## Autor

Kauan Pedrosa Marques da Silva
