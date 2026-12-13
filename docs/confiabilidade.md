# Laboratorio de confiabilidade do pipeline

Este e um projeto de estudo. Os dados dos testes sao sinteticos e os testes nao
dependem de chamadas para a CoinGecko.

## Executar contratos de entrada e falhas de API

Na raiz do projeto, em um ambiente Python isolado:

```bash
python -m pip install requests==2.32.3 python-dotenv==1.0.1 SQLAlchemy==1.4.54 psycopg2-binary==2.9.10
python -m unittest discover -s tests -p test_snapshot.py -v
```

O modulo usa unittest da biblioteca padrao. Os cenarios HTTP simulam timeout,
erro HTTP e payload inesperado; nao demonstram uma politica de retries na API.

## Executar a suite com PostgreSQL

O CI cria PostgreSQL 16 efemero e executa todos os testes. Para executar localmente,
use uma instancia de laboratorio e um banco exclusivo chamado `crypto_test`.
Os testes limpam `raw.crypto_market` nesse banco antes de cada caso. Ha uma
verificacao do nome do banco antes da preparacao; nao use um banco com dados reais.

Exemplo com um unico container, sem subir Airflow, Metabase ou dbt:

```bash
docker run --rm --name crypto-tests -e POSTGRES_DB=crypto_test -e POSTGRES_USER=crypto_test -e POSTGRES_PASSWORD=local_test_only -p 127.0.0.1:55432:5432 postgres:16
```

Depois de o PostgreSQL informar que esta pronto, em outro terminal Linux/macOS:

```bash
export TEST_DATABASE_URL='postgresql+psycopg2://crypto_test:local_test_only@localhost:55432/crypto_test'
python -m unittest discover -s tests -v
```

No PowerShell:

```powershell
$env:TEST_DATABASE_URL = 'postgresql+psycopg2://crypto_test:local_test_only@localhost:55432/crypto_test'
python -m unittest discover -s tests -v
```

Sem TEST_DATABASE_URL, os tres testes de banco aparecem como ignorados, e nao como
aprovados. O resultado dos contratos locais nao substitui a execucao com PostgreSQL.

## O que cada evidencia prova

| Caso | Evidencia esperada | Limite |
| --- | --- | --- |
| Mesmo arquivo carregado duas vezes | Duas moedas continuam como duas linhas | loaded_at pode mudar |
| Mesma moeda em outro horario | Dois snapshots permanecem no historico | Nao deduplica snapshots de horarios diferentes |
| Segundo registro com numero invalido | Erro e estado anterior preservado | Nao trata erro de conexao apos commit |
| Metadata invalida, IDs ausentes/duplicados ou contagem divergente | ValueError antes de conectar | Nao valida toda a semantica dos precos |
| Timeout ou erro HTTP | Excecao propagada, sem aceitar resposta como dados | Nao implementa retries ou backoff |

## Exercicios para conseguir defender o codigo

1. Explique por que a chave e `(coin_id, snapshot_at)` e qual dado seria perdido
   se fosse apenas `coin_id`.
2. Execute o teste de carga repetida e confira a contagem no PostgreSQL.
3. Troque o timestamp da fixture. Antes de executar, preveja a nova contagem.
4. Explique o que aconteceria se cada INSERT fosse confirmado isoladamente.
5. Crie um caso com timestamp sem fuso e explique por que ele deve ser rejeitado.
6. Descreva a diferenca entre reprocessar o arquivo raw e consultar novamente a API.
7. Investigue a limitacao de selecionar o arquivo mais recente no Airflow e proponha
   como transportar o caminho produzido na tarefa de ingestao ate a tarefa de carga.

## Fontes tecnicas

- [SQLAlchemy 1.4: transacoes e conexoes](https://docs.sqlalchemy.org/en/14/core/connections.html)
- [Python: erros e excecoes](https://docs.python.org/pt-br/3/tutorial/errors.html)
- [PostgreSQL: INSERT e ON CONFLICT](https://www.postgresql.org/docs/current/sql-insert.html)
