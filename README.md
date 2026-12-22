# Lakehouse Iceberg local

Ambiente local de estudo de um lakehouse com Apache Iceberg. O projeto sobe, em Docker, um pipeline medalhao (`landing` -> `bronze` -> `silver` -> `gold`) sobre o dataset publico da Olist, e deixa as tabelas prontas para consulta SQL e visualizacao.

O objetivo e reproduzir, em uma maquina so, o desenho tipico de um lakehouse:

- arquivos brutos em object storage
- tabelas Iceberg no warehouse
- catalogo REST para metadados
- motor SQL para transformar e consultar
- orquestrador para executar o pipeline
- ferramenta de BI para explorar o resultado

Este repositorio e para aprendizado. As senhas e chaves sao locais e nao devem ir para producao.

## Arquitetura

```text
                    +------------------+
                    |  GitHub (Olist)  |
                    |  CSVs publicos   |
                    +--------+---------+
                             |
                             v
 +-------------+     +-------+--------+     +------------------+
 |   Airflow   | --> |     MinIO      | --> |    Lakekeeper    |
 | orquestra   |     | landing/       |     | catalogo Iceberg |
 | a DAG       |     | warehouse      |     | REST             |
 +------+------+     +-------+--------+     +--------+---------+
        |                    ^                       ^
        |                    |                       |
        |            arquivos Parquet/Iceberg        |
        |                    |                       |
        v                    |                       |
 +------+------+     +-------+--------+     +--------+---------+
 |     dbt     | --> |     Trino      | --> |     Metabase     |
 | silver/gold |     | SQL no Iceberg |     | visualizacao     |
 +-------------+     +----------------+     +------------------+
```

Fluxo de dados:

1. A DAG `olist_lakehouse` baixa os CSVs da Olist e grava no bucket `landing` do MinIO.
2. O job de bronze le esses CSVs, cria os namespaces `bronze`, `silver` e `gold` no Lakekeeper e grava tabelas Iceberg no bucket `warehouse`.
3. O dbt, executado pelo Cosmos dentro do Airflow, le o bronze pelo Trino e materializa as tabelas silver e gold.
4. Um job final consulta o gold no Trino e falha se alguma tabela esperada estiver vazia.
5. O Metabase consulta o mesmo catalogo Iceberg pelo Trino.

O Iceberg entra como formato de tabela: os dados ficam em arquivos no MinIO, e o Lakekeeper guarda o catalogo (schemas, snapshots, localizacao dos arquivos). Trino, dbt e PyIceberg falam com esse catalogo em vez de apontar direto para pastas soltas.

## O que cada ferramenta faz

| Ferramenta | Papel neste projeto |
| --- | --- |
| **Docker Compose** | Sobe e conecta todos os servicos na rede `lakehouse`. |
| **Airflow 3.4.1** | Orquestra a DAG `olist_lakehouse`. Usa CeleryExecutor, com API server, scheduler, DAG processor, worker e triggerer. |
| **PostgreSQL 16** | Banco de metadados do Airflow. |
| **Redis** | Fila do Celery entre scheduler e workers. |
| **MinIO** | Object storage compativel com S3. Guarda os CSVs em `landing` e os arquivos Iceberg em `warehouse`. A imagem e a comunitaria da Chainguard, porque as imagens oficiais publicas do MinIO passaram a retornar 401. |
| **PostgreSQL 17** | Banco de metadados do Lakekeeper. |
| **Lakekeeper** | Catalogo REST do Iceberg. Recebe creates/loads de tabela e aponta o warehouse para o MinIO. |
| **Apache Iceberg** | Formato de tabela do lakehouse. Nao sobe como servico proprio: aparece nas tabelas gerenciadas pelo Lakekeeper. |
| **Trino** | Motor SQL. Le e escreve Iceberg pelo catalogo REST e e o backend do dbt e do Metabase. |
| **dbt-trino** | Transforma bronze em silver e gold com SQL. Cada modelo vira uma tabela Iceberg. |
| **Astronomer Cosmos** | Transforma o projeto dbt em tasks do Airflow, uma por modelo. |
| **PyIceberg / boto3 / pandas** | Jobs Python que baixam os CSVs, gravam no MinIO e criam as tabelas bronze. |
| **Metabase Open Source** | UI de visualizacao. Consulta o Trino; a conexao e o dashboard sao configurados depois que o pipeline rodou. |

Servicos auxiliares que o Compose executa uma vez na subida:

- `minio-init`: cria os buckets `landing` e `warehouse`
- `lakekeeper-migrate`: aplica as migrations do catalogo
- `lakekeeper-bootstrap`: cria o warehouse `olist` apontando para o MinIO

## Camadas de dados

| Camada | Onde fica | Conteudo |
| --- | --- | --- |
| Landing | `s3://landing/olist/` | CSVs originais da Olist |
| Bronze | `iceberg.bronze.*` | CSVs carregados como tabelas Iceberg, sem regra de negocio |
| Silver | `iceberg.silver.*` | Tipos ajustados e registros sem chave removidos |
| Gold | `iceberg.gold.*` | Agregados para analise |

Tabelas bronze: `orders`, `order_items`, `customers`, `products`.

Modelos silver: `silver_orders`, `silver_order_items`, `silver_customers`, `silver_products`.

Modelos gold:

- `gold_orders_daily`: pedidos, receita e frete por dia
- `gold_sales_by_state`: pedidos, receita e frete por UF do cliente

Fonte dos CSVs: [olist/work-at-olist-data](https://github.com/olist/work-at-olist-data/tree/master/datasets).

## Estrutura do repositorio

```text
.
|-- dags/olist_lakehouse.py      # DAG: landing -> bronze -> dbt -> validacao
|-- jobs/                        # scripts Python executados pelo Airflow
|-- dbt/olist/                   # projeto dbt (silver e gold)
|-- trino/                       # configuracao do Trino e do catalogo Iceberg
|-- scripts/                     # bootstrap de buckets e warehouse
|-- docker-compose.yaml
|-- Dockerfile                   # imagem do Airflow com dbt, Cosmos e PyIceberg
|-- requirements.txt
|-- .env.example
`-- README.md
```

## Pre-requisitos

- Docker Engine com o plugin Compose (`docker compose`)
- 8 GB de RAM livres, de preferencia
- portas livres: `3000`, `8080`, `8081`, `8181`, `9000`, `9001`
- acesso a internet para baixar imagens Docker e os CSVs da Olist

Nao e necessario instalar Airflow, Trino, dbt ou Java na maquina. Tudo roda nos containers.

## Como replicar

### 1. Clonar o repositorio

```bash
git clone https://github.com/gomes540/lakehouse.git
cd lakehouse
```

### 2. Criar o arquivo de ambiente

```bash
cp .env.example .env
```

Gere uma `FERNET_KEY` valida e coloque no `.env`. Sem isso o Airflow nao sobe:

```bash
docker run --rm apache/airflow:3.4.1 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Ajuste tambem o `AIRFLOW_UID` para o usuario da sua maquina:

```bash
id -u
```

No Linux e no WSL o valor costuma ser `1000`. No `.env`, as variaveis ficam assim:

```bash
AIRFLOW_UID=1000
AIRFLOW_PROJ_DIR=.
FERNET_KEY=<cole-a-chave-gerada>
AIRFLOW__API_AUTH__JWT_SECRET=lakehouse_jwt_secret
MINIO_ROOT_USER=lakehouse
MINIO_ROOT_PASSWORD=lakehouse123
LAKEKEEPER_PG_PASSWORD=lakekeeper
```

### 3. Construir a imagem do Airflow

```bash
docker compose build
```

A imagem parte de `apache/airflow:3.4.1` e instala `dbt-trino`, Cosmos, PyIceberg, Trino client, boto3 e pandas.

### 4. Subir os servicos

```bash
docker compose up -d
```

Na primeira subida o Compose baixa as imagens, cria os buckets, inicializa o Lakekeeper e so entao libera Trino, Airflow e Metabase. Espere os servicos principais ficarem saudaveis:

```bash
docker compose ps
```

Acompanhe os logs se algum container reiniciar:

```bash
docker compose logs -f lakekeeper-bootstrap airflow-init trino metabase
```

O Metabase pode levar um ou dois minutos para abrir a UI.

### 5. Conferir as interfaces

| Servico | URL | Acesso |
| --- | --- | --- |
| Airflow | http://localhost:8080 | `airflow` / `airflow` |
| Trino | http://localhost:8081 | usuario livre, sem senha |
| Lakekeeper | http://localhost:8181/ui/ | sem login neste ambiente |
| MinIO Console | http://localhost:9001 | `lakehouse` / `lakehouse123` |
| Metabase | http://localhost:3000 | criar o admin no primeiro acesso |

### 6. Executar o pipeline

Na UI do Airflow, abra a DAG `olist_lakehouse` e dispare um run manual.

Pelo terminal:

```bash
docker compose exec airflow-apiserver airflow dags trigger olist_lakehouse
```

A DAG nao tem schedule: ela so roda quando alguem dispara.

Ordem das tasks:

1. `land_olist`: baixa os 4 CSVs e grava em `s3://landing/olist/`
2. `load_bronze`: cria os namespaces e grava `iceberg.bronze.*`
3. `dbt_olist`: o Cosmos executa cada modelo silver e gold
4. `validate_gold`: confere se bronze, silver e gold tem linhas

O run termina com sucesso quando `validate_gold` imprime `Gold validation succeeded`.

### 7. Consultar as tabelas no Trino

Na UI do Trino, ou pelo CLI:

```bash
docker compose exec trino trino --execute "SHOW SCHEMAS FROM iceberg"
docker compose exec trino trino --execute "SELECT * FROM iceberg.gold.gold_sales_by_state ORDER BY revenue DESC"
```

Consultas uteis:

```sql
SELECT count(*) FROM iceberg.bronze.orders;
SELECT count(*) FROM iceberg.silver.silver_orders;
SELECT * FROM iceberg.gold.gold_orders_daily ORDER BY order_date;
SELECT * FROM iceberg.gold.gold_sales_by_state ORDER BY revenue DESC;
```

### 8. Configurar o Metabase

O Metabase sobe vazio. Depois do primeiro login:

1. Em **Admin > Databases > Add database**, escolha **Starburst (Trino)**.
2. Preencha:
   - host: `trino`
   - porta: `8080`
   - catalog: `iceberg`
   - usuario: `metabase`
   - senha: vazia
   - SSL: desligado
3. Salve e sincronize o schema.
4. Crie perguntas em cima de `gold.gold_sales_by_state` e `gold.gold_orders_daily`.

Use o host `trino` e a porta `8080`, porque o Metabase fala com o Trino pela rede interna do Compose. A porta `8081` vale so para acesso a partir da sua maquina.

## Como o pipeline e executado por dentro

A DAG esta em `dags/olist_lakehouse.py`:

```text
land_olist >> load_bronze >> dbt_olist >> validate_gold
```

`land_olist` e `load_bronze` chamam scripts em `jobs/`. O grupo `dbt_olist` usa:

- projeto em `/opt/airflow/dbt/olist`
- profile `olist`, target `dev`
- execucao local do dbt dentro do worker
- `LoadMode.DBT_LS` para descobrir os modelos

O dbt conecta no Trino em `trino:8080`, catalogo `iceberg`. Os modelos silver vao para o schema `silver`; os gold, para `gold`. A macro `generate_schema_name` usa o schema customizado sem prefixar o schema padrao do profile.

## Comandos uteis

Subir de novo sem rebuild:

```bash
docker compose up -d
```

Rebuild depois de mudar `requirements.txt` ou o `Dockerfile`:

```bash
docker compose build
docker compose up -d
```

Ver logs de um servico:

```bash
docker compose logs -f airflow-worker
```

Parar os containers e manter os volumes:

```bash
docker compose down
```

Parar e apagar dados locais (Postgres, MinIO, Metabase):

```bash
docker compose down -v
```

## Problemas comuns

**Porta ocupada.** Pare o processo que usa `8080`, `8081`, `3000`, `8181`, `9000` ou `9001`, ou altere o mapeamento no `docker-compose.yaml`.

**Airflow nao inicia.** Confira se `FERNET_KEY` no `.env` e uma chave Fernet valida, nao o placeholder do `.env.example`.

**DAG nao aparece.** Espere o `airflow-dag-processor` ficar healthy e atualize a UI. Os arquivos em `dags/` sao montados no container.

**`land_olist` falha.** A task precisa baixar os CSVs do GitHub. Verifique internet e proxy.

**`load_bronze` ou dbt falham.** Confirme se `lakekeeper-bootstrap` terminou com sucesso e se o Trino esta healthy. Sem o warehouse `olist`, o catalogo Iceberg nao responde.

**Metabase nao conecta no Trino.** O host precisa ser `trino`, nao `localhost`. O catalogo precisa ser `iceberg`.

**Pouca memoria.** Trino, Airflow e Metabase juntos pesam. Feche outros containers ou aumente a memoria do Docker.

## Observacoes

- MinIO, Lakekeeper, Trino e Metabase estao sem autenticacao forte de proposito, para o laboratorio local.
- `config/` e gerado pelo Airflow na subida e nao vai para o Git.
- Os dados do pipeline ficam nos volumes Docker. `docker compose down` preserva esses dados; `docker compose down -v` apaga.
