# Lakehouse Iceberg local

Ambiente local de estudo de um lakehouse com Apache Iceberg. O projeto sobe, em Docker, um pipeline medalhão (`landing` -> `bronze` -> `silver` -> `gold`) sobre o dataset público da Olist, e deixa as tabelas prontas para consulta SQL e visualização.

O objetivo é reproduzir, em uma máquina só, o desenho típico de um lakehouse:

- arquivos brutos em object storage
- tabelas Iceberg no warehouse
- catálogo REST para metadados
- motor SQL para transformar e consultar
- orquestrador para executar o pipeline
- ferramenta de BI para explorar o resultado

Este repositório é para aprendizado. As senhas e chaves são locais e não devem ir para produção.

## Arquitetura

```text
                    +------------------+
                    |  GitHub (Olist)  |
                    |  CSVs públicos   |
                    +--------+---------+
                             |
                             v
 +-------------+     +-------+--------+     +------------------+
 |   Airflow   | --> |     MinIO      | --> |    Lakekeeper    |
 | orquestra   |     | landing/       |     | catálogo Iceberg |
 | a DAG       |     | warehouse      |     | REST             |
 +------+------+     +-------+--------+     +--------+---------+
        |                    ^                       ^
        |                    |                       |
        |            arquivos Parquet/Iceberg        |
        |                    |                       |
        v                    |                       |
 +------+------+     +-------+--------+     +--------+---------+
 |     dbt     | --> |     Trino      | --> |     Metabase     |
 | silver/gold |     | SQL no Iceberg |     | visualização     |
 +-------------+     +----------------+     +------------------+
```

Fluxo de dados:

1. A DAG `olist_lakehouse` baixa os CSVs da Olist e grava no bucket `landing` do MinIO.
2. O job de bronze lê esses CSVs, cria os namespaces `bronze`, `silver` e `gold` no Lakekeeper e grava tabelas Iceberg no bucket `warehouse`.
3. O dbt, executado pelo Cosmos dentro do Airflow, lê o bronze pelo Trino e materializa as tabelas silver e gold.
4. Um job final consulta o gold no Trino e falha se alguma tabela esperada estiver vazia.
5. O Metabase consulta o mesmo catálogo Iceberg pelo Trino.

O Iceberg entra como formato de tabela: os dados ficam em arquivos no MinIO, e o Lakekeeper guarda o catálogo (schemas, snapshots, localização dos arquivos). Trino, dbt e PyIceberg falam com esse catálogo em vez de apontar direto para pastas soltas.

## O que cada ferramenta faz

| Ferramenta | Papel neste projeto |
| --- | --- |
| **Docker Compose** | Sobe e conecta todos os serviços na rede `lakehouse`. |
| **Airflow 3.4.1** | Orquestra a DAG `olist_lakehouse`. Usa CeleryExecutor, com API server, scheduler, DAG processor, worker e triggerer. |
| **PostgreSQL 16** | Banco de metadados do Airflow. |
| **Redis** | Fila do Celery entre scheduler e workers. |
| **MinIO** | Object storage compatível com S3. Guarda os CSVs em `landing` e os arquivos Iceberg em `warehouse`. A imagem é a comunitária da Chainguard, porque as imagens oficiais públicas do MinIO passaram a retornar 401. |
| **PostgreSQL 17** | Banco de metadados do Lakekeeper. |
| **Lakekeeper** | Catálogo REST do Iceberg. Recebe creates/loads de tabela e aponta o warehouse para o MinIO. |
| **Apache Iceberg** | Formato de tabela do lakehouse. Não sobe como serviço próprio: aparece nas tabelas gerenciadas pelo Lakekeeper. |
| **Trino** | Motor SQL. Lê e escreve Iceberg pelo catálogo REST e é o backend do dbt e do Metabase. |
| **dbt-trino** | Transforma bronze em silver e gold com SQL. Cada modelo vira uma tabela Iceberg. |
| **Astronomer Cosmos** | Transforma o projeto dbt em tasks do Airflow, uma por modelo. |
| **PyIceberg / boto3 / pandas** | Jobs Python que baixam os CSVs, gravam no MinIO e criam as tabelas bronze. |
| **Metabase Open Source** | UI de visualização. Consulta o Trino; a conexão e o dashboard são configurados depois que o pipeline rodou. |

Serviços auxiliares que o Compose executa uma vez na subida:

- `minio-init`: cria os buckets `landing` e `warehouse`
- `lakekeeper-migrate`: aplica as migrations do catálogo
- `lakekeeper-bootstrap`: cria o warehouse `olist` apontando para o MinIO

## Camadas de dados

| Camada | Onde fica | Conteúdo |
| --- | --- | --- |
| Landing | `s3://landing/olist/` | CSVs originais da Olist |
| Bronze | `iceberg.bronze.*` | CSVs carregados como tabelas Iceberg, sem regra de negócio |
| Silver | `iceberg.silver.*` | Tipos ajustados e registros sem chave removidos |
| Gold | `iceberg.gold.*` | Agregados para análise |

Tabelas bronze: `orders`, `order_items`, `customers`, `products`.

Modelos silver: `silver_orders`, `silver_order_items`, `silver_customers`, `silver_products`.

Modelos gold:

- `gold_orders_daily`: pedidos, receita e frete por dia
- `gold_sales_by_state`: pedidos, receita e frete por UF do cliente

Fonte dos CSVs: [olist/work-at-olist-data](https://github.com/olist/work-at-olist-data/tree/master/datasets).

## Estrutura do repositório

```text
.
|-- dags/olist_lakehouse.py      # DAG: landing -> bronze -> dbt -> validação
|-- jobs/                        # scripts Python executados pelo Airflow
|-- dbt/olist/                   # projeto dbt (silver e gold)
|-- trino/                       # configuração do Trino e do catálogo Iceberg
|-- scripts/                     # bootstrap de buckets e warehouse
|-- docker-compose.yaml
|-- Dockerfile                   # imagem do Airflow com dbt, Cosmos e PyIceberg
|-- requirements.txt
|-- .env.example
`-- README.md
```

## Pré-requisitos

- Docker Engine com o plugin Compose (`docker compose`)
- 8 GB de RAM livres, de preferência
- portas livres: `3000`, `8080`, `8081`, `8181`, `9000`, `9001`
- acesso à internet para baixar imagens Docker e os CSVs da Olist

Não é necessário instalar Airflow, Trino, dbt ou Java na máquina. Tudo roda nos containers.

## Como replicar

### 1. Clonar o repositório

```bash
git clone https://github.com/gomes540/lakehouse-iceberg.git
cd lakehouse-iceberg
```

### 2. Criar o arquivo de ambiente

```bash
cp .env.example .env
```

Gere uma `FERNET_KEY` válida e coloque no `.env`. Sem isso o Airflow não sobe:

```bash
docker run --rm apache/airflow:3.4.1 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Ajuste também o `AIRFLOW_UID` para o usuário da sua máquina:

```bash
id -u
```

No Linux e no WSL o valor costuma ser `1000`. No `.env`, as variáveis ficam assim:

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

### 4. Subir os serviços

```bash
docker compose up -d
```

Na primeira subida o Compose baixa as imagens, cria os buckets, inicializa o Lakekeeper e só então libera Trino, Airflow e Metabase. Espere os serviços principais ficarem saudáveis:

```bash
docker compose ps
```

Acompanhe os logs se algum container reiniciar:

```bash
docker compose logs -f lakekeeper-bootstrap airflow-init trino metabase
```

O Metabase pode levar um ou dois minutos para abrir a UI.

### 5. Conferir as interfaces

| Serviço | URL | Acesso |
| --- | --- | --- |
| Airflow | http://localhost:8080 | `airflow` / `airflow` |
| Trino | http://localhost:8081 | usuário livre, sem senha |
| Lakekeeper | http://localhost:8181/ui/ | sem login neste ambiente |
| MinIO Console | http://localhost:9001 | `lakehouse` / `lakehouse123` |
| Metabase | http://localhost:3000 | criar o admin no primeiro acesso |

### 6. Executar o pipeline

Na UI do Airflow, abra a DAG `olist_lakehouse` e dispare um run manual.

Pelo terminal:

```bash
docker compose exec airflow-apiserver airflow dags trigger olist_lakehouse
```

A DAG não tem schedule: ela só roda quando alguém dispara.

Ordem das tasks:

1. `land_olist`: baixa os 4 CSVs e grava em `s3://landing/olist/`
2. `load_bronze`: cria os namespaces e grava `iceberg.bronze.*`
3. `dbt_olist`: o Cosmos executa cada modelo silver e gold
4. `validate_gold`: confere se bronze, silver e gold têm linhas

O run termina com sucesso quando `validate_gold` imprime `Gold validation succeeded`.

### 7. Consultar as tabelas no Trino

Na UI do Trino, ou pelo CLI:

```bash
docker compose exec trino trino --execute "SHOW SCHEMAS FROM iceberg"
docker compose exec trino trino --execute "SELECT * FROM iceberg.gold.gold_sales_by_state ORDER BY revenue DESC"
```

Consultas úteis:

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
   - usuário: `metabase`
   - senha: vazia
   - SSL: desligado
3. Salve e sincronize o schema.
4. Crie perguntas em cima de `gold.gold_sales_by_state` e `gold.gold_orders_daily`.

Use o host `trino` e a porta `8080`, porque o Metabase fala com o Trino pela rede interna do Compose. A porta `8081` vale só para acesso a partir da sua máquina.

## Como o pipeline é executado por dentro

A DAG está em `dags/olist_lakehouse.py`:

```text
land_olist >> load_bronze >> dbt_olist >> validate_gold
```

`land_olist` e `load_bronze` chamam scripts em `jobs/`. O grupo `dbt_olist` usa:

- projeto em `/opt/airflow/dbt/olist`
- profile `olist`, target `dev`
- execução local do dbt dentro do worker
- `LoadMode.DBT_LS` para descobrir os modelos

O dbt conecta no Trino em `trino:8080`, catálogo `iceberg`. Os modelos silver vão para o schema `silver`; os gold, para `gold`. A macro `generate_schema_name` usa o schema customizado sem prefixar o schema padrão do profile.

## Comandos úteis

Subir de novo sem rebuild:

```bash
docker compose up -d
```

Rebuild depois de mudar `requirements.txt` ou o `Dockerfile`:

```bash
docker compose build
docker compose up -d
```

Ver logs de um serviço:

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

**Airflow não inicia.** Confira se `FERNET_KEY` no `.env` é uma chave Fernet válida, não o placeholder do `.env.example`.

**DAG não aparece.** Espere o `airflow-dag-processor` ficar healthy e atualize a UI. Os arquivos em `dags/` são montados no container.

**`land_olist` falha.** A task precisa baixar os CSVs do GitHub. Verifique internet e proxy.

**`load_bronze` ou dbt falham.** Confirme se `lakekeeper-bootstrap` terminou com sucesso e se o Trino está healthy. Sem o warehouse `olist`, o catálogo Iceberg não responde.

**Metabase não conecta no Trino.** O host precisa ser `trino`, não `localhost`. O catálogo precisa ser `iceberg`.

**Pouca memória.** Trino, Airflow e Metabase juntos pesam. Feche outros containers ou aumente a memória do Docker.

## Observações

- MinIO, Lakekeeper, Trino e Metabase estão sem autenticação forte de propósito, para o laboratório local.
- `config/` é gerado pelo Airflow na subida e não vai para o Git.
- Os dados do pipeline ficam nos volumes Docker. `docker compose down` preserva esses dados; `docker compose down -v` apaga.
