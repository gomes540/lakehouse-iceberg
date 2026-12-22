# Lakehouse Iceberg local

Projeto pessoal para estudar lakehouse com Iceberg.

## Stack

- Airflow 3.4.1
- MinIO (imagem comunitaria Chainguard; as imagens oficiais publicas do MinIO passaram a retornar 401)
- Iceberg
- Lakekeeper
- Trino
- dbt-trino
- Astronomer Cosmos
- PostgreSQL (um para Airflow, outro para Lakekeeper)
- Metabase Open Source

## Subir

```bash
cd /home/felipegomes/felipe/lakehouse
cp .env.example .env
docker compose build
docker compose up -d
```

## UIs

- Airflow: http://localhost:8080 (`airflow` / `airflow`)
- Trino: http://localhost:8081
- Lakekeeper: http://localhost:8181/ui/
- MinIO Console: http://localhost:9001 (`lakehouse` / `lakehouse123`)
- Metabase: http://localhost:3000 (`admin@lakehouse.local` / `Lakehouse1`)

## Visualizacao

O Metabase consulta o catalogo Iceberg pelo Trino. O driver Starburst (Trino) ja vem na imagem `metabase/metabase:v0.66.2.1`.

Conexao configurada:

- tipo: Starburst (Trino)
- host: `trino`
- porta: `8080`
- catalog: `iceberg`
- usuario: `metabase`
- senha: vazia
- SSL: desligado

Schemas: `bronze`, `silver`, `gold`.

Pergunta salva: [Receita por UF](http://localhost:3000/question/40-receita-por-uf)

## Pipeline

Na UI do Airflow, dispare a DAG `olist_lakehouse`.

Fluxo: landing Olist no MinIO -> bronze Iceberg -> Cosmos (`dbt_olist`, uma task por modelo silver/gold) -> validacao no Trino.

O Cosmos le o projeto em `/opt/airflow/dbt/olist` com `DbtTaskGroup`, profile `olist`/`dev` e execucao local.

## Parar

```bash
docker compose down
```
