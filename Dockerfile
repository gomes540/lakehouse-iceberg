FROM apache/airflow:3.4.1

ARG AIRFLOW_VERSION=3.4.1

COPY requirements.txt /

RUN pip install --upgrade pip setuptools wheel
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}"
RUN pip install --no-cache-dir --prefer-binary -r /requirements.txt

WORKDIR /opt/airflow

USER airflow
