FROM bitnami/spark:3.5.1

USER root
RUN pip install psycopg2-binary faker pandas kafka-python

# Postgres JDBC driver so spark-submit can talk to PostgreSQL/RDS
ADD https://jdbc.postgresql.org/download/postgresql-42.7.2.jar /opt/bitnami/spark/jars/

WORKDIR /workspace
