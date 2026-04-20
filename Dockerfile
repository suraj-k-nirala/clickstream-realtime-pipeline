FROM apache/spark:3.4.0

USER root

RUN pip install psycopg2-binary kafka-python

USER spark
