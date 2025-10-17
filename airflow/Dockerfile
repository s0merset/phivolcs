FROM apache/airflow:2.8.1

USER airflow

# Install Python packages in the correct user context
RUN pip install --no-cache-dir \
    requests \
    beautifulsoup4 \
    confluent_kafka \
    pandas
    selenium

