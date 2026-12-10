FROM apache/spark:4.0.0

USER root

WORKDIR /opt/spark-app

# ---------------------------------------------------------
# Install Spark application dependencies
# ---------------------------------------------------------

COPY requirements.txt .

RUN pip3 install --no-cache-dir -r requirements.txt

# ---------------------------------------------------------
# Copy application packages and executable jobs
# ---------------------------------------------------------

COPY app ./app
COPY config ./config
COPY tests ./tests

COPY run_bronze.py .
COPY run_silver.py .
COPY run_silver_batch.py .
COPY run_gold.py .
COPY export_gold_to_csv.py .
COPY inspect_duplicates.py .

# ---------------------------------------------------------
# Prepare configured runtime directories
# ---------------------------------------------------------

RUN mkdir -p \
    /opt/spark-app/app/data/bronze \
    /opt/spark-app/app/data/silver \
    /opt/spark-app/app/data/quarantine \
    /opt/spark-app/app/data/checkpoint/checkpoint_bronze \
    /opt/spark-app/app/data/checkpoint/checkpoint_silver \
    /opt/spark-app/gold \
    /opt/spark-app/bi_export

# ---------------------------------------------------------
# Configure Python imports and default container command
# ---------------------------------------------------------

ENV PYTHONPATH=/opt/spark-app

CMD ["python3", "run_gold.py"]
