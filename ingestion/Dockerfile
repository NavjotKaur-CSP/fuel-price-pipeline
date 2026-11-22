# Ingestion microservice: reads the monthly slice of the source file and writes it unchanged
# (as Parquet) to the bronze layer of the data lake.
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py .
# run as the shared pipeline user (not root)
USER 185:0
EXPOSE 8000
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
