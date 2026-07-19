FROM prefecthq/prefect:3-python3.12

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY flows /app/flows

CMD ["sh", "-c", "python /app/flows/gtfs_reference_etl.py --serve & python /app/flows/dwh_mart_aggregation.py --serve & wait"]
