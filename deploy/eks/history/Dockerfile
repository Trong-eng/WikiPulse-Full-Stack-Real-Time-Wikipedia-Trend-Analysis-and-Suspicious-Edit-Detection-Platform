FROM python:3.11-slim

WORKDIR /app
COPY ingestion/collector/requirements-eks-transfer.txt /tmp/requirements-eks-transfer.txt
RUN pip install --no-cache-dir -r /tmp/requirements-eks-transfer.txt
COPY ingestion/collector/app/history_eks_transfer.py ingestion/collector/app/history_eks_s3.py /app/ingestion/collector/app/

CMD ["python", "-m", "ingestion.collector.app.history_eks_s3", "--help"]
