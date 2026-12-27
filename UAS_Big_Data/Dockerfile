# Docker Container (Python) untuk pipeline UAS: ETL (pandas) dan ELT (extract-load Python + transform SQL).
FROM python:3.12-slim-bookworm
WORKDIR /work
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
ENV PYTHONUNBUFFERED=1
CMD ["python", "src/etl_pipeline.py"]
