FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY src/__init__.py /app/src/__init__.py
COPY src/simulator.py /app/src/simulator.py
COPY src/ingest.py /app/src/ingest.py
COPY config/campus.json /app/config/campus.json

CMD ["python", "-m", "src.simulator"]
