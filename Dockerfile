FROM python:3.11-slim

WORKDIR /app

COPY src/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY src /app

ENV PYTHONUNBUFFERED=1

CMD ["python", "main.py"]
