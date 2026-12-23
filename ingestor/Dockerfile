FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
RUN pip install --no-cache-dir "psycopg[binary]==3.3.4" "paho-mqtt==2.1.0"
COPY main.py .
USER nobody
CMD ["python", "main.py"]
