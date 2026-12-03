FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd --create-home --uid 10001 simulador
COPY lima_sim ./lima_sim
COPY datos ./datos

USER simulador
ENV DESTINO=kafka PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "lima_sim"]
