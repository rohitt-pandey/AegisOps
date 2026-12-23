FROM python:3.13-slim

WORKDIR /app

COPY requirements.txt pyproject.toml ./
RUN pip install --no-cache-dir -r requirements.txt

COPY src ./src
COPY infra ./infra

ENV PYTHONPATH=/app/src
EXPOSE 8000

CMD ["uvicorn", "aegisops.api:app", "--host", "0.0.0.0", "--port", "8000"]
