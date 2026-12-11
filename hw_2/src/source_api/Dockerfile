FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    fastapi==0.115.6 \
    uvicorn==0.32.1 \
    pandas==2.2.3

COPY main.py ./

ENV PYTHONUNBUFFERED=1
EXPOSE 8001

# feeds are mounted into /app/sample_data by docker-compose
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8001"]
