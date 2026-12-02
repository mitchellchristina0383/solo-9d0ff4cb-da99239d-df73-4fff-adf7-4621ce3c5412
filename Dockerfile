FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /srv

COPY app/requirements.txt /srv/requirements.txt
RUN pip install --no-cache-dir -r /srv/requirements.txt

COPY app/ /srv/

EXPOSE 8000 8001 8002
CMD ["uvicorn", "collector:app", "--host", "0.0.0.0", "--port", "8000"]
