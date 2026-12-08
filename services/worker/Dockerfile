FROM python:3.12.8-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY contracts contracts
COPY ml ml
COPY models models
COPY services/worker/app.py worker.py
CMD ["python", "worker.py"]
