FROM python:3.12-slim

WORKDIR /app

COPY requirements-ctrader.txt .
RUN pip install --no-cache-dir -r requirements-ctrader.txt

COPY telegram_bridge.py ctrader_executor.py persistence.py ./

ENV PYTHONUNBUFFERED=1
CMD ["python", "telegram_bridge.py"]
