FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir "telethon>=1.35.0" "python-dotenv>=1.0.0" "ctrader-open-api>=0.9.0" "service_identity>=24.1.0"

COPY telegram_bridge.py ctrader_executor.py email_notifier.py persistence.py ./

ENV PYTHONUNBUFFERED=1
CMD ["python", "telegram_bridge.py"]
