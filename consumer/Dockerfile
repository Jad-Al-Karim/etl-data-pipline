FROM python:3.12.16-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /srv
COPY consumer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY consumer/app ./app
COPY migrations /app/migrations
RUN useradd --system --uid 10001 consumer
USER consumer
# exec form: python is PID 1 and receives SIGTERM directly (clean shutdown).
CMD ["python", "-m", "app.main"]
