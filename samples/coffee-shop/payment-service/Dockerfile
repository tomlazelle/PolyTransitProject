# Build context: the repository root.   docker build -f samples/coffee-shop/payment-service/Dockerfile .
FROM python:3.12-slim
WORKDIR /app
COPY python ./python
RUN pip install --no-cache-dir ./python
COPY samples/coffee-shop/payment-service/app.py .
CMD ["python", "-u", "app.py"]
