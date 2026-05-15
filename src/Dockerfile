FROM mcr.microsoft.com/playwright/python:v1.59.0-jammy
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN playwright install chromium
COPY src/ .
ENV PYTHONPATH=/app
CMD ["python", "main.py"]