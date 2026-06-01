FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .

ENV PORT=8000
ENV MOCK_MODE=false

EXPOSE 8000
CMD ["python", "run.py"]
