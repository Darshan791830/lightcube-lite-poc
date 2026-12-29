FROM python:3.12-slim
WORKDIR /opt/lightcube
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "app.main"]
CMD ["dispatcher"]
