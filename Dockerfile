FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir "psycopg[binary]>=3.2,<4" "pymongo>=4.10,<5"
COPY *.py ./
USER 10001
ENTRYPOINT ["python", "-B", "sync.py"]
CMD ["once"]
