FROM python:3.12-slim
RUN pip install --no-cache-dir streamlit sqlalchemy "psycopg[binary]"
WORKDIR /app
EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]
