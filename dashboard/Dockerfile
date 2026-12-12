FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir streamlit plotly pandas psycopg2-binary

COPY . .

EXPOSE 8505

CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.port=8505"]