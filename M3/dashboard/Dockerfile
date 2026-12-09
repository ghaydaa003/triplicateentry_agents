# Kestrel M3 dashboard image. Owner: Hesham.
# Built by docker compose with build: ./dashboard, so this folder is all it sees.

# A small official Python image.
FROM python:3.12-slim

# Everything below happens inside /app in the container.
WORKDIR /app

# Install the packages first, in their own layer: Docker reuses this layer on
# the next build as long as requirements.txt has not changed, so rebuilding
# after a code change takes seconds instead of minutes.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Then copy the app itself (Home.py, helpers.py, pages/).
COPY . .

# Streamlit's port. docker compose maps it to localhost:8501.
EXPOSE 8501

# 0.0.0.0 = accept connections from outside the container (from your browser).
CMD ["streamlit", "run", "Home.py", \
     "--server.port", "8501", "--server.address", "0.0.0.0", \
     "--browser.gatherUsageStats", "false"]
