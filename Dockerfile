FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY bot.py helpers.py .

# Secrets come from the host's environment variables
# (BOT_TOKEN, API_ID, API_HASH, SESSION_STRING, OWNER_ID).
# Never bake a .env file into the image.
# Attach a persistent volume at /app/data so forwarding progress
# (data/state.json) survives restarts; without it, a restart can
# lose the saved position and re-send posts.
ENV STATE_FILE=/app/data/state.json
CMD ["python", "bot.py"]
