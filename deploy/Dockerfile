FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1

WORKDIR /app

# Install both backend and poller dependencies into the same environment.
COPY backend/requirements.txt ./backend-requirements.txt
COPY poller/requirements.txt ./poller-requirements.txt
RUN pip install --no-cache-dir -r backend-requirements.txt -r poller-requirements.txt

# Copy both apps' code in, keeping them in separate folders.
COPY backend/app ./backend/app
COPY poller/poller.py ./poller/poller.py

COPY deploy/start.sh ./start.sh
RUN chmod +x ./start.sh

EXPOSE 8000

CMD ["./start.sh"]