FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd --uid 10001 --create-home worker && mkdir /state && chown worker /state
COPY incident_agents incident_agents
COPY event_processing event_processing
USER worker
VOLUME ["/state"]
CMD ["python","-m","event_processing.broker","consume","--db","/state/events.sqlite"]
