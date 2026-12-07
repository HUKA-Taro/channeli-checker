FROM node:22-bookworm-slim AS node
FROM eclipse-temurin:21-jre-jammy AS java
FROM python:3.11-slim-bookworm

COPY --from=node /usr/local/bin/ /usr/local/bin/
COPY --from=node /usr/local/lib/node_modules/ /usr/local/lib/node_modules/
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="/opt/java/openjdk/bin:${PATH}"
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates libstdc++6 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /checker
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt coverage==7.18.0 \
    && npm install --global firebase-tools@15.38.1
# .dockerignore excludes credentials, state, history and generated output.
COPY . ./
ENTRYPOINT ["python", "tools/local_qualification.py"]
