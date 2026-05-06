# Cliente Docker ligero (binario estático) para DockerOperator — evita apt docker.io (~200MB+).
FROM apache/airflow:2.8.3-python3.10

USER root
ARG DOCKER_STATIC_VERSION=27.4.1
RUN curl -fsSL "https://download.docker.com/linux/static/stable/x86_64/docker-${DOCKER_STATIC_VERSION}.tgz" \
    | tar xz --strip-components=1 -C /usr/local/bin docker/docker

USER airflow
RUN pip install --no-cache-dir \
    apache-airflow-providers-docker==3.9.0 \
    docker==7.0.0
