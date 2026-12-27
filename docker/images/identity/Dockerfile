# Isolated Airflow + Entity Resolution runner image (Epic #2883, P4b #2888).
# Keeps heavy scientific dependencies (duckdb, scipy, splink, python-ulid) strictly
# inside /opt/identity-runner-venv, completely decoupled from the shared Airflow image
# and docker/images/airflow/**.
FROM apache/airflow:2.11.2-python3.11@sha256:aac8468234dfa802c5ac4d6318bbf3b620793b55569ac230f584dc3c1f0ca49d

USER root

COPY requirements-identity-runner.lock /tmp/requirements-identity-runner.lock

RUN --network=none /usr/local/bin/python -S -m venv /opt/identity-runner-venv \
    && test "$(sed -n 's/^include-system-site-packages = //p' /opt/identity-runner-venv/pyvenv.cfg)" = false

RUN PIP_REQUIRE_VIRTUALENV=1 \
    /opt/identity-runner-venv/bin/python -I -m pip install \
      --no-cache-dir --no-deps --require-hashes --only-binary=:all: \
      -r /tmp/requirements-identity-runner.lock \
    && rm -f /tmp/requirements-identity-runner.lock

RUN --network=none PIP_REQUIRE_VIRTUALENV=1 /opt/identity-runner-venv/bin/python -I -m pip check \
    && /opt/identity-runner-venv/bin/python -I -c \
      "import duckdb, numpy, pandas, pyiceberg, pyarrow, scipy.optimize, splink, ulid, rapidfuzz, unidecode, yaml, trino, boto3, requests, sqlalchemy; from pyiceberg.catalog.sql import SqlCatalog; print('identity-runner-venv OK:', duckdb.__version__, pandas.__version__, pyiceberg.__version__, pyarrow.__version__)"

RUN --network=none chown -R root:root /opt/identity-runner-venv \
    && chmod -R u=rwX,go=rX /opt/identity-runner-venv

ENV IDENTITY_RUNNER_PYTHON=/opt/identity-runner-venv/bin/python \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONNOUSERSITE=1

USER 50000:0
WORKDIR /opt/airflow
