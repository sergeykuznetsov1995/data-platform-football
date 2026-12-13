# Ноутбук аналитика: python + trino + pyiceberg + pandas.
# Спавнится JupyterHub'ом (DockerSpawner), лимит 1G/1cpu (0 swap, pids_limit=512) на юзера.
FROM quay.io/jupyter/minimal-notebook:python-3.12@sha256:5b868d38f2b454cb22abb077052d341d3d7aeec2315c296c44de3b1278425782

RUN pip install --no-cache-dir \
    "trino[sqlalchemy]==0.336.0" \
    "pyiceberg[pyarrow]==0.9.1" \
    "pandas==2.2.3" \
    "matplotlib==3.10.1" \
    "ipywidgets==8.1.5"

USER ${NB_UID}
