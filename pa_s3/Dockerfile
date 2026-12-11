FROM apache/spark:3.5.1

USER root
RUN python3 -m pip install --no-cache-dir numpy==1.24.4

ARG PA_S3_UID=1000
ARG PA_S3_GID=1000
RUN if ! getent group "$PA_S3_GID" >/dev/null; then groupadd --gid "$PA_S3_GID" pa_s3; fi \
    && if ! getent passwd "$PA_S3_UID" >/dev/null; then \
        useradd --no-create-home --uid "$PA_S3_UID" --gid "$PA_S3_GID" \
            --home-dir /tmp --shell /usr/sbin/nologin pa_s3; \
    fi

WORKDIR /tmp
USER spark
