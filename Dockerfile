FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOST=0.0.0.0

WORKDIR /app
COPY app ./app

# Standard library only: no third-party packages to install.
RUN useradd --create-home --shell /usr/sbin/nologin reloc
USER reloc

# ROLE selects the entry point: web | store-legacy | store-new | loadtest.
ENV ROLE=web
EXPOSE 8000
ENTRYPOINT ["python3", "-m"]
CMD ["app.entrypoint"]
