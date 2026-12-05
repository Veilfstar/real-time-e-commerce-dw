FROM apache/superset:4.1.2
USER root
RUN pip install --no-cache-dir PyMySQL==1.1.2
COPY superset_config.py /app/ecommerce_superset_config.py
ENV SUPERSET_CONFIG_PATH=/app/ecommerce_superset_config.py
USER superset
