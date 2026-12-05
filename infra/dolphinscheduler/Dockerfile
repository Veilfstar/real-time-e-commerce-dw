FROM apache/dolphinscheduler-standalone-server:3.2.2@sha256:e6c558bf48bb27ca23d4cabd88e687651915c527d6ebcc3d9aea7e60949d968a
USER root
RUN sed -i 's|http://|https://|g' /etc/apt/sources.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends python3 python3-venv default-mysql-client \
    && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /opt/ecommerce-requirements.txt
RUN python3 -m venv /opt/ecommerce-python \
    && /opt/ecommerce-python/bin/pip install --no-cache-dir -r /opt/ecommerce-requirements.txt
COPY infra/dolphinscheduler/PluginParamsTransfer.java infra/dolphinscheduler/install-alert-compat.sh /opt/ecommerce-alert-compat/
RUN cd /opt/dolphinscheduler \
    && /bin/sh /opt/ecommerce-alert-compat/install-alert-compat.sh /opt/ecommerce-alert-compat
