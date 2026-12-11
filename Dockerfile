FROM spark:4.3.0-python3
USER root
RUN pip install --no-cache-dir pandas matplotlib
USER spark
