# =====================================================================
# Custom Airflow image - prebuild zależności Pythona zamiast instalacji
# przez _PIP_ADDITIONAL_REQUIREMENTS przy każdym starcie.
#
# Zalety:
#   - start kontenera ~5s zamiast 5-10 minut (zwłaszcza na ARM64 Mac)
#   - zależności są reproducible (zapięte wersje w obrazie)
#   - dependencies installation runs raz, w buildtime
# =====================================================================
FROM apache/airflow:2.10.3-python3.11

USER airflow

RUN pip install --no-cache-dir \
    pandas==2.2.3 \
    numpy==1.26.4 \
    requests==2.32.3 \
    sqlalchemy==1.4.54 \
    psycopg2-binary==2.9.10 \
    holidays==0.59 \
    tenacity==8.5.0
