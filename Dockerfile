# airflow_etl/Dockerfile
FROM apache/airflow:2.7.3

# Chuyển sang người dùng root để cài đặt
USER root

# Cập nhật và cài đặt build-essential (cần thiết cho một số gói)
RUN apt-get update && apt-get install -y build-essential && apt-get clean

# Chuyển về người dùng airflow
USER airflow

# Cài đặt các gói Python
RUN pip install --user pandas requests