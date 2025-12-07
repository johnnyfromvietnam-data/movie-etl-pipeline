# dags/movie_etl_dag.py
from __future__ import annotations

import pendulum
from datetime import timedelta

from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator

# Đường dẫn tuyệt đối đến các script bên trong Docker
SCRIPT_PATH = "/opt/airflow/scripts/"

with DAG(
    # Đổi tên ID để phản ánh đúng 3 API đang chạy
    dag_id="movie_etl_pipeline_3_apis", 
    schedule_interval=timedelta(days=3),
    start_date=pendulum.datetime(2025, 1, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    dagrun_timeout=timedelta(minutes=60),
    tags=["movies", "etl", "api", "3-sources"], # Sửa tag
) as dag:

    # Task 1: Chạy script lấy dữ liệu TMDB
    task_get_tmdb_data = BashOperator(
        task_id="get_tmdb_data",
        bash_command=f"python {SCRIPT_PATH}api_link1.py",
    )

    # Task 2: Chạy script lấy dữ liệu TVMaze
    task_get_tvmaze_data = BashOperator(
        task_id="get_tvmaze_data",
        bash_command=f"python {SCRIPT_PATH}api_link2.py",
    )

    # Task 3: ĐÃ VÔ HIỆU HÓA HOÀN TOÀN
    # task_get_tvdb_data = BashOperator(
    #     task_id="get_tvdb_data",
    #     bash_command=f"python {SCRIPT_PATH}api_tvdb.py", 
    # )
    
    # Task 4: LẤY DỮ LIỆU TRAKT
    task_get_trakt_data = BashOperator(
        task_id="get_trakt_data",
        bash_command=f"python {SCRIPT_PATH}api_trakt.py",
    )

    # Task 5: Chạy script Transform,
    # chỉ sau khi CẢ 3 task trên hoàn thành
    task_run_transformation = BashOperator(
        task_id="run_transformation",
        bash_command=f"python {SCRIPT_PATH}Transform.py",
    )

    # --- TASK NHÓM 3: LOAD (L) ---
    # THÊM TASK MỚI
    task_load_to_bigquery = BashOperator(
        task_id="load_to_bigquery",
        bash_command=f"python {SCRIPT_PATH}load_to_bq.py",)

    # Định nghĩa thứ tự chạy:
    # 3 task API chạy song song
    [
        task_get_tmdb_data,
        task_get_tvmaze_data,
        # task_get_tvdb_data, # Đã xóa
        task_get_trakt_data
    ] >> task_run_transformation>> task_load_to_bigquery