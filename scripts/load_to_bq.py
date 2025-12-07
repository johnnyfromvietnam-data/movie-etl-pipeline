# scripts/load_to_bq.py

import pandas as pd
import numpy as np
from google.oauth2 import service_account
import pandas_gbq
import sys
from datetime import datetime

# ===============================
# CẤU HÌNH (CONFIG)
# ===============================
DATA_PATH = "/opt/airflow/data/FULL_PROCESS_cleaned_data.csv"

# Tên file key chính xác của bạn
KEY_PATH = "/opt/airflow/config/movie-etl-project-477903-28210cee2938.json"

PROJECT_ID = "movie-etl-project-477903"
DATASET_ID = "movie_data" 

def safe_load_to_bq(df, table_name, credentials):
    """Hàm hỗ trợ load DataFrame lên BigQuery an toàn"""
    full_table_id = f"{DATASET_ID}.{table_name}"
    print(f"\n--- ĐANG LOAD {len(df)} DÒNG VÀO BẢNG: {full_table_id} ---")

    # BigQuery thích tên cột viết thường
    df.columns = [c.lower() for c in df.columns]

    pandas_gbq.to_gbq(
        df,
        destination_table=full_table_id,
        project_id=PROJECT_ID,
        credentials=credentials,
        if_exists="replace"
    )
    print(f"✔ THÀNH CÔNG: {full_table_id}")

def main():
    try:
        # ===============================
        # 1. ĐỌC DỮ LIỆU ĐÃ LÀM SẠCH
        # ===============================
        print("\n=== 1. ĐỌC FILE CSV NGUỒN ===")
        df = pd.read_csv(DATA_PATH)
        print(f"Tổng số dòng: {len(df)}, Tổng số cột: {len(df.columns)}")

        # Chuẩn hóa kiểu dữ liệu Object -> String
        for col in df.columns:
            if df[col].dtype == "object":
                df[col] = df[col].astype("string").replace("nan", pd.NA)

        # Lấy Credentials
        print(f"Đang đọc key từ: {KEY_PATH}")
        credentials = service_account.Credentials.from_service_account_file(KEY_PATH)

        # ===============================
        # 2. TẠO BẢNG DIMENSION (DIM)
        # ===============================
        
        # --- Dim Source ---
        print("\n=== 2. TẠO dim_source ===")
        dim_source = df[["Source"]].drop_duplicates().reset_index(drop=True)
        dim_source["SourceKey"] = range(1, len(dim_source) + 1)

        # --- Dim Status ---
        print("\n=== 3. TẠO dim_status ===")
        dim_status = df[["Status_Clean"]].drop_duplicates().reset_index(drop=True)
        dim_status["StatusKey"] = range(1, len(dim_status) + 1)
        dim_status = dim_status.rename(columns={"Status_Clean": "StatusName"})

        # --- Dim Genre ---
        print("\n=== 4. TẠO dim_genre ===")
        df["Genres_Clean"] = df["Genres_Clean"].fillna("").astype("string")
        all_genres = (
            df["Genres_Clean"].str.split(",").explode().str.strip()
        )
        all_genres = all_genres[all_genres != ""].drop_duplicates().sort_values()
        
        dim_genre = pd.DataFrame({
            "GenreKey": range(1, len(all_genres) + 1),
            "GenreName": all_genres.values
        })
        genre_lookup = dict(zip(dim_genre["GenreName"], dim_genre["GenreKey"]))

        # ===============================
        # 3. TẠO BẢNG FACT (FACT)
        # ===============================
        print("\n=== 5. TẠO fact_title ===")
        
        fact = df.copy()
        fact["TitleKey"] = range(1, len(fact) + 1)

        # Join với các bảng Dim
        fact = fact.merge(dim_source, on="Source", how="left")
        fact = fact.merge(dim_status, left_on="Status_Clean", right_on="StatusName", how="left")

        # --- THAY ĐỔI Ở ĐÂY: GIỮ NGUYÊN ĐỊNH DẠNG DATE ---
        # Chuyển đổi sang datetime object thực sự
        fact["ReleaseDate"] = pd.to_datetime(fact["ReleaseDate_Clean"], errors='coerce')
        
        # Chọn các cột cần thiết (Đã bỏ cột ReleaseDateKey dạng số)
        fact_columns = [
            "TitleKey", "SourceKey", "StatusKey",
            "SourceID", "Title", 
            "ReleaseDate", # <-- Dùng cột này thay vì Key số
            "Runtime_Clean", "Rating_Clean",
            "Description_Clean", "official_Site",
            "language_final", "Genre_Count"
        ]
        
        # Lọc lấy các cột tồn tại và đổi tên cột ReleaseDate cho đẹp nếu cần
        final_cols = [c for c in fact_columns if c in fact.columns]
        fact = fact[final_cols]

        # ===============================
        # 4. TẠO BẢNG BRIDGE
        # ===============================
        print("\n=== 6. TẠO bridge_title_genre ===")
        bridge_rows = []

        for _, row in df.iterrows():
            title_key = _ + 1 
            genres_str = str(row["Genres_Clean"])
            if not genres_str or genres_str.lower() == 'nan':
                continue
                
            genres_list = genres_str.split(",")
            for g in genres_list:
                g_clean = g.strip()
                if g_clean in genre_lookup:
                    bridge_rows.append({
                        "TitleKey": title_key, 
                        "GenreKey": genre_lookup[g_clean]
                    })

        bridge = pd.DataFrame(bridge_rows)

        # ===============================
        # 5. LOAD TO BIGQUERY
        # ===============================
        safe_load_to_bq(dim_source, "dim_source", credentials)
        safe_load_to_bq(dim_status, "dim_status", credentials)
        safe_load_to_bq(dim_genre, "dim_genre", credentials)
        
        # Load bảng Fact (lần này cột ReleaseDate sẽ là kiểu DATE/TIMESTAMP)
        safe_load_to_bq(fact, "fact_title", credentials)
        
        if not bridge.empty:
            safe_load_to_bq(bridge, "bridge_title_genre", credentials)
        else:
            print("⚠️ Cảnh báo: Bảng Bridge trống!")

        print("\n🎉 CHÚC MỪNG! DATA WAREHOUSE (DẠNG DATE CHUẨN) ĐÃ ĐƯỢC LOAD THÀNH CÔNG!")

    except Exception as e:
        print(f"\n❌ LỖI NGHIÊM TRỌNG: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

if __name__ == "__main__":
    main()