# scripts/api_link2.py
import requests
import pandas as pd
import time
import sys # <-- Thêm thư viện System

# === ĐỊNH NGHĨA ĐƯỜNG DẪN DỮ LIỆU ===
DATA_PATH = "/opt/airflow/data/"

# === Cấu hình ===
BASE_URL = "https://api.tvmaze.com"
OUTPUT_FILE = f"{DATA_PATH}tvmaze_shows.csv"

def fetch_shows(pages=10, max_retries=3):
    """
    Lấy danh sách phim theo trang,
    có cơ chế thử lại (retry) khi gặp lỗi mạng.
    """
    all_shows = []

    for page in range(pages):
        url = f"{BASE_URL}/shows?page={page}"
        print(f"Đang lấy trang {page} ...")
        
        response = None  # Khởi tạo response
        
        # --- Bắt đầu vòng lặp thử lại ---
        for attempt in range(max_retries):
            try:
                # Thêm timeout=10 giây (quan trọng)
                response = requests.get(url, timeout=10) 
                
                if response.status_code == 200:
                    # Thành công, thoát vòng lặp thử lại
                    break 
                elif response.status_code == 429:
                    # Lỗi 429 (Too Many Requests), chờ 10s rồi thử lại
                    print(f"Lỗi 429 (Rate Limit) ở trang {page}. Đang chờ 10s...")
                    time.sleep(10)
                    # Tiếp tục vòng lặp thử lại
                else:
                    # Lỗi server khác (404, 500...), không thử lại
                    print(f"Lỗi {response.status_code} ở trang {page}. Bỏ qua trang này.")
                    break # Thoát vòng lặp thử lại
            
            except requests.exceptions.RequestException as e:
                # BẮT LỖI MẠNG (ConnectionError, Timeout...)
                print(f"Lỗi mạng (lần thử {attempt + 1}/{max_retries}): {e}")
                if attempt + 1 == max_retries:
                    # Nếu đã thử 3 lần, báo lỗi và thoát
                    print("Lỗi: Vượt quá số lần thử lại. Thoát.")
                    sys.exit(1) # <-- Báo lỗi thất bại cho Airflow
                print("Đang chờ 5s trước khi thử lại...")
                time.sleep(5)
        # --- Kết thúc vòng lặp thử lại ---

        # Kiểm tra xem lần gọi API cuối cùng có thành công không
        if response and response.status_code == 200:
            shows = response.json()
            for show in shows:
                all_shows.append({
                    "id": show.get("id"),
                    "name": show.get("name"),
                    "language": show.get("language"),
                    "genres": ", ".join(show.get("genres", [])),
                    "status": show.get("status"),
                    "runtime": show.get("runtime"),
                    "premiered": show.get("premiered"),
                    "rating": show.get("rating", {}).get("average"),
                    "officialSite": show.get("officialSite"),
                    "summary": show.get("summary")
                })
        else:
            print(f"Không thể lấy dữ liệu cho trang {page} sau {max_retries} lần thử.")

        time.sleep(1)  # Giảm tải cho server (giữ nguyên)

    return pd.DataFrame(all_shows)

if __name__ == "__main__":
    try:
        df = fetch_shows(pages=10)
        df.to_csv(OUTPUT_FILE, index=False, encoding="utf-8-sig")
        print(f"✅ Đã lưu {len(df)} dòng vào file {OUTPUT_FILE}")
    except Exception as e:
        print(f"Lỗi không xác định trong quá trình chạy: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1) # <-- Báo lỗi thất bại cho Airflow