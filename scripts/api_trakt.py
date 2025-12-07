# scripts/api_trakt.py
import requests
import pandas as pd
import time
import sys # <-- Thêm thư viện System

# === Cấu hình ===
DATA_PATH = "/opt/airflow/data/"
OUTPUT_FILE = f"{DATA_PATH}trakt_shows.csv"

CLIENT_ID = "637726a7f2d12b526478d9ba02bfa629f504cd4da15ecf3da32a90c6df4d7107"
BASE_URL = "https://api.trakt.tv/shows/popular"
DETAIL_URL = "https://api.trakt.tv/shows/{slug}?extended=full"

headers = {
    "Content-Type": "application/json",
    "trakt-api-version": "2",
    "trakt-api-key": CLIENT_ID
}

all_data = []
max_retries = 3 # Thử lại tối đa 3 lần cho mỗi yêu cầu

try:
    # Lấy 10 trang, mỗi trang 100 = 1000 phim
    for page in range(1, 11):
        params = {"page": page, "limit": 100}
        
        response = None
        for attempt in range(max_retries):
            try:
                print(f"Đang lấy danh sách trang {page} (lần thử {attempt + 1})...")
                response = requests.get(BASE_URL, headers=headers, params=params, timeout=10)
                
                if response.status_code == 200:
                    break # Thành công, thoát vòng lặp thử lại
                elif response.status_code == 429:
                    print(f"Lỗi 429 (Rate Limit) ở trang {page}. Đang chờ 10s...")
                    time.sleep(10)
                else:
                    print(f"Lỗi {response.status_code} ở trang {page}. Bỏ qua.")
                    break
            except requests.exceptions.RequestException as e:
                print(f"Lỗi mạng khi lấy trang {page} (lần {attempt + 1}): {e}")
                if attempt + 1 == max_retries:
                    print("Lỗi: Vượt quá số lần thử lại. Thoát.")
                    sys.exit(1) # Báo lỗi thất bại
                time.sleep(5)
        
        if response and response.status_code == 200:
            data = response.json()
            if not data:
                break
            all_data.extend(data)
            print(f"✅ Lấy {len(data)} phim từ trang {page}")
        else:
            print(f"❌ Không thể lấy trang {page} sau {max_retries} lần thử.")


    # --- Lấy chi tiết từng phim ---
    shows = []
    print(f"\nĐang lấy chi tiết {len(all_data)} phim...")

    for i, item in enumerate(all_data, 1):
        if not item.get("ids") or not item["ids"].get("slug"):
            print(f"⚠️ Bỏ qua mục {i} vì thiếu slug.")
            continue
            
        slug = item["ids"]["slug"]
        detail_res = None
        
        # Vòng lặp thử lại cho từng phim chi tiết
        for attempt in range(max_retries):
            try:
                detail_res = requests.get(DETAIL_URL.format(slug=slug), headers=headers, timeout=10)
                
                if detail_res.status_code == 200:
                    break # Thành công
                elif detail_res.status_code == 429:
                    print(f"Lỗi 429 (Rate Limit) khi lấy {slug}. Đang chờ 10s...")
                    time.sleep(10)
                else:
                    print(f"Lỗi {detail_res.status_code} khi lấy chi tiết {slug}. Bỏ qua phim này.")
                    break
            except requests.exceptions.RequestException as e:
                print(f"Lỗi mạng khi lấy {slug} (lần {attempt + 1}): {e}")
                if attempt + 1 == max_retries:
                    print(f"❌ Bỏ qua {slug} sau {max_retries} lần thử mạng.")
                    break # Bỏ qua phim này
                time.sleep(5)
        
        # Chỉ xử lý nếu request thành công
        if detail_res and detail_res.status_code == 200:
            detail = detail_res.json()
            shows.append({
                "id": detail.get("ids", {}).get("trakt"),
                "name": detail.get("title"),
                "language": detail.get("language"),
                "genres": ", ".join(detail.get("genres", [])) if detail.get("genres") else None,
                "status": detail.get("status"),
                "runtime": detail.get("runtime"),
                "premiered": detail.get("first_aired"),
                "rating": detail.get("rating"),
                "officialSite": detail.get("homepage"),
                "summary": detail.get("overview")
            })
            print(f"({i}/{len(all_data)}) Lấy xong: {slug}")
        
        # TĂNG THỜI GIAN CHỜ LÊN 1 GIÂY
        time.sleep(1) 

    df = pd.DataFrame(shows)
    df.to_csv(OUTPUT_FILE, index=False, encoding="utf-8-sig")
    print(f"\n🎉 Hoàn tất! Đã lưu {len(df)} phim vào {OUTPUT_FILE}")

except Exception as e:
    print(f"Lỗi không xác định trong quá trình chạy: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1) # Báo lỗi thất bại cho Airflow