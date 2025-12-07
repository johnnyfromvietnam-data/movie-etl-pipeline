# scripts/api_link1.py
import requests
import pandas as pd
import time

# === ĐỊNH NGHĨA ĐƯỜNG DẪN DỮ LIỆU ===
# Sử dụng đường dẫn tuyệt đối bên trong Docker
DATA_PATH = "/opt/airflow/data/"

API_KEY = "2ca997ab2581fad6bf70019bebcb45b4"
BASE_URL = "https://api.themoviedb.org/3"
LANGUAGE = "en-US"

# === HÀM LẤY DANH SÁCH PHIM PHỔ BIẾN ===
def fetch_popular_movies(pages=1):
    movies = []
    for page in range(1, pages + 1):
        url = f"{BASE_URL}/movie/popular?api_key={API_KEY}&language={LANGUAGE}&page={page}"
        try:
            r = requests.get(url, timeout=15)
            if r.status_code == 200:
                data = r.json()
                results = data.get("results", [])
                movies.extend(results)
                print(f"✅ Đã lấy trang {page} — {len(results)} phim")
            else:
                print(f"⚠️ Lỗi {r.status_code} khi lấy trang {page}")
        except Exception as e:
            print(f"⚠️ Lỗi khi tải trang {page}: {e}")
        time.sleep(0.3)  # nghỉ nhẹ giữa các request
    return movies

# === HÀM LẤY CHI TIẾT TỪNG PHIM ===
def fetch_movie_details(movie_id):
    url = f"{BASE_URL}/movie/{movie_id}?api_key={API_KEY}&language={LANGUAGE}"
    try:
        r = requests.get(url, timeout=15)
        if r.status_code == 200:
            return r.json()
        else:
            print(f"⚠️ Lỗi {r.status_code} khi lấy chi tiết ID={movie_id}")
            return {}
    except Exception as e:
        print(f"⚠️ Lỗi khi lấy chi tiết ID={movie_id}: {e}")
        return {}

# === CHẠY TOÀN BỘ QUY TRÌNH ===
if __name__ == "__main__":
    print("🔹 Bắt đầu lấy danh sách 50 trang phim phổ biến...")
    movies = fetch_popular_movies(pages=50)  # ≈ 1000 phim
    print(f"🎬 Tổng số phim thu được: {len(movies)}")

    detailed_movies = []
    for i, m in enumerate(movies, start=1):
        movie_id = m['id']
        detail = fetch_movie_details(movie_id)
        if detail:
            detailed_movies.append(detail)
        print(f"📄 ({i}/{len(movies)}) — Đã lấy chi tiết phim ID={movie_id}")
        time.sleep(0.35)  # tránh giới hạn rate

    print(f"✅ Tổng số phim chi tiết: {len(detailed_movies)}")

    # === TẠO DATAFRAME ===
    df = pd.DataFrame(detailed_movies)

    # === CHỌN RA NHIỀU CỘT HƠN ===
    selected_cols = [
        'id', 'title', 'original_title', 'original_language',
        'release_date', 'runtime', 'status', 'vote_average', 'vote_count',
        'popularity', 'budget', 'revenue',
        'homepage', 'overview', 'tagline',
        'adult', 'imdb_id', 'spoken_languages', 'production_countries',
        'production_companies', 'genres'
    ]
    existing_cols = [c for c in selected_cols if c in df.columns]
    df = df[existing_cols]

    # === CHUYỂN DANH SÁCH SANG CHUỖI ===
    def flatten_list(obj, key='name'):
        if isinstance(obj, list):
            return ', '.join([o.get(key, '') for o in obj])
        return ''

    for col in ['genres', 'spoken_languages', 'production_countries', 'production_companies']:
        if col in df.columns:
            df[col] = df[col].apply(flatten_list)

    # === LƯU FILE CSV ===
    # Sửa đường dẫn lưu tệp
    output_file = f"{DATA_PATH}tmdb_1000_movies.csv"
    df.to_csv(output_file, index=False, encoding="utf-8-sig")
    print(f"💾 Đã lưu dữ liệu vào {output_file}")