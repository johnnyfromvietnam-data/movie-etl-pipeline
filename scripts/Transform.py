# scripts/Transform.py
import pandas as pd
import re
import ast
import json
import numpy as np
import sys 

# === ĐỊNH NGHĨA ĐƯỜNG DẪN DỮ LIỆU ===
DATA_PATH = "/opt/airflow/data/"

# --- 1. ĐỊNH NGHĨA CÁC HÀM HỖ TRỢ (HELPER FUNCTIONS) ---

def clean_status(x):
    """Chuẩn hóa cột Status."""
    if pd.isna(x): return pd.NA
    try:
        data = ast.literal_eval(x)
        if isinstance(data, dict) and 'name' in data:
            return data['name']
        else:
            return str(x)
    except (ValueError, SyntaxError, TypeError):
        return str(x)

def clean_description(x):
    """Loại bỏ HTML tags."""
    if pd.isna(x) or not isinstance(x, str): return pd.NA
    return re.sub(r'<[^>]+>', '', x).strip()

def get_season_count(x):
    """Lấy số lượng season từ JSON."""
    if pd.isna(x): return pd.NA
    try:
        if not x or x == '[]': return pd.NA
        data = json.loads(x)
        if isinstance(data, list): return len(data)
        else: return pd.NA
    except (json.JSONDecodeError, TypeError):
        return pd.NA

def extract_spoken_language(x):
    """Lấy 'name' đầu tiên trong spoken_languages (cho TMDB)."""
    if pd.isna(x): return pd.NA
    try:
        data = json.loads(x) if isinstance(x, str) else x
        if isinstance(data, list) and len(data) > 0:
            lang = data[0]
            if isinstance(lang, dict):
                # Ưu tiên lấy 'name' (English), nếu không có thì lấy 'iso_639_1' (en)
                return lang.get('name') or lang.get('iso_639_1') or pd.NA
        return pd.NA
    except:
        return pd.NA

def standardize_language_name(x):
    """Chuẩn hóa mã ngôn ngữ sang tên đầy đủ."""
    if pd.isna(x) or x == "":
        return "Unknown"
    
    x = str(x).lower().strip()
    
    # Từ điển ánh xạ các mã phổ biến
    mapping = {
        'en': 'English', 'english': 'English',
        'ja': 'Japanese', 'jp': 'Japanese', 'japanese': 'Japanese',
        'ko': 'Korean', 'kr': 'Korean', 'korean': 'Korean',
        'zh': 'Chinese', 'cn': 'Chinese', 'chinese': 'Chinese',
        'es': 'Spanish', 'spanish': 'Spanish',
        'fr': 'French', 'french': 'French',
        'de': 'German', 'german': 'German',
        'it': 'Italian', 'italian': 'Italian',
        'ru': 'Russian', 'russian': 'Russian',
        'hi': 'Hindi', 'hindi': 'Hindi',
        'vi': 'Vietnamese', 'vn': 'Vietnamese', 'vietnamese': 'Vietnamese',
        'th': 'Thai', 'thai': 'Thai'
    }
    
    # Nếu tìm thấy trong map thì trả về tên chuẩn, không thì viết hoa chữ cái đầu
    return mapping.get(x, x.title())

# --- BẮT ĐẦU QUÁ TRÌNH XỬ LÝ (ETL) ---

try:
    print("--- GIAI ĐOẠN 1: EXTRACT & COMBINE (TRÍCH XUẤT & KẾT HỢP) ---")

    # 1.1. Tải 3 tệp CSV
    df_tmdb = pd.read_csv(f'{DATA_PATH}tmdb_1000_movies.csv')
    df_tvmaze = pd.read_csv(f'{DATA_PATH}tvmaze_shows.csv')
    df_trakt = pd.read_csv(f'{DATA_PATH}trakt_shows.csv')
    print("Đã tải 3 tệp CSV (TMDB, TVMaze, Trakt).")

    # 1.2. Định nghĩa ánh xạ cột
    tmdb_map = {
        'id': 'SourceID', 'title': 'Title', 'overview': 'Description',
        'status': 'Status', 'runtime': 'Runtime', 'genres': 'Genres',
        'release_date': 'ReleaseDate', 'vote_average': 'Rating',
        'homepage': 'homepage',
        'original_language': 'language', 
        'spoken_languages': 'spoken_languages'
    }
    tvmaze_map = {
        'id': 'SourceID', 'name': 'Title', 'summary': 'Description',
        'status': 'Status', 'runtime': 'Runtime', 'genres': 'Genres',
        'premiered': 'ReleaseDate', 'rating': 'Rating',
        'officialSite': 'officialSite',
        'language': 'language'
    }
    trakt_map = {
        'id': 'SourceID', 'name': 'Title', 'summary': 'Description',
        'status': 'Status', 'runtime': 'Runtime', 'genres': 'Genres',
        'premiered': 'ReleaseDate', 'rating': 'Rating',
        'homepage': 'homepage',
        'language': 'language'
    }
    
    # 1.3. Đổi tên cột
    df_tmdb_mapped = df_tmdb.rename(columns=tmdb_map)
    df_tvmaze_mapped = df_tvmaze.rename(columns=tvmaze_map)
    df_trakt_mapped = df_trakt.rename(columns=trakt_map)

    # 1.4. Thêm cột 'Source'
    df_tmdb_mapped['Source'] = 'TMDB'
    df_tvmaze_mapped['Source'] = 'TVMaze'
    df_trakt_mapped['Source'] = 'Trakt'

    # 1.5. Kết hợp
    df = pd.concat(
        [df_tmdb_mapped, df_tvmaze_mapped, df_trakt_mapped], 
        ignore_index=True,
        sort=False
    )
    print("Hoàn tất Giai đoạn 1: Đã gộp dữ liệu.")

    # --- GIAI ĐOẠN 2: TRANSFORM & CLEANING ---
    print("\n--- GIAI ĐOẠN 2: CLEANING ---")

    df = df.drop(columns=['network', 'image', 'country'], errors='ignore')

    df['Status_Clean'] = df['Status'].apply(clean_status)
    df['Description_Clean'] = df['Description'].apply(clean_description)
    df['ReleaseDate_Clean'] = pd.to_datetime(df['ReleaseDate'], errors='coerce')
    df['Runtime_Clean'] = pd.to_numeric(df['Runtime'], errors='coerce').astype('Int64')
    df['Rating_Clean'] = pd.to_numeric(df['Rating'], errors='coerce')
    
    if 'seasons' in df.columns:
        df['SeasonCount'] = df['seasons'].apply(get_season_count).astype('Int64')
    else:
        df['SeasonCount'] = pd.NA

    # Clean Genres
    df['Genres_Clean'] = (
        df['Genres']
        .astype(str)
        .str.replace('|', ',', regex=False)
        .str.strip()
        .str.title() 
        .replace('Nan', pd.NA)
        .replace('None', pd.NA)
    )

    print("Đã clean cơ bản xong.")

    # --- GIAI ĐOẠN 3: XỬ LÝ NÂNG CAO ---
    
    # 3.1. Gộp HOMEPAGE + OFFICIALSITE
    print("--- Đang xử lý: Official Site ---")
    df['homepage'] = df.get('homepage')
    df['officialSite'] = df.get('officialSite')
    df['official_Site'] = df['officialSite'].fillna(df['homepage'])
    df['official_Site'] = df['official_Site'].replace("", pd.NA)

    # 3.2. XỬ LÝ NGÔN NGỮ (QUAN TRỌNG: ĐỒNG BỘ & GỘP NHÓM)
    print("--- Đang xử lý: Language ---")
    df['language'] = df.get('language')
    df['spoken_languages'] = df.get('spoken_languages')

    # Bước A: Lấy dữ liệu thô
    df['language_final'] = df['language']
    mask_lang_missing = df['language_final'].isna() | (df['language_final'] == "")
    if 'spoken_languages' in df.columns:
        df.loc[mask_lang_missing, 'language_final'] = df.loc[mask_lang_missing, 'spoken_languages'].apply(extract_spoken_language)

    # Bước B: Chuẩn hóa (en -> English, jp -> Japanese...)
    df['language_final'] = df['language_final'].apply(standardize_language_name)

    # Bước C: Gộp nhóm Top N + Other
    # Đếm số lượng phim cho mỗi ngôn ngữ
    lang_counts = df['language_final'].value_counts()
    
    # Lấy danh sách Top 10 ngôn ngữ phổ biến nhất
    top_10_langs = lang_counts.nlargest(10).index.tolist()
    print(f"Top 10 ngôn ngữ giữ lại: {top_10_langs}")

    # Nếu ngôn ngữ KHÔNG nằm trong Top 10, đổi thành "Other"
    df.loc[~df['language_final'].isin(top_10_langs), 'language_final'] = 'Other'

    # 3.3. Xử lý GENRE PRIMARY + COUNT
    print("--- Đang xử lý: Genre Primary & Count ---")
    df['Genre_Primary'] = df['Genres_Clean'].apply(
        lambda s: s.split(',')[0].strip() if isinstance(s, str) and s.strip() and s != '<NA>' else pd.NA
    )
    df['Genre_Count'] = df['Genres_Clean'].apply(
        lambda s: len([g for g in s.split(',') if g.strip()]) if isinstance(s, str) and s != '<NA>' else 0
    )

    # --- GIAI ĐOẠN 4: CLEANUP & SAVE ---
    print("\n--- GIAI ĐOẠN 4: CLEANUP & SAVE ---")

    drop_cols = [
        'Status', 'ReleaseDate', 'Description', 'Genres', 
        'Runtime', 'Rating', 'seasons', 'lastAired',
        'original_title', 'homepage', 'officialSite',
        'language', 'spoken_languages'
    ]

    df_final = df.drop(columns=drop_cols, errors='ignore')

    preferred_order = [
        'SourceID', 'Source', 'Title', 'Status_Clean', 
        'ReleaseDate_Clean', 'Runtime_Clean', 'Rating_Clean', 'SeasonCount',
        'Description_Clean', 'official_Site', 'language_final',
        'Genres_Clean', 'Genre_Primary', 'Genre_Count'
    ]

    all_cols = df_final.columns.tolist()
    final_cols = preferred_order + [c for c in all_cols if c not in preferred_order]

    df_final = df_final[final_cols]

    output_file = f'{DATA_PATH}FULL_PROCESS_cleaned_data.csv'
    df_final.to_csv(output_file, index=False)

    print("\n--- HOÀN TẤT! ---")
    print(f"Dữ liệu cuối được lưu tại: {output_file}")
    print(f"Kích thước dữ liệu (Shape): {df_final.shape}")

except FileNotFoundError as e:
    print(f"Lỗi: Không tìm thấy tệp CSV đầu vào tại '{DATA_PATH}'. {e}")
    sys.exit(1)
except Exception as e:
    print(f"Đã xảy ra lỗi không mong muốn: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)