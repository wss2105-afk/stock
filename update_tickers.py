"""
종목 DB 업데이트
- krx_tickers.json     : KOSPI 시총 상위 500 + KOSDAQ 시총 상위 300 (스캔·분석용)
- krx_all_tickers.json : KOSPI + KOSDAQ 전종목 (검색·기업소개용)
실행: python update_tickers.py

수집 소스: 네이버 증권 시총순 JSON API
(2026-12 네이버 금융 SPA 개편으로 기존 HTML 표 수집이 깨져 API 방식으로 교체)
"""
import requests
import json
import os

HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
    'Referer': 'https://m.stock.naver.com/',
}
API_URL     = 'https://m.stock.naver.com/api/stocks/marketValue/{market}'
PAGE_SIZE   = 100
DATA_DIR    = '/data' if os.path.isdir('/data') else os.path.join(os.path.dirname(__file__), 'data')
OUTPUT_MAIN = os.path.join(DATA_DIR, 'krx_tickers.json')
OUTPUT_ALL  = os.path.join(DATA_DIR, 'krx_all_tickers.json')

# 수집 실패(사이트 개편·차단)로 빈 DB를 저장해 모든 스캔이 0건이 되는 사고 방지용 하한선
MIN_MAIN = 600    # 스캔용 800개 목표
MIN_ALL  = 2000   # 전종목 4000+ 목표


def fetch_naver_market(market='KOSPI', top_n=None):
    """
    네이버 증권 시총순 API에서 종목 수집 (시총 내림차순).
    top_n=None 이면 전체 수집.
    반환: {종목명: 6자리코드}
    """
    tickers = {}
    page = 1
    while True:
        url = API_URL.format(market=market)
        try:
            r = requests.get(url, headers=HEADERS, timeout=15,
                             params={'page': page, 'pageSize': PAGE_SIZE})
            data = r.json()
            rows = data.get('stocks', [])
        except Exception:
            break

        if not rows:
            break

        found = 0
        for row in rows:
            name = (row.get('stockName') or '').strip()
            code = (row.get('itemCode') or '').strip()
            # 코드는 6자리 — 숫자뿐 아니라 영문 포함 신규 코드도 허용(예: 0126Z0)
            if not name or len(code) != 6 or not code.isalnum():
                continue
            if code in tickers.values():
                continue
            tickers[name] = code
            found += 1

        if found == 0:
            break
        if top_n and len(tickers) >= top_n:
            break

        total = data.get('totalCount')
        if total and page * PAGE_SIZE >= total:
            break
        page += 1

    if top_n:
        return dict(list(tickers.items())[:top_n])
    return tickers


def _merge(a, b):
    combined = {}
    seen = set()
    for name, code in {**a, **b}.items():
        if code not in seen:
            combined[name] = code
            seen.add(code)
    return combined


def _save_if_sane(path, db, minimum, label):
    """수집량이 하한선 미달이면 저장하지 않고 기존 파일을 보존한다."""
    if len(db) < minimum:
        print(f'[종목DB] {label} 수집 {len(db)}개 — 하한선 {minimum}개 미달 → '
              f'저장 생략(기존 파일 보존)')
        return False
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(db, f, ensure_ascii=False, indent=2)
    print(f'{os.path.basename(path)} 저장: {len(db)}개')
    return True


def update():
    """종목 DB 갱신. 둘 중 하나라도 저장 실패(수집량 미달)하면 False 반환."""
    os.makedirs(DATA_DIR, exist_ok=True)

    # ── 스캔용 DB (상위 800) ──
    print('KOSPI 시총 상위 500 수집 중...')
    kospi_main = fetch_naver_market('KOSPI', top_n=500)
    print(f'  → {len(kospi_main)}개')

    print('KOSDAQ 시총 상위 300 수집 중...')
    kosdaq_main = fetch_naver_market('KOSDAQ', top_n=300)
    print(f'  → {len(kosdaq_main)}개')

    main_db = _merge(kospi_main, kosdaq_main)
    ok_main = _save_if_sane(OUTPUT_MAIN, main_db, MIN_MAIN, '스캔용')

    # ── 전종목 DB (검색용) ──
    print('\nKOSPI 전종목 수집 중...')
    kospi_all = fetch_naver_market('KOSPI')
    print(f'  → {len(kospi_all)}개')

    print('KOSDAQ 전종목 수집 중...')
    kosdaq_all = fetch_naver_market('KOSDAQ')
    print(f'  → {len(kosdaq_all)}개')

    all_db = _merge(kospi_all, kosdaq_all)
    ok_all = _save_if_sane(OUTPUT_ALL, all_db, MIN_ALL, '전종목')

    print(f'\n완료: 스캔용 {len(main_db)}개 / 전종목 {len(all_db)}개')
    return ok_main and ok_all


if __name__ == '__main__':
    update()
