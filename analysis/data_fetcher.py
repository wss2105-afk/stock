from analysis.krx_safe_import import stock   # pykrx import 시 자동 로그인 크래시 방지
import pandas as pd
from datetime import datetime, timedelta
import json
import os

_krx_auth_done = False
_krx_auth_failed_at = None
_KRX_AUTH_RETRY_SEC = 1800   # 로그인 실패 후 재시도 간격(30분)


def _ensure_krx_auth():
    """pykrx 내부 세션을 KRX_ID/KRX_PW로 인증 (최초 1회).
    실패 시 30분 쿨다운 — 비밀번호 만료 등으로 막혔을 때 종목마다
    로그인을 재시도해 캐시 빌드가 느려지고 로그가 폭주하는 것을 막는다."""
    global _krx_auth_done, _krx_auth_failed_at
    if _krx_auth_done:
        return
    if _krx_auth_failed_at is not None:
        elapsed = (datetime.now() - _krx_auth_failed_at).total_seconds()
        if elapsed < _KRX_AUTH_RETRY_SEC:
            return
    try:
        krx_id = os.getenv('KRX_ID', '')
        krx_pw = os.getenv('KRX_PW', '')
        if not krx_id or not krx_pw:
            _krx_auth_failed_at = datetime.now()
            return
        from pykrx.website.comm import webio
        from pykrx.website.comm.auth import build_krx_session
        sess = build_krx_session(krx_id, krx_pw)
        if sess is None:
            raise RuntimeError('세션 생성 실패')
        webio._session = sess
        _krx_auth_done = True
        _krx_auth_failed_at = None
        print('[KRX] 로그인 성공 — 상세 수급(사모·연기금) 사용 가능')
    except Exception as e:
        if _krx_auth_failed_at is None:
            print(f'[KRX] 로그인 실패 — {_KRX_AUTH_RETRY_SEC // 60}분간 재시도하지 않음 '
                  f'(외국인·기관 수급은 네이버 폴백 사용): {str(e)[:80]}')
        _krx_auth_failed_at = datetime.now()


_TICKER_DB_PATH     = os.path.join(os.path.dirname(__file__), '..', 'data', 'krx_tickers.json')
_ALL_TICKER_DB_PATH = os.path.join(os.path.dirname(__file__), '..', 'data', 'krx_all_tickers.json')
_ticker_db     = None
_all_ticker_db = None


def _load_ticker_db():
    global _ticker_db
    if _ticker_db is None:
        with open(_TICKER_DB_PATH, encoding='utf-8') as f:
            _ticker_db = json.load(f)
    return _ticker_db


def _load_all_ticker_db():
    """전종목 DB (KOSPI + KOSDAQ 전체, 검색·기업소개용)"""
    global _all_ticker_db
    if _all_ticker_db is None:
        path = _ALL_TICKER_DB_PATH
        if not os.path.exists(path):
            # 전종목 DB가 없으면 기존 800종목 DB로 폴백
            return _load_ticker_db()
        with open(path, encoding='utf-8') as f:
            _all_ticker_db = json.load(f)
    return _all_ticker_db


def get_date_range(months=3):
    end = datetime.today()
    start = end - timedelta(days=months * 30)
    return start.strftime("%Y%m%d"), end.strftime("%Y%m%d")


def get_ticker(name_or_ticker):
    """종목명 또는 티커 코드로 (ticker, name) 반환 — 전종목 DB 우선 검색"""
    all_db = _load_all_ticker_db()
    query  = name_or_ticker.strip()
    query_lower = query.lower()

    # 6자리 코드 직접 입력
    if query.isdigit() and len(query) == 6:
        # 전종목 DB에서 역방향 조회
        for name, code in all_db.items():
            if code == query:
                return code, name
        # pykrx 폴백
        try:
            name = stock.get_market_ticker_name(query)
            if name:
                return query, name
        except Exception:
            pass

    # 완전 일치
    for name, ticker in all_db.items():
        if name.lower() == query_lower:
            return ticker, name

    # 부분 일치 (짧은 이름 우선)
    candidates = [(name, ticker) for name, ticker in all_db.items()
                  if query_lower in name.lower()]
    if candidates:
        candidates.sort(key=lambda x: len(x[0]))
        return candidates[0][1], candidates[0][0]

    return None, None


def is_main_stock(ticker):
    """분석 대상 종목 여부 (KOSPI 500 + KOSDAQ 300 = 800개)"""
    db = _load_ticker_db()
    return ticker in db.values()


def get_today_price(ticker):
    """오늘 종가(또는 현재가)만 빠르게 조회 — 캐시 사용 시 현재가 갱신용"""
    # 1차: Naver 현재가 스크래핑 (장중 실시간 현재가)
    try:
        import re
        import requests
        from bs4 import BeautifulSoup, NavigableString
        url = f'https://finance.naver.com/item/main.naver?code={ticker}'
        res = requests.get(url, headers={'User-Agent': 'Mozilla/5.0'}, timeout=5)
        text = res.content.decode('euc-kr', errors='replace')
        soup = BeautifulSoup(text, 'html.parser')
        el = soup.find('strong', id='_nowVal') or soup.select_one('p.no_today em')
        if el:
            # 자식 태그의 텍스트가 중복 포함되는 문제 방지 — 직접 텍스트만 우선 사용
            direct = ''.join(s.strip() for s in el.children
                             if isinstance(s, NavigableString)).strip()
            price_text = direct if direct else el.get_text(strip=True)
            # 올바른 한국 주가 패턴: 1,000 ~ 9,999,999 형식
            m = re.search(r'[1-9]\d{0,2}(?:,\d{3})+', price_text)
            if m:
                price = int(m.group().replace(',', ''))
                if 10 <= price <= 99_999_999:
                    return {'date': pd.Timestamp.today().normalize(), 'close': price,
                            'open': price, 'high': price, 'low': price,
                            'volume': 0, 'amount': 0}
    except Exception:
        pass

    return None


def append_today(ohlcv_df, today_info):
    """캐시된 OHLCV에 오늘 행을 추가 (이미 있으면 갱신)"""
    if today_info is None:
        return ohlcv_df
    row = pd.DataFrame([{
        'open': today_info['open'], 'high': today_info['high'],
        'low':  today_info['low'],  'close': today_info['close'],
        'volume': today_info['volume'], 'amount': today_info['amount'],
    }], index=[pd.Timestamp(today_info['date'])])
    df = ohlcv_df.copy()
    if row.index[0] in df.index:
        df.loc[row.index[0]] = row.iloc[0]
    else:
        df = pd.concat([df, row])
    return df


def _get_ohlcv_naver(ticker, months=3):
    """Naver Finance fchart API로 OHLCV 수집 — Railway 포함 어디서나 동작"""
    import requests, re
    count = months * 25 + 10
    url = (f'https://fchart.stock.naver.com/sise.nhn'
           f'?symbol={ticker}&timeframe=day&count={count}&requestType=0')
    try:
        res = requests.get(url, headers={'User-Agent': 'Mozilla/5.0'}, timeout=10)
        items = re.findall(r'<item data="([^"]+)"', res.text)
        rows = []
        for it in items:
            p = it.split('|')
            if len(p) < 6:
                continue
            try:
                rows.append({
                    '_date':  p[0],
                    'open':   int(p[1]),
                    'high':   int(p[2]),
                    'low':    int(p[3]),
                    'close':  int(p[4]),
                    'volume': int(p[5]),
                })
            except Exception:
                continue
        if not rows:
            return pd.DataFrame()
        df = pd.DataFrame(rows)
        df.index = pd.to_datetime(df.pop('_date'), format='%Y%m%d')
        df.index.name = None
        df['amount'] = df['close'] * df['volume']  # 거래대금 근사값
        return df.sort_index()[['open', 'high', 'low', 'close', 'volume', 'amount']]
    except Exception:
        return pd.DataFrame()


def get_ohlcv(ticker, months=3):
    # 1차: Naver Finance fchart (Railway 포함 어디서나 동작, 빠름)
    df = _get_ohlcv_naver(ticker, months)
    if not df.empty and len(df) >= 20:
        return df
    # 2차: pykrx (로컬 개발 환경 — KRX 직접 접속 가능한 경우 폴백)
    try:
        start, end = get_date_range(months)
        df = stock.get_market_ohlcv_by_date(start, end, ticker)
        df.index = pd.to_datetime(df.index)
        rename_map = {'시가': 'open', '고가': 'high', '저가': 'low',
                      '종가': 'close', '거래량': 'volume', '거래대금': 'amount'}
        df = df.rename(columns=rename_map)
        if 'amount' not in df.columns:
            df['amount'] = 0
        return df[['open', 'high', 'low', 'close', 'volume', 'amount']]
    except Exception:
        return pd.DataFrame()


def get_investor_detail(ticker, months=3):
    """사모 포함 12컬럼 상세 수급 (detail_view=True → 5컬럼 → Naver 폴백)"""
    _ensure_krx_auth()
    start, end = get_date_range(months)
    # 1차: 상세 투자자 API (사모·연기금·금융투자 포함 12컬럼) — 인증 필요
    try:
        from pykrx.website.krx.market.wrap import get_market_trading_value_and_volume_on_ticker_by_date as _detail_fn
        df = _detail_fn(start, end, ticker, '거래량', '순매수', True)
        if not df.empty:
            df.index = pd.to_datetime(df.index)
            return df
    except Exception:
        pass
    # 2차: 요약 투자자 API (기관합계·외국인합계 5컬럼)
    try:
        df = stock.get_market_trading_volume_by_date(start, end, ticker, on='순매수')
        if not df.empty:
            df.index = pd.to_datetime(df.index)
            return df
    except Exception:
        pass
    # 3차: Naver Finance 스크래핑 (외국인·기관 순매수)
    return _get_investor_naver(ticker, months)


def _parse_naver_num(s):
    s = s.replace(',', '').replace('+', '').strip()
    try:
        return int(s)
    except Exception:
        return 0


def _find_col_idx(headers, *keywords):
    """헤더 리스트에서 키워드가 모두 포함된 컬럼 인덱스 반환"""
    for i, h in enumerate(headers):
        h_clean = h.replace(' ', '').replace('\n', '')
        if all(kw in h_clean for kw in keywords):
            return i
    return None


_NAVER_TREND_MAX_PAGE = 60   # 네이버 수급 API pageSize 상한 (61 이상이면 400)


def _get_investor_naver(ticker, months=3):
    """
    네이버 증권 수급 API에서 외국인·기관 순매수(주) 수집.
    (2026-12 네이버 금융 SPA 개편으로 frgn.naver HTML 수집이 깨져 API로 교체)
    """
    import requests
    HEADERS = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
        'Referer': 'https://m.stock.naver.com/',
    }
    url = f'https://m.stock.naver.com/api/stock/{ticker}/trend'
    limit = months * 22
    records = []
    before = None   # 이 영업일 이전 구간 요청 (API는 pageSize 최대 60)

    while len(records) < limit:
        params = {'pageSize': _NAVER_TREND_MAX_PAGE}
        if before:
            params['bizdate'] = before
        try:
            res = requests.get(url, headers=HEADERS, timeout=10, params=params)
            rows = res.json()
        except Exception:
            break

        if not isinstance(rows, list) or not rows:
            break

        found = 0
        for row in rows:
            date_str = (row.get('bizdate') or '').strip()
            if len(date_str) != 8 or not date_str.isdigit():
                continue
            records.append({
                'date': date_str,
                '외국인합계': _parse_naver_num(str(row.get('foreignerPureBuyQuant', '0'))),
                '기관합계':   _parse_naver_num(str(row.get('organPureBuyQuant', '0'))),
            })
            found += 1

        if not found:
            break
        next_before = records[-1]['date']
        if next_before == before:   # 더 과거 데이터 없음
            break
        before = next_before

    if not records:
        return pd.DataFrame()

    df = pd.DataFrame(records)
    df['date'] = pd.to_datetime(df['date'], format='%Y%m%d', errors='coerce')
    df = df.dropna(subset=['date']).set_index('date').sort_index()
    return df.tail(limit)   # 60일 단위 수집이라 요청 기간보다 길 수 있음


def get_supply_zone(ticker, months=6):
    """매물대: 가격대별 거래량 분포"""
    start, end = get_date_range(months)
    ohlcv = stock.get_market_ohlcv_by_date(start, end, ticker)
    rename_map = {'시가': 'open', '고가': 'high', '저가': 'low',
                  '종가': 'close', '거래량': 'volume', '거래대금': 'amount'}
    ohlcv = ohlcv.rename(columns=rename_map)
    if 'amount' not in ohlcv.columns:
        ohlcv['amount'] = 0

    if ohlcv.empty:
        return pd.DataFrame({'price_mid': [], 'volume': []})

    price_min = ohlcv['low'].min()
    price_max = ohlcv['high'].max()

    # 가격 범위가 너무 좁으면 현재가 기준으로 확장
    if price_max - price_min < price_min * 0.01:
        price_min = price_min * 0.97
        price_max = price_max * 1.03

    n_bins = 25
    ohlcv['avg_price'] = (ohlcv['high'] + ohlcv['low']) / 2

    bins = pd.cut(ohlcv['avg_price'], bins=n_bins)
    zone = ohlcv.groupby(bins, observed=False)['volume'].sum()

    zone_df = pd.DataFrame({
        'price_mid': [round((b.left + b.right) / 2) for b in zone.index],
        'volume': zone.values
    })

    # 거래량 0인 구간 제거 후 가격순 정렬
    zone_df = zone_df[zone_df['volume'] > 0].sort_values('price_mid').reset_index(drop=True)
    return zone_df
