"""
pykrx 안전 import.

pykrx 1.2.7은 모듈 로드 시점(`website/comm/webio.py`)에 환경변수 KRX_ID/KRX_PW로
자동 로그인을 시도한다. KRX가 로그인 응답을 JSON이 아닌 HTML로 돌려주면
(비밀번호 만료·접속 차단 등) JSONDecodeError가 import를 타고 올라와
앱이 부팅조차 못 하고 죽는다. (2026-12-13 Railway 배포 크래시)

→ import 동안만 자격증명을 환경변수에서 감춰 로그인 시도를 건너뛰게 하고,
  실제 로그인은 data_fetcher._ensure_krx_auth()가 try/except 안에서 수행한다.

사용법: `from pykrx import stock` 대신 `from analysis.krx_safe_import import stock`
"""
import os

_KRX_ENV_KEYS = ('KRX_ID', 'KRX_PW')
_saved = {k: os.environ.pop(k) for k in _KRX_ENV_KEYS if k in os.environ}
try:
    from pykrx import stock
finally:
    os.environ.update(_saved)

__all__ = ['stock']
