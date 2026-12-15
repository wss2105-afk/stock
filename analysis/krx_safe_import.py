"""
pykrx 안전 import + KRX 자격증명 보관소.

pykrx 1.2.7은 환경변수 KRX_ID/KRX_PW가 있으면
  1) 모듈 로드 시점(`website/comm/webio.py`)에 자동 로그인하고,
  2) 이후 요청이 실패할 때마다 환경변수를 다시 읽어 재로그인을 시도한다.
KRX가 로그인 응답을 JSON이 아닌 HTML/빈 응답으로 돌려주면
 - (1) 때문에 JSONDecodeError가 import를 타고 올라와 앱이 부팅조차 못 하고
 - (2) 때문에 종목마다 로그인 재시도가 일어나 캐시 빌드가 기어가고 로그가 폭주한다.

→ 자격증명을 프로세스 환경변수에서 빼내 이 모듈에 보관한다.
  pykrx는 자격증명을 찾지 못해 자동 로그인을 건너뛰고,
  실제 로그인은 data_fetcher._ensure_krx_auth()가 보관된 값으로
  try/except 안에서 직접 수행한다.
"""
import os

_KRX_ENV_KEYS = ('KRX_ID', 'KRX_PW')

# pop — 복원하지 않는다. 환경변수에 남겨두면 pykrx가 계속 재로그인을 시도한다.
_credentials = {k: os.environ.pop(k) for k in _KRX_ENV_KEYS if k in os.environ}

from pykrx import stock   # noqa: E402  (자격증명을 감춘 뒤 로드해야 함)


def get_krx_credentials():
    """보관된 (아이디, 비밀번호). 설정돼 있지 않으면 ('', '')."""
    return _credentials.get('KRX_ID', ''), _credentials.get('KRX_PW', '')


__all__ = ['stock', 'get_krx_credentials']
