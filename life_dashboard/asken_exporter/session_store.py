"""
あすけんのログイン状態（cookie）と「止めている」印を Prefect に置く。

- cookie: Secret "asken-cookies"（JSON 文字列）。flow が毎回読み、変わっていれば書き戻す。
  手で入れ直すときは asken_exporter/save_cookies.py を使う。
- 止めている印: Variable "asken_login_blocked"。確認コードを求められたなどで
  パスワードでのログインが通らなかったときに立てる。立っている間、flow は
  あすけんにアクセスせずに終わる（確認メールが何通も飛ばないように）。
  save_cookies.py で cookie を入れ直すと消える。
"""

import json
from datetime import datetime
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

from prefect.blocks.system import Secret
from prefect.variables import Variable

COOKIE_SECRET = "asken-cookies"
BLOCK_VAR = "asken_login_blocked"


def load_cookies() -> List[Dict[str, Any]]:
    try:
        raw = Secret.load(COOKIE_SECRET).get()
    except ValueError:
        # まだ一度も保存していない
        return []
    if isinstance(raw, str):
        raw = json.loads(raw) if raw else []
    return list(raw or [])


def save_cookies(cookies: List[Dict[str, Any]]) -> None:
    Secret(value=json.dumps(cookies, ensure_ascii=False)).save(COOKIE_SECRET, overwrite=True)


def cookies_differ(a: List[Dict[str, Any]], b: List[Dict[str, Any]]) -> bool:
    def key(c: Dict[str, Any]):
        return (c.get("name"), c.get("domain"), c.get("path"), c.get("value"), c.get("expires"))

    return sorted(map(key, a), key=str) != sorted(map(key, b), key=str)


def get_block() -> Optional[Dict[str, Any]]:
    return Variable.get(BLOCK_VAR, default=None)


def set_block(reason: str) -> None:
    Variable.set(
        BLOCK_VAR,
        {
            "since": datetime.now(ZoneInfo("Asia/Tokyo")).isoformat(timespec="seconds"),
            "reason": reason[:500],
        },
        overwrite=True,
    )


def clear_block() -> bool:
    if get_block() is None:
        return False
    return Variable.unset(BLOCK_VAR)
