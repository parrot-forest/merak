"""证据时刻统一使用带时区RFC3339及整数UTC纳秒，不依赖Python的小数位解析差异。"""

from datetime import datetime, timezone
import re


def parse_timestamp(value):
    if not isinstance(value, str):
        raise ValueError("Evidence timestamp must be a string with explicit timezone")
    match = re.fullmatch(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})", value)
    if match is None:
        raise ValueError("Evidence timestamp must include an explicit timezone in RFC3339")
    offset = "+00:00" if match[3] == "Z" else match[3]
    parsed = datetime.fromisoformat(match[1] + offset)
    delta = parsed - datetime(1970, 1, 1, tzinfo=timezone.utc)
    seconds = delta.days * 86400 + delta.seconds
    return seconds * 1_000_000_000 + int((match[2] or "0").ljust(9, "0"))
