from __future__ import annotations

import re
from typing import Any


CLEAN_VERSION = 2

DROP_KEYS: frozenset[str] = frozenset(
    {
        "chapters",
        "dh_url_links",
        "last_updatetime",
        "last_update_chapter_name",
        "hot_num",
        "hit_num",
        "last_update_chapter_id",
        "uid",
        "subscribe_num",
        "url_links",
        "corner_mark",
        "status",
        "comicNotice",
        "authorNotice",
    }
)


def clean_detail(detail: dict[str, Any]) -> dict[str, Any]:
    if not detail:
        return detail
    cleaned = dict(detail)
    for key in DROP_KEYS:
        cleaned.pop(key, None)
    return cleaned


_ALIAS_NAME_SPLIT_RE = re.compile(r"[,，]")
_REAL_NAME_SPLIT_RE = re.compile(r",(?=\S)")


def extract_aliases(detail: dict[str, Any]) -> list[str]:
    aliases: list[str] = []
    seen: set[str] = set()
    for key, pattern in (
        ("aliasName", _ALIAS_NAME_SPLIT_RE),
        ("realName", _REAL_NAME_SPLIT_RE),
    ):
        raw = detail.get(key)
        if not isinstance(raw, str):
            continue
        raw = raw.strip(" \t\r\n,")
        if not raw:
            continue
        for part in pattern.split(raw):
            item = part.strip()
            if not item or item in seen:
                continue
            seen.add(item)
            aliases.append(item)
    return aliases
