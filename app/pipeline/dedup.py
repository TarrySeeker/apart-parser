"""Поиск дублей: SimHash по тексту, pHash по первой фотографии.

Оба хеша 64-битные, «похожесть» — расстояние Хэмминга. Чтобы не сравнивать с каждым
объявлением, хеш режется на threshold+1 полос: если расстояние ≤ threshold, хотя бы
одна полоса совпадает целиком (принцип Дирихле). Полосы лежат в Redis-множествах.
"""

from __future__ import annotations

import hashlib
import io
import re

from redis.asyncio import Redis

BITS = 64
MASK = (1 << BITS) - 1
_TOKEN = re.compile(r"\w+", re.UNICODE)
_URL = re.compile(r"https?://\S+|t\.me/\S+|@\w+")
MIN_TOKENS = 8  # короче — «Сдам студию 400$» совпадёт с чужой студией за 400$


def _h64(s: str) -> int:
    return int.from_bytes(hashlib.blake2b(s.encode(), digest_size=8).digest(), "big")


def tokens(text: str) -> list[str]:
    return _TOKEN.findall(_URL.sub(" ", text.lower()))


def simhash(text: str) -> int | None:
    toks = tokens(text)
    if len(toks) < MIN_TOKENS:
        return None
    shingles = [" ".join(toks[i:i + 3]) for i in range(len(toks) - 2)]
    v = [0] * BITS
    for sh in shingles:
        h = _h64(sh)
        for i in range(BITS):
            v[i] += 1 if (h >> i) & 1 else -1
    return sum(1 << i for i in range(BITS) if v[i] > 0)


def phash_bytes(data: bytes) -> int | None:
    import imagehash
    from PIL import Image

    try:
        with Image.open(io.BytesIO(data)) as img:
            return int(str(imagehash.phash(img)), 16)
    except Exception:
        return None


def hamming(a: int, b: int) -> int:
    return ((a ^ b) & MASK).bit_count()


def to_signed(h: int | None) -> int | None:
    """BIGINT в Postgres знаковый."""
    if h is None:
        return None
    return h - (1 << 64) if h >= 1 << 63 else h


def to_unsigned(h: int | None) -> int | None:
    if h is None:
        return None
    return h & MASK


class BandIndex:
    def __init__(self, redis: Redis, kind: str, threshold: int, ttl_days: int = 30) -> None:
        self.redis = redis
        self.kind = kind
        self.threshold = threshold
        self.ttl = ttl_days * 86400
        n = threshold + 1
        widths = [BITS // n + (1 if i < BITS % n else 0) for i in range(n)]
        self._bands: list[tuple[int, int]] = []
        shift = 0
        for w in widths:
            self._bands.append((shift, (1 << w) - 1))
            shift += w

    def _keys(self, h: int) -> list[str]:
        return [f"dedup:{self.kind}:{i}:{(h >> shift) & mask:x}" for i, (shift, mask) in enumerate(self._bands)]

    async def find(self, h: int, exclude_id: int | None = None) -> list[tuple[int, int]]:
        """[(listing_id, расстояние)] по возрастанию расстояния."""
        pipe = self.redis.pipeline(transaction=False)
        for key in self._keys(h):
            pipe.smembers(key)
        found: dict[int, int] = {}
        for members in await pipe.execute():
            for member in members:
                lid_s, _, h_s = member.partition(":")
                lid = int(lid_s)
                if lid == exclude_id or lid in found:
                    continue
                d = hamming(h, int(h_s, 16))
                if d <= self.threshold:
                    found[lid] = d
        return sorted(found.items(), key=lambda x: (x[1], x[0]))

    async def add(self, listing_id: int, h: int) -> None:
        pipe = self.redis.pipeline(transaction=False)
        for key in self._keys(h):
            pipe.sadd(key, f"{listing_id}:{h:x}")
            pipe.expire(key, self.ttl)
        await pipe.execute()
