import io
import random

from PIL import Image

from app.pipeline.dedup import BandIndex, hamming, phash_bytes, simhash, to_signed, to_unsigned
from app.pipeline.processor import TEXT_THRESHOLD

TEXT = ("Сдаётся уютная студия в центре Нячанга, 5 минут до моря, бассейн и спортзал, "
        "есть кондиционер, стиральная машина, цена 450$ в месяц, депозит один месяц")


def test_simhash_near_duplicate():
    a = simhash(TEXT)
    b = simhash(TEXT + " 🔥 Пишите в личку!")
    c = simhash("Продаётся вилла в Дананге с видом на горы, три спальни, гараж, документы готовы, цена договорная")
    assert hamming(a, b) <= TEXT_THRESHOLD
    assert hamming(a, c) > 2 * TEXT_THRESHOLD


def test_simhash_short_text_skipped():
    assert simhash("Сдам студию 400$") is None


def test_signed_roundtrip():
    for h in (0, 1, (1 << 63) - 1, 1 << 63, (1 << 64) - 1):
        s = to_signed(h)
        assert -(1 << 63) <= s < (1 << 63)
        assert to_unsigned(s) == h


def _jpeg(seed: int, quality: int = 90) -> bytes:
    rnd = random.Random(seed)
    img = Image.new("RGB", (64, 64))
    img.putdata([(rnd.randrange(256),) * 3 for _ in range(64 * 64)])
    img = img.resize((256, 256))
    buf = io.BytesIO()
    img.save(buf, "JPEG", quality=quality)
    return buf.getvalue()


def test_phash_recompressed_same():
    a, b, c = phash_bytes(_jpeg(1, 95)), phash_bytes(_jpeg(1, 60)), phash_bytes(_jpeg(2))
    assert hamming(a, b) <= 4
    assert hamming(a, c) > 10


async def test_band_index(redis):
    idx = BandIndex(redis, "text", threshold=3)
    base = simhash(TEXT)
    await idx.add(1, base)
    near = base ^ 0b1011  # 3 бита отличаются
    far = base ^ ((1 << 64) - 1)
    assert await idx.find(near) == [(1, 3)]
    assert await idx.find(far) == []
    assert await idx.find(base, exclude_id=1) == []
