#!/usr/bin/env python3
"""Topaloğlu Altın canlı piyasa fiyatlarını çeker ve data.json dosyasına yazar."""

from __future__ import annotations

import argparse
import gzip
import http.cookiejar
import json
import os
import sys
import tempfile
import time
import urllib.error
import urllib.request
from typing import Any

BASE_URL = "https://canlipiyasa.topaloglualtin.com"
PAGE_URL = f"{BASE_URL}/canli-piyasa"
PRICES_URL = f"{BASE_URL}/api/prices"
STREAM_URL = f"{BASE_URL}/api/stream"

LIST_CATEGORIES = ("altin", "sarrafiye", "doviz", "capraz", "darphane")
DEFAULT_TIMEOUT = 15
MAX_ATTEMPTS = 3

USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def build_opener() -> tuple[urllib.request.OpenerDirector, http.cookiejar.CookieJar]:
    """Çerez destekli bir HTTP opener oluşturur."""
    cookie_jar = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cookie_jar))
    opener.addheaders = [
        ("User-Agent", USER_AGENT),
        ("Accept-Language", "tr-TR,tr;q=0.9,en;q=0.8"),
    ]
    return opener, cookie_jar


def _read_body(response: Any) -> bytes:
    raw = response.read()
    encoding = (response.headers.get("Content-Encoding") or "").lower()
    if encoding == "gzip":
        return gzip.decompress(raw)
    return raw


def init_session(
    opener: urllib.request.OpenerDirector,
    timeout: int = DEFAULT_TIMEOUT,
) -> None:
    """Canlı piyasa sayfasını açarak oturum çerezini (__Host-topalog_browser) alır."""
    req = urllib.request.Request(
        PAGE_URL,
        headers={
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Cache-Control": "no-cache",
        },
    )
    with opener.open(req, timeout=timeout) as resp:
        if resp.status != 200:
            raise RuntimeError(f"Oturum sayfası beklenmeyen durum kodu döndü: {resp.status}")
        resp.read()


def fetch_prices_rest(
    opener: urllib.request.OpenerDirector,
    timeout: int = DEFAULT_TIMEOUT,
) -> dict[str, Any]:
    """/api/prices REST uç noktasından güncel fiyatları çeker."""
    req = urllib.request.Request(
        PRICES_URL,
        headers={
            "Accept": "application/json, */*",
            "Referer": PAGE_URL,
            "Cache-Control": "no-cache",
        },
    )
    with opener.open(req, timeout=timeout) as resp:
        if resp.status != 200:
            raise RuntimeError(f"/api/prices beklenmeyen durum kodu döndü: {resp.status}")
        body = _read_body(resp).decode("utf-8")
    data = json.loads(body)
    if not isinstance(data, dict):
        raise ValueError("/api/prices JSON nesnesi döndürmedi.")
    return data


def fetch_prices_stream(
    opener: urllib.request.OpenerDirector,
    timeout: int = DEFAULT_TIMEOUT,
    max_lines: int = 50,
) -> dict[str, Any]:
    """/api/stream SSE uç noktasından ilk fiyat olayını okur (yedek kaynak)."""
    req = urllib.request.Request(
        STREAM_URL,
        headers={
            "Accept": "text/event-stream",
            "Referer": PAGE_URL,
            "Cache-Control": "no-cache",
        },
    )
    with opener.open(req, timeout=timeout) as resp:
        if resp.status != 200:
            raise RuntimeError(f"/api/stream beklenmeyen durum kodu döndü: {resp.status}")
        for _ in range(max_lines):
            raw_line = resp.readline()
            if not raw_line:
                break
            line = raw_line.decode("utf-8", errors="replace").strip()
            if not line.startswith("data:"):
                continue
            payload_text = line[len("data:") :].strip()
            if not payload_text:
                continue
            data = json.loads(payload_text)
            if isinstance(data, dict) and "prices" in data:
                return data
    raise RuntimeError("/api/stream üzerinden fiyat olayı alınamadı.")


def normalize_prices_payload(
    payload: dict[str, Any],
    fetched_at: str | None = None,
) -> dict[str, Any]:
    """API yanıtını mevcut data.json şemasıyla uyumlu hale getirir."""
    if not isinstance(payload, dict):
        raise ValueError("Geçersiz API yanıtı: sözlük bekleniyordu.")

    if isinstance(payload.get("prices"), dict):
        prices = payload["prices"]
    elif any(k in payload for k in LIST_CATEGORIES):
        prices = payload
    else:
        raise ValueError("API yanıtında 'prices' alanı bulunamadı.")

    if prices.get("success") is False:
        raise ValueError(f"API başarısız yanıt döndü: {prices.get('message') or prices.get('error')}")

    normalized: dict[str, Any] = {}
    for key in LIST_CATEGORIES:
        val = prices.get(key)
        normalized[key] = val if isinstance(val, list) else []

    # Varsa ek alanları (ör. milyem, guncelleme) koru.
    for key, val in prices.items():
        if key in normalized or key == "success":
            continue
        if val is None:
            continue
        normalized[key] = val

    if not any(normalized[key] for key in LIST_CATEGORIES):
        raise ValueError("API yanıtında hiç fiyat verisi bulunamadı.")

    normalized["cekme_zamani"] = fetched_at or time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    return normalized


def fetch_latest_prices(
    timeout: int = DEFAULT_TIMEOUT,
    max_attempts: int = MAX_ATTEMPTS,
) -> tuple[dict[str, Any], str]:
    """Oturum çerezi + yeniden deneme + SSE yedek mekanizması ile fiyatları çeker."""
    opener, cookie_jar = build_opener()
    last_error: Exception | None = None

    for attempt in range(1, max_attempts + 1):
        try:
            if len(cookie_jar) == 0:
                init_session(opener, timeout=timeout)

            rest_error: Exception | None = None
            try:
                raw_payload = fetch_prices_rest(opener, timeout=timeout)
                return normalize_prices_payload(raw_payload), "api/prices"
            except urllib.error.HTTPError as exc:
                if exc.code == 401:
                    # Oturum çerezi geçersiz veya eksikse sayfayı yeniden açıp tekrar dene.
                    cookie_jar.clear()
                    init_session(opener, timeout=timeout)
                    try:
                        raw_payload = fetch_prices_rest(opener, timeout=timeout)
                        return normalize_prices_payload(raw_payload), "api/prices"
                    except Exception as retry_exc:
                        rest_error = retry_exc
                else:
                    rest_error = exc
            except Exception as exc:
                rest_error = exc

            # REST başarısız olursa veya geçersiz veri dönerse SSE akışını yedek olarak dene.
            try:
                if len(cookie_jar) == 0:
                    init_session(opener, timeout=timeout)
                stream_payload = fetch_prices_stream(opener, timeout=timeout)
                return normalize_prices_payload(stream_payload), "api/stream"
            except Exception as stream_exc:
                raise RuntimeError(
                    f"REST hatası: {rest_error}; SSE hatası: {stream_exc}"
                ) from stream_exc
        except Exception as exc:
            last_error = exc
            cookie_jar.clear()
            if attempt < max_attempts:
                time.sleep(attempt)

    raise RuntimeError(
        f"Topaloğlu Altın fiyatları {max_attempts} denemede alınamadı: {last_error}"
    ) from last_error


def write_json_atomic(output_path: str, data: dict[str, Any]) -> None:
    """JSON dosyasını atomik olarak yazar (yarım yazım riskini önler)."""
    directory = os.path.dirname(os.path.abspath(output_path)) or "."
    fd, tmp_path = tempfile.mkstemp(prefix=".data.", suffix=".tmp", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
            f.write("\n")
        os.replace(tmp_path, output_path)
    except Exception:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Topaloğlu Altın canlı fiyatlarını çeker.")
    parser.add_argument(
        "--output",
        default="data.json",
        help="Çıktı JSON dosyasının yolu (varsayılan: data.json)",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=DEFAULT_TIMEOUT,
        help=f"İstek zaman aşımı saniye cinsinden (varsayılan: {DEFAULT_TIMEOUT})",
    )
    args = parser.parse_args(argv)

    data, source = fetch_latest_prices(timeout=args.timeout)
    write_json_atomic(args.output, data)

    counts = ", ".join(f"{k}={len(data[k])}" for k in LIST_CATEGORIES if data.get(k))
    print(f"Başarılı ({source}): {data.get('guncelleme')} | {counts}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
