#!/usr/bin/env python3
"""Topaloğlu Altın canlı piyasa fiyatlarını çeker ve data.json dosyasına yazar.

Altın, sarrafiye ve darphane fiyatları doğrudan Topaloğlu Altın'dan
(canlipiyasa.topaloglualtin.com) alınır. Topaloğlu Altın döviz veya çapraz
kurları gizlediği için boş/null döndüğünde, aynı Kapalıçarşı piyasasını sunan
Hakan Altın API'si (yedek olarak Altınkaynak) üzerinden tamamlanır.
"""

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

HAKAN_LATEST_URL = "https://api.hakanaltin.net/api/history/latest"
ALTINKAYNAK_CURRENCY_URL = "https://static.altinkaynak.com/public/Currency"

LIST_CATEGORIES = ("altin", "sarrafiye", "doviz", "capraz", "darphane")
DEFAULT_TIMEOUT = 15
MAX_ATTEMPTS = 3

# Eski data.json şemasındaki birebir ürün adları ve sıralamaları
DOVIZ_SPECS: tuple[tuple[str, str, str], ...] = (
    # (urun, hakan_symbol_id, altinkaynak_kod)
    ("USD/TL", "USDTRY", "USD"),
    ("EUR/TL", "EURTRY", "EUR"),
    ("GBP/TL", "GBPTRY", "GBP"),
    ("CHF/TL", "CHFTRY", "CHF"),
    ("AUD/TL", "AUDTRY", "AUD"),
    ("CAD/TL", "CADTRY", "CAD"),
    ("SAR/TL", "SARTRY", "SAR"),
    ("JPY/TL", "JPYTRY", "JPY"),
)

CAPRAZ_SPECS: tuple[tuple[str, str, str, str], ...] = (
    # (urun, hakan_symbol_id, base_kod, quote_kod)
    ("EUR/USD", "EURUSD", "EUR", "USD"),
    ("GBP/USD", "GBPUSD", "GBP", "USD"),
    ("USD/CHF", "USDCHF", "USD", "CHF"),
    ("AUD/USD", "AUDUSD", "AUD", "USD"),
    ("USD/CAD", "USDCAD", "USD", "CAD"),
    ("USD/JPY", "USDJPY", "USD", "JPY"),
    ("USD/SAR", "USDSAR", "USD", "SAR"),
)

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


def format_tr_number(value: float, decimals: int) -> str:
    """Sayıyı Türkçe ondalık/binlik biçimine çevirir (ör. 1234.5 -> '1.234,50')."""
    rounded = round(float(value), decimals)
    if rounded == 0:
        rounded = 0.0
    formatted = f"{rounded:,.{decimals}f}"
    return formatted.replace(",", "_").replace(".", ",").replace("_", ".")


def parse_tr_number(value: Any) -> float | None:
    """Türkçe ('51,370', '6.050,77') veya standart ('51.37') sayı metnini float'a çevirir."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if not text:
        return None
    if "," in text:
        text = text.replace(".", "").replace(",", ".")
    try:
        return float(text)
    except ValueError:
        return None


def trend_from_delta(delta: float) -> str:
    if delta > 0:
        return "up"
    if delta < 0:
        return "down"
    return "neutral"


def _compare_trend(current: float, previous_str: str | None) -> str:
    prev = parse_tr_number(previous_str)
    if prev is None:
        return "neutral"
    return trend_from_delta(current - prev)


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


def fetch_hakan_fx(
    timeout: int = DEFAULT_TIMEOUT,
    previous_data: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Hakan Altın API'sinden döviz ve çapraz parite kurlarını çeker."""
    req = urllib.request.Request(
        HAKAN_LATEST_URL,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "application/json, */*",
            "Accept-Language": "tr-TR,tr;q=0.9,en;q=0.8",
            "Origin": "https://www.hakanaltin.com",
            "Referer": "https://www.hakanaltin.com/",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        if resp.status != 200:
            raise RuntimeError(f"Hakan Altın API beklenmeyen durum kodu döndü: {resp.status}")
        body = _read_body(resp).decode("utf-8")

    payload = json.loads(body)
    rows = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise ValueError("Hakan Altın API yanıtında geçerli 'data' listesi yok.")

    return parse_hakan_fx_rows(rows, previous_data=previous_data)


def parse_hakan_fx_rows(
    rows: list[dict[str, Any]],
    previous_data: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Hakan Altın ham satırlarını data.json döviz ve çapraz formatına dönüştürür."""
    by_id = {
        row["symbol_id"]: row
        for row in rows
        if isinstance(row, dict) and isinstance(row.get("symbol_id"), str)
    }
    prev_doviz = {
        item["urun"]: item
        for item in (previous_data or {}).get("doviz", [])
        if isinstance(item, dict) and "urun" in item
    }
    prev_capraz = {
        item["urun"]: item
        for item in (previous_data or {}).get("capraz", [])
        if isinstance(item, dict) and "urun" in item
    }

    doviz: list[dict[str, Any]] = []
    for urun, symbol_id, _ in DOVIZ_SPECS:
        row = by_id.get(symbol_id)
        if not row:
            continue
        bid = parse_tr_number(row.get("last_bid_price"))
        ask = parse_tr_number(row.get("last_ask_price"))
        if bid is None or ask is None:
            continue
        chg = parse_tr_number(row.get("change_pct")) or 0.0
        prev_item = prev_doviz.get(urun, {})
        doviz.append(
            {
                "urun": urun,
                "alis": format_tr_number(bid, 3),
                "satis": format_tr_number(ask, 3),
                "fark": format_tr_number(chg, 2),
                "alis_trend": _compare_trend(round(bid, 3), prev_item.get("alis")),
                "satis_trend": _compare_trend(round(ask, 3), prev_item.get("satis")),
                "genel_trend": trend_from_delta(round(chg, 2)),
                "type": "doviz",
            }
        )

    capraz: list[dict[str, Any]] = []
    for urun, symbol_id, _, _ in CAPRAZ_SPECS:
        row = by_id.get(symbol_id)
        if not row:
            continue
        bid = parse_tr_number(row.get("last_bid_price"))
        ask = parse_tr_number(row.get("last_ask_price"))
        if bid is None or ask is None:
            continue
        chg = parse_tr_number(row.get("change_pct")) or 0.0
        prev_item = prev_capraz.get(urun, {})
        capraz.append(
            {
                "urun": urun,
                "alis": format_tr_number(bid, 4),
                "satis": format_tr_number(ask, 4),
                "fark": format_tr_number(chg, 2),
                "alis_trend": _compare_trend(round(bid, 4), prev_item.get("alis")),
                "satis_trend": _compare_trend(round(ask, 4), prev_item.get("satis")),
                "genel_trend": trend_from_delta(round(chg, 2)),
                "type": "capraz",
            }
        )

    if not doviz:
        raise ValueError("Hakan Altın API yanıtında döviz verisi bulunamadı.")
    return doviz, capraz


def fetch_altinkaynak_fx(
    timeout: int = DEFAULT_TIMEOUT,
    previous_data: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Altınkaynak herkese açık JSON servisinden döviz (ve türetilmiş çapraz) kurlarını çeker."""
    req = urllib.request.Request(
        ALTINKAYNAK_CURRENCY_URL,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "application/json, */*",
            "Accept-Language": "tr-TR,tr;q=0.9,en;q=0.8",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        if resp.status != 200:
            raise RuntimeError(f"Altınkaynak API beklenmeyen durum kodu döndü: {resp.status}")
        body = _read_body(resp).decode("utf-8")

    rows = json.loads(body)
    if not isinstance(rows, list):
        raise ValueError("Altınkaynak API yanıtı liste döndürmedi.")

    return parse_altinkaynak_fx_rows(rows, previous_data=previous_data)


def parse_altinkaynak_fx_rows(
    rows: list[dict[str, Any]],
    previous_data: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Altınkaynak döviz satırlarını data.json döviz ve çapraz formatına dönüştürür."""
    rates: dict[str, tuple[float, float]] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        kod = row.get("Kod")
        bid = parse_tr_number(row.get("Alis"))
        ask = parse_tr_number(row.get("Satis"))
        if isinstance(kod, str) and bid is not None and ask is not None and bid > 0 and ask > 0:
            rates[kod] = (bid, ask)

    prev_doviz = {
        item["urun"]: item
        for item in (previous_data or {}).get("doviz", [])
        if isinstance(item, dict) and "urun" in item
    }
    prev_capraz = {
        item["urun"]: item
        for item in (previous_data or {}).get("capraz", [])
        if isinstance(item, dict) and "urun" in item
    }

    doviz: list[dict[str, Any]] = []
    for urun, _, ak_kod in DOVIZ_SPECS:
        pair = rates.get(ak_kod)
        if not pair:
            continue
        bid, ask = pair
        prev_item = prev_doviz.get(urun, {})
        doviz.append(
            {
                "urun": urun,
                "alis": format_tr_number(bid, 3),
                "satis": format_tr_number(ask, 3),
                "fark": "0,00",
                "alis_trend": _compare_trend(round(bid, 3), prev_item.get("alis")),
                "satis_trend": _compare_trend(round(ask, 3), prev_item.get("satis")),
                "genel_trend": "neutral",
                "type": "doviz",
            }
        )

    capraz: list[dict[str, Any]] = []
    for urun, _, base_kod, quote_kod in CAPRAZ_SPECS:
        base_pair = rates.get(base_kod)
        quote_pair = rates.get(quote_kod)
        if not base_pair or not quote_pair:
            continue
        bid = base_pair[0] / quote_pair[1]
        ask = base_pair[1] / quote_pair[0]
        prev_item = prev_capraz.get(urun, {})
        capraz.append(
            {
                "urun": urun,
                "alis": format_tr_number(bid, 4),
                "satis": format_tr_number(ask, 4),
                "fark": "0,00",
                "alis_trend": _compare_trend(round(bid, 4), prev_item.get("alis")),
                "satis_trend": _compare_trend(round(ask, 4), prev_item.get("satis")),
                "genel_trend": "neutral",
                "type": "capraz",
            }
        )

    if not doviz:
        raise ValueError("Altınkaynak API yanıtında döviz verisi bulunamadı.")
    return doviz, capraz


def fetch_fx_supplement(
    timeout: int = DEFAULT_TIMEOUT,
    max_attempts: int = 2,
    previous_data: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str]:
    """Döviz ve çapraz verilerini Hakan Altın'dan, olmazsa Altınkaynak'tan çeker."""
    errors: list[str] = []
    sources = (
        ("hakanaltin", fetch_hakan_fx),
        ("altinkaynak", fetch_altinkaynak_fx),
    )
    for name, fetcher in sources:
        for attempt in range(1, max_attempts + 1):
            try:
                doviz, capraz = fetcher(timeout=timeout, previous_data=previous_data)
                return doviz, capraz, name
            except Exception as exc:
                errors.append(f"{name}#{attempt}: {exc}")
                if attempt < max_attempts:
                    time.sleep(attempt)
    raise RuntimeError(f"Döviz/çapraz verileri alınamadı ({'; '.join(errors)})")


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
    previous_data: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], str]:
    """Oturum çerezi + yeniden deneme + SSE yedek + döviz tamamlama ile fiyatları çeker."""
    opener, cookie_jar = build_opener()
    last_error: Exception | None = None
    data: dict[str, Any] | None = None
    source = ""

    for attempt in range(1, max_attempts + 1):
        try:
            if len(cookie_jar) == 0:
                init_session(opener, timeout=timeout)

            rest_error: Exception | None = None
            try:
                raw_payload = fetch_prices_rest(opener, timeout=timeout)
                data = normalize_prices_payload(raw_payload)
                source = "topaloglu:api/prices"
                break
            except urllib.error.HTTPError as exc:
                if exc.code == 401:
                    # Oturum çerezi geçersiz veya eksikse sayfayı yeniden açıp tekrar dene.
                    cookie_jar.clear()
                    init_session(opener, timeout=timeout)
                    try:
                        raw_payload = fetch_prices_rest(opener, timeout=timeout)
                        data = normalize_prices_payload(raw_payload)
                        source = "topaloglu:api/prices"
                        break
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
                data = normalize_prices_payload(stream_payload)
                source = "topaloglu:api/stream"
                break
            except Exception as stream_exc:
                raise RuntimeError(
                    f"REST hatası: {rest_error}; SSE hatası: {stream_exc}"
                ) from stream_exc
        except Exception as exc:
            last_error = exc
            cookie_jar.clear()
            if attempt < max_attempts:
                time.sleep(attempt)

    if data is None:
        raise RuntimeError(
            f"Topaloğlu Altın fiyatları {max_attempts} denemede alınamadı: {last_error}"
        ) from last_error

    # Topaloğlu Altın döviz/çapraz kategorilerini gizlediği için boş gelirse tamamla.
    if not data["doviz"] or not data["capraz"]:
        fx_doviz, fx_capraz, fx_source = fetch_fx_supplement(
            timeout=timeout,
            previous_data=previous_data,
        )
        if not data["doviz"]:
            data["doviz"] = fx_doviz
        if not data["capraz"]:
            data["capraz"] = fx_capraz
        source = f"{source}+{fx_source}"

    return data, source


def load_existing_json(path: str) -> dict[str, Any] | None:
    if not os.path.exists(path):
        return None
    try:
        with open(path, encoding="utf-8") as f:
            loaded = json.load(f)
        return loaded if isinstance(loaded, dict) else None
    except Exception:
        return None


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

    previous_data = load_existing_json(args.output)
    data, source = fetch_latest_prices(timeout=args.timeout, previous_data=previous_data)
    write_json_atomic(args.output, data)

    counts = ", ".join(f"{k}={len(data[k])}" for k in LIST_CATEGORIES if data.get(k))
    print(f"Başarılı ({source}): {data.get('guncelleme')} | {counts}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
