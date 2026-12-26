# Altın Fiyat Proxy

Her 5 dakikada bir Topaloğlu Altın canlı piyasa servisinden (`canlipiyasa.topaloglualtin.com`) fiyatları çeker ve `data.json`'a kaydeder.

## Kullanım

Ham JSON verisi:
```
https://raw.githubusercontent.com/mahmudzgr/altin-proxy/refs/heads/main/data.json
```

## Yerel Çalıştırma

Ek bağımlılık gerekmez (yalnızca Python 3 standart kütüphanesi):

```bash
python3 fetch_prices.py
```
