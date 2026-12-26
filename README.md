# Altın Fiyat Proxy

Her 5 dakikada bir Topaloğlu Altın canlı piyasa servisinden (`canlipiyasa.topaloglualtin.com`) altın, sarrafiye ve darphane fiyatlarını çeker ve `data.json`'a kaydeder. Topaloğlu Altın'ın gizlediği döviz ve çapraz kurları aynı Kapalıçarşı piyasasını sunan Hakan Altın API'si (yedek olarak Altınkaynak) üzerinden otomatik olarak tamamlar.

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
