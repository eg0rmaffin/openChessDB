#!/usr/bin/env python3
import os
import requests
from dotenv import load_dotenv

# читаем .env
load_dotenv()
token = os.getenv("LICHESS_TOKEN")
if not token:
    raise RuntimeError("❌ LICHESS_TOKEN не найден в .env")

# делаем тестовый запрос к API
url = "https://lichess.org/api/account"
headers = {
    "Authorization": f"Bearer {token}",
    "Accept": "application/json"
}

print(f"→ GET {url}")
resp = requests.get(url, headers=headers)
if resp.status_code == 200:
    data = resp.json()
    print("✅ API доступен")
    print(f"Пользователь: {data.get('username')}")
    print(f"Рейтинг: {data.get('perfs', {}).get('rapid', {}).get('rating', '—')} (rapid)")
else:
    print(f"❌ Ошибка {resp.status_code}: {resp.text}")
