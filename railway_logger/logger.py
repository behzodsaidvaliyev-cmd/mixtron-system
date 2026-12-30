import os
import hmac
import shutil
import socket
import sqlite3
import tempfile
import time
import json
import math
import calendar
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import urllib.request
from urllib.parse import urlparse, parse_qs, quote, urlencode
import paho.mqtt.client as mqtt

import hisobot

MQTT_BROKER = os.environ.get("MQTT_BROKER", "5a03687ae2394725ba4e934337264c51.s1.eu.hivemq.cloud")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "8883"))
MQTT_USER = os.environ["MQTT_USER"]
MQTT_PASSWORD = os.environ["MQTT_PASSWORD"]

# Har qanday zavod/qurilma "<nom>/data" va "<nom>/events" topic'lariga yozsa, avtomatik qabul qilinadi
# (masalan mixtron2/data, zavod1/data - kodga tegmasdan yangi qurilma qo'shsa bo'ladi)
DATA_TOPIC_FILTER = "+/data"
EVENTS_TOPIC_FILTER = "+/events"

DB_PATH = os.environ.get("DB_PATH", "/data/mixtron.db")
HTTP_PORT = int(os.environ.get("PORT", "8080"))
UZ_OFFSET = 5 * 3600  # O'zbekiston UTC+5
DEFAULT_DEVICE = os.environ.get("DEFAULT_DEVICE", "zavod3")  # ?zavod= berilmasa, shu ishlatiladi

# --- Jimlik nazorati ---
# Qurilma o'chsa yoki internetdan uzilsa, buni hech kim sezmasdan kunlab
# ma'lumot yo'qolishi mumkin - bir marta uchala qurilma olti kun jim qolgan
# va buni ancha keyin payqaganmiz. Shuning uchun jimlik alohida kuzatiladi.
# Bundan oldingi sana = qurilmada soat bo'lmagan (2000-yil) yoki NTP
# aylanishiga tushgan (2036-yil) degani. Loyiha 2026-yilda boshlangan.
EVENT_TS_MIN = 1750000000       # ~2025-06-15

# Bir martalik tuzatish. zavod3 da 2026-09-06 21:31 da yozilgan uchta voqea
# 5 soatlik uzilishdan keyin yuborilgan va serverda QABUL QILINGAN lahza
# (02:40:05) bilan saqlangan. Haqiqiy vaqt taxmin emas - o'sha motosoat
# qiymatlari o'lchovlarda aynan quyidagi soniyalarda qayd etilgan.
# Sabab qurilma kodida tuzatilgan, shuning uchun bu ro'yxat o'smaydi.
# Ustunlar: zavod, bazadagi sana, holat, motosoat, haqiqiy sana
BIR_MARTALIK_TUZATISH = [
    ("zavod3", "2026-09-07 02:40:05", "BOOT", 197.8959, "2026-09-06 21:31:44"),
    ("zavod3", "2026-09-07 02:40:05", "OFF",  197.8959, "2026-09-06 21:31:44"),
    ("zavod3", "2026-09-07 02:40:05", "ON",   197.8964, "2026-09-06 21:31:50"),
    # 2026-12-16 zavod2: internetsiz qayta yuklanishlarda soat yo'qolib, voqealar
    # keyingi yoqilish boshlangan payt (13:47) bilan ketgan. Haqiqiy vaqt
    # motosoatdan: YONDI ~11:45; qayta yuklanishlar aloqasizlikdan 30 va 90
    # daqiqa keyin (OFFLINE_REBOOT_S), 11:42 dan.
    ("zavod2", "2026-12-16 13:47:01", "ON",   1134.7255, "2026-12-16 11:45:00"),
    ("zavod2", "2026-12-16 13:47:01", "BOOT", 1135.1555, "2026-12-16 12:12:30"),
    ("zavod2", "2026-12-16 13:47:06", "BOOT", 1136.1550, "2026-12-16 13:12:30"),
]

# --- zavod1 ESP32 almashtirildi (2026-11-10) ---
# Eski qurilma 2026-11-07 21:54 da tarmoqdan qolib ketdi, lekin 10.11 12:27
# gacha o'lchab, 16 ta voqeani xotirasida saqladi (USB orqali o'qildi).
# Yangi qurilma 12:29:26 da 1480.8155 dan boshladi; 15:27:57 da
# SET_MOTOSOAT bilan eski hisoblagichdan davom ettirildi. Oradagi yangi
# qurilma qiymatlari ALMASHISH_FARQI ga suriladi - aks holda motosoat 15:27
# da 55 soat "sakrab", o'sha kunga 55 soat ish qo'shilardi.
# oxirgi qiymat - shundan kichigi hali surilmagan: yangi qurilma 1480-1484, surilgani 1536+
ALMASHISH = ("zavod1", "2026-11-10 12:29:26", "2026-11-10 15:27:57", 55.540611, 1500.0)
ESKI_QURILMA_VOQEALARI = [   # (zavod, event_ts UTC, tur, motosoat)
    ("zavod1", 1794103324, "OFF", 1489.9444), ("zavod1", 1794109375, "ON", 1489.9486),
    ("zavod1", 1794109392, "OFF", 1489.9486), ("zavod1", 1794110882, "ON", 1489.9527),
    ("zavod1", 1794188018, "OFF", 1511.3752), ("zavod1", 1794188574, "ON", 1511.3791),
    ("zavod1", 1794188634, "OFF", 1511.3916), ("zavod1", 1794190198, "ON", 1511.3955),
    ("zavod1", 1794190316, "OFF", 1511.4241), ("zavod1", 1794190404, "ON", 1511.4283),
    ("zavod1", 1794197364, "OFF", 1513.3575), ("zavod1", 1794198782, "ON", 1513.3613),
    ("zavod1", 1794234580, "OFF", 1523.3013), ("zavod1", 1794234596, "ON", 1523.3055),
    ("zavod1", 1794279635, "OFF", 1535.8125), ("zavod1", 1794293723, "ON", 1535.8166),
]

SILENCE_LIMIT_S = int(os.environ.get("SILENCE_LIMIT_S", "600"))   # 10 daqiqa
SILENCE_CHECK_S = int(os.environ.get("SILENCE_CHECK_S", "60"))    # tekshirish oralig'i
SILENCE_FORGET_S = 7 * 86400        # shuncha vaqt ko'rinmagan qurilma kuzatilmaydi
TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")
# "MIXTRON ZAVOD HOLATI" kanali: zavod yondi/o'chdi xabarlari va hisobotlar.
# Aloqa uzilishi ogohlantirishlari faqat shaxsiy chatga (TELEGRAM_CHAT_ID) boradi -
# foydalanuvchi so'rovi bilan kanaldan olib tashlangan (2026-10-26).
TELEGRAM_CHANNEL_ID = os.environ.get("TELEGRAM_CHANNEL_ID", "")
KECHIKKAN_VOQEA_S = 300     # voqea bundan kech kelsa "kechikib keldi" deb belgilanadi
# Bundan eski ON/OFF kanalga YUBORILMAYDI (bazaga baribir yoziladi, hisobotlarda
# ko'rinadi). 2026-10-31 zavod2 5 kunlik aloqasizlikdan keyin 34 ta eski voqeani
# birdan yubordi - kanal ularga to'lib ketmasin (foydalanuvchi so'rovi).
KANAL_ESKI_CHEGARA_S = int(os.environ.get("KANAL_ESKI_CHEGARA_S", str(2 * 3600)))

# Kunlik infografika hisobot (hisobot.py): har kuni shu vaqtda o'tgan kun uchun
HISOBOT_VAQTI = os.environ.get("HISOBOT_VAQTI", "00:02")
# Smena hisoboti: 08:00 dan keyingi kun 08:00 gacha, shu vaqtda yuboriladi
SMENA_VAQTI = os.environ.get("SMENA_VAQTI", "08:01")
SMENA_BOSHI_SOAT = 8
HISOBOT_ZAVODLAR = [z.strip() for z in os.environ.get("HISOBOT_ZAVODLAR", "zavod1,zavod2,zavod3").split(",") if z.strip()]
HAFTA_KUNLARI = ["dushanba", "seshanba", "chorshanba", "payshanba", "juma", "shanba", "yakshanba"]

# RLock (oddiy Lock emas): qulf olgan funksiya ichidan yana qulf
# oladigan funksiya chaqirilsa, oddiy Lock butun xizmatni abadiy
# qotirib qo'yadi. RLock bunday holatda xavfsiz ishlaydi.
db_lock = threading.RLock()


def get_conn():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS readings (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            received_at TEXT DEFAULT (datetime('now')),
            device TEXT,
            status TEXT,
            volt REAL,
            amp REAL,
            watt REAL,
            motosoat REAL,
            energy REAL,
            freq REAL,
            pf REAL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS cycle_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            received_at TEXT DEFAULT (datetime('now')),
            device TEXT,
            event_ts INTEGER,
            event_time_local TEXT,
            event_type TEXT,
            motosoat REAL
        )
    """)
    for stmt in (
        "ALTER TABLE readings ADD COLUMN received_ts INTEGER",
        "ALTER TABLE readings ADD COLUMN device TEXT",
        "ALTER TABLE cycle_events ADD COLUMN device TEXT",
        "ALTER TABLE cycle_events ADD COLUMN event_time_local TEXT",
    ):
        try:
            conn.execute(stmt)
        except sqlite3.OperationalError:
            pass  # ustun allaqachon bor
    conn.commit()

    # eski yozuvlarda device bo'sh - bular birinchi ESP32'dan (mixtron2) kelgani ma'lum
    conn.execute("UPDATE readings SET device = 'mixtron2' WHERE device IS NULL")
    conn.execute("UPDATE cycle_events SET device = 'mixtron2' WHERE device IS NULL")
    conn.commit()

    # Indekslarsiz har bir /today_hours, /month_hours, /readings.csv so'rovi
    # millionlab qatorni boshidan oxirigacha o'qirdi. Dashboard bularni har
    # 5 soniyada so'ragani uchun CPU doim band bo'lib, Railway hisobi oyiga
    # $9 ga chiqib ketgan. Birinchi ishga tushishda bir necha soniya oladi.
    conn.execute("CREATE INDEX IF NOT EXISTS idx_readings_device_ts ON readings (device, received_ts)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_readings_ts ON readings (received_ts)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_events_device_ts ON cycle_events (device, event_ts)")
    # Kunlik hisobot qaysi sana uchun yuborilgani - qayta ishga tushganda takrorlanmasin
    conn.execute("CREATE TABLE IF NOT EXISTS hisobot_yuborilgan (sana TEXT PRIMARY KEY, yuborilgan_ts INTEGER)")
    # Shubhali deb kanalga yuborilmay, shaxsiy chatga ushlab qolingan hisobotlar
    conn.execute("CREATE TABLE IF NOT EXISTS hisobot_ushlangan (kalit TEXT PRIMARY KEY, ts INTEGER, sabab TEXT)")
    # Telegramga ketgan (yoki to'xtatilgan) har bir xabar - nazorat uchun
    conn.execute("CREATE TABLE IF NOT EXISTS telegram_jurnal ("
                 "id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER, tur TEXT, matn TEXT, natija TEXT)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_tg_jurnal_ts ON telegram_jurnal (ts)")
    # Solyarka bochkasi datchigi (esp32_solyarka). Drobilka jadvallaridan
    # ALOHIDA: readings ga tushsa jimlik nazorati, hisobotlar va kanal uni
    # zavod deb o'ylab qolardi. Bir (qurilma, vaqt) ikki marta yozilmaydi -
    # qurilma navbatni QoS 1 bilan yuboradi va takror kelishi mumkin.
    conn.execute("CREATE TABLE IF NOT EXISTS solyarka ("
                 "id INTEGER PRIMARY KEY AUTOINCREMENT, device TEXT, ts INTEGER, "
                 "masofa REAL, yaxshi INTEGER, jami INTEGER, received_ts INTEGER, "
                 "UNIQUE (device, ts))")
    # Bochka o'lchamlari qurilmaning o'zidan (telefon sahifasida PIN bilan
    # o'zgartiriladi). Kelmagan bo'lsa SOLYARKA_* o'zgaruvchilari ishlatiladi.
    conn.execute("CREATE TABLE IF NOT EXISTS solyarka_sozlama ("
                 "device TEXT PRIMARY KEY, sensor_sm REAL, litr_sm REAL, sigim REAL, ts INTEGER)")
    # Yotiq silindr bochka (zavod 3): shakl/diametr/uzunlik. Eski jadvalga ustun qo'shiladi.
    for _ustun, _tur in (("shakl", "TEXT"), ("diametr_sm", "REAL"), ("uzunlik_sm", "REAL")):
        try:
            conn.execute("ALTER TABLE solyarka_sozlama ADD COLUMN %s %s" % (_ustun, _tur))
        except sqlite3.OperationalError:
            pass            # ustun allaqachon bor
    conn.commit()

    # eski yozuvlarda received_ts bo'sh qolgan - received_at matnidan orqaga qarab to'ldiramiz
    rows = conn.execute("SELECT id, received_at FROM readings WHERE received_ts IS NULL").fetchall()
    for row_id, received_at in rows:
        try:
            ts = calendar.timegm(time.strptime(received_at, "%Y-%m-%d %H:%M:%S"))
            conn.execute("UPDATE readings SET received_ts = ? WHERE id = ?", (ts, row_id))
        except Exception:
            pass
    if rows:
        conn.commit()
        print("[DB] {} ta eski yozuvga vaqt to'ldirildi".format(len(rows)))

    # eski voqealarda event_time_local bo'sh qolgan - event_ts'dan qayta hisoblab to'ldiramiz
    event_rows = conn.execute("SELECT id, event_ts FROM cycle_events WHERE event_time_local IS NULL").fetchall()
    for row_id, event_ts in event_rows:
        try:
            t = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(event_ts + UZ_OFFSET))
            conn.execute("UPDATE cycle_events SET event_time_local = ? WHERE id = ?", (t, row_id))
        except Exception:
            pass
    if event_rows:
        conn.commit()
        print("[DB] {} ta eski voqeaga mahalliy vaqt to'ldirildi".format(len(event_rows)))

    # ISHONCHSIZ SANALI voqealarni tarix boshiga ko'chirish.
    #
    # Qurilmalarni sozlash kunlarida soat himoyasi hali yo'q edi: soati
    # sozlanmagan qurilma voqealarni 2000-yil sanasi bilan, NTP aylanishiga
    # tushgani esa 2036-yil sanasi bilan yozib yuborgan. 2036-yilgi yozuv
    # ro'yxatda eng tepaga chiqib, haqiqiy voqealarni pastga suradi.
    #
    # Yozuv O'CHIRILMAYDI: faqat sanasi shu qurilmaning eng birinchi haqiqiy
    # o'lchovi vaqtiga qo'yiladi. Motosoat va holat qiymatlari saqlanadi.
    hozir = time.time()
    yomon = conn.execute(
        "SELECT id, device, event_ts FROM cycle_events "
        "WHERE event_ts < ? OR event_ts > ?",
        (EVENT_TS_MIN, hozir + 86400),
    ).fetchall()
    if yomon:
        birinchi = {}
        for row_id, device, eski_ts in yomon:
            if device not in birinchi:
                r = conn.execute(
                    "SELECT MIN(received_ts) FROM readings WHERE device = ? AND received_ts >= ?",
                    (device, EVENT_TS_MIN),
                ).fetchone()
                birinchi[device] = (r[0] if r and r[0] else hozir)
            yangi_ts = birinchi[device]
            conn.execute(
                "UPDATE cycle_events SET event_ts = ?, event_time_local = ? WHERE id = ?",
                (yangi_ts,
                 time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(yangi_ts + UZ_OFFSET)),
                 row_id),
            )
            print("[DB] {} : {} -> {} (ishonchsiz sana to'g'rilandi)".format(
                device,
                time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(eski_ts + UZ_OFFSET)),
                time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(yangi_ts + UZ_OFFSET))))
        conn.commit()
        print("[DB] jami {} ta ishonchsiz sanali voqea to'g'rilandi".format(len(yomon)))

    # Aniq ma'lum bo'lgan yakka yozuvlarni to'g'rilash (yuqoridagi ro'yxat).
    # Sana bazadagi qiymatga TO'LIQ mos kelsagina almashtiriladi - shu sabab
    # ikkinchi ishga tushirishda hech narsa o'zgarmaydi.
    tuzatildi = 0
    for device, eski_local, tur, ms, yangi_local in BIR_MARTALIK_TUZATISH:
        try:
            eski_ts = local_str_to_utc_ts(eski_local)
            yangi_ts = local_str_to_utc_ts(yangi_local)
        except Exception:
            continue
        cur = conn.execute(
            "UPDATE cycle_events SET event_ts = ?, event_time_local = ? "
            "WHERE device = ? AND event_ts = ? AND event_type = ? "
            "AND ABS(motosoat - ?) < 0.00005",
            (yangi_ts,
             time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(yangi_ts + UZ_OFFSET)),
             device, eski_ts, tur, ms),
        )
        if cur.rowcount:
            tuzatildi += cur.rowcount
            print("[DB] {} : {} {} -> {} (aniqlangan haqiqiy vaqt)".format(
                device, tur, eski_local, yangi_local))
    if tuzatildi:
        conn.commit()
        print("[DB] jami {} ta voqea sanasi aniqlashtirildi".format(tuzatildi))

    # Qurilma almashtirilgan oraliqni moslash (yuqoridagi ALMASHISH). Faqat
    # hali surilmagan (eski hisoblagichdan kichik) qiymatlar o'zgaradi -
    # qayta ishga tushishda hech narsa o'zgarmaydi.
    z, dan, gacha, farq, surilmagan = ALMASHISH
    dan_ts, gacha_ts = local_str_to_utc_ts(dan), local_str_to_utc_ts(gacha)
    n_r = conn.execute("UPDATE readings SET motosoat = motosoat + ? WHERE device = ? "
                       "AND received_ts >= ? AND received_ts < ? AND motosoat < ?",
                       (farq, z, dan_ts, gacha_ts, surilmagan)).rowcount
    n_v = conn.execute("UPDATE cycle_events SET motosoat = motosoat + ? WHERE device = ? "
                       "AND event_ts >= ? AND event_ts < ? AND motosoat < ?",
                       (farq, z, dan_ts, gacha_ts, surilmagan)).rowcount
    n_q = 0
    for device, ts, tur, ms in ESKI_QURILMA_VOQEALARI:
        if not conn.execute("SELECT 1 FROM cycle_events WHERE device = ? AND event_ts = ? AND event_type = ?",
                            (device, ts, tur)).fetchone():
            conn.execute("INSERT INTO cycle_events (device, event_ts, event_time_local, event_type, motosoat) "
                         "VALUES (?, ?, ?, ?, ?)",
                         (device, ts, time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(ts + UZ_OFFSET)), tur, ms))
            n_q += 1
    conn.commit()
    if n_r or n_v or n_q:
        print("[DB] {} almashtirish: {} o'lchov va {} voqea motosoati +{} soat, eski qurilmadan {} voqea".format(
            z, n_r, n_v, farq, n_q))

    # Elektr uzilishidagi OFF voqealari (BOOT yonida yozilgan) - vaqti motosoatdan.
    # Tuzatilgandan keyin OFF BOOT yonida qolmaydi, demak qayta ishga
    # tushirishda hech narsa o'zgarmaydi.
    for off_id, device, off_ts, off_mot in conn.execute(
            "SELECT o.id, o.device, o.event_ts, o.motosoat FROM cycle_events o WHERE o.event_type = 'OFF' "
            "AND EXISTS (SELECT 1 FROM cycle_events b WHERE b.device = o.device AND b.event_type = 'BOOT' "
            "AND b.event_ts BETWEEN o.event_ts - ? AND o.event_ts + ?)",
            (ELEKTR_BOOT_YAQIN_S, ELEKTR_BOOT_YAQIN_S)).fetchall():
        yangi = elektr_uzilish_vaqti(conn, device, off_ts, off_mot)
        if yangi is not None:
            conn.execute("UPDATE cycle_events SET event_ts = ?, event_time_local = ? WHERE id = ?",
                         (yangi, time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(yangi + UZ_OFFSET)), off_id))
            print("[DB] {} elektr uzilishi: OFF {} -> {} (motosoat bo'yicha)".format(
                device, time.strftime("%Y-%m-%d %H:%M", time.gmtime(off_ts + UZ_OFFSET)),
                time.strftime("%H:%M", time.gmtime(yangi + UZ_OFFSET))))
    conn.commit()

    return conn


# --- Elektr uzilishi ---
# Elektr ketganda drobilka ham, ESP32 ham birga o'chadi: ESP32 o'zi o'lik
# bo'lgani uchun OFF ni yozolmaydi. Elektr kelib ESP32 yonganda xotirasidagi
# oxirgi holat ON, haqiqiy holat OFF - shu payt (BOOT bilan bir soniyada) OFF
# yoziladi. Haqiqiy o'chish vaqti motosoatdan topiladi: ESP32 motosoatni har
# 60 s da xotiraga saqlaydi, demak u elektr ketgan payt (~1 daqiqa aniqlikda)
# to'xtagan. Oxirgi ma'lum ON nuqtasi + shu orada o'sgan motosoat = o'chish.
# 2026-10-31 zavod2: ON 17:33 (938.5808), elektr ~18:28, OFF+BOOT 19:50 (939.4947).
ELEKTR_BOOT_YAQIN_S = 15
ELEKTR_OLCHOV_ZAXIRA_S = 600


def elektr_uzilish_vaqti(conn, device, off_ts, off_mot):
    """OFF BOOT yonida bo'lsa - motosoat bo'yicha haqiqiy o'chish vaqti, aks holda None."""
    with db_lock:
        boot = conn.execute(
            "SELECT 1 FROM cycle_events WHERE device = ? AND event_type = 'BOOT' AND event_ts BETWEEN ? AND ?",
            (device, off_ts - ELEKTR_BOOT_YAQIN_S, off_ts + ELEKTR_BOOT_YAQIN_S)).fetchone()
        if not boot:
            return None
        chegara = off_ts - ELEKTR_BOOT_YAQIN_S
        ev = conn.execute(
            "SELECT event_ts, event_type, motosoat FROM cycle_events WHERE device = ? "
            "AND event_type IN ('ON', 'OFF') AND event_ts < ? ORDER BY event_ts DESC LIMIT 1",
            (device, chegara)).fetchone()
        # O'lchov vaqti server soati, voqea vaqti ESP32 soati: yonishdan keyingi
        # birinchi OFF o'lchovi BOOT dan "oldin" bo'lib qolishi mumkin
        # (2026-10-31 zavod2: o'lchov 19:49, BOOT 19:50:11) - shuning uchun
        # o'lchovlardan faqat OFF dan 10 daqiqa oldingilari olinadi.
        rd = conn.execute(
            "SELECT received_ts, status, motosoat FROM readings WHERE device = ? AND received_ts < ? "
            "ORDER BY received_ts DESC LIMIT 1", (device, off_ts - ELEKTR_OLCHOV_ZAXIRA_S)).fetchone()
    oxirgi = max([x for x in (ev, rd) if x], key=lambda x: x[0], default=None)
    if not oxirgi or oxirgi[1] != "ON" or oxirgi[2] is None or off_mot is None:
        return None
    taxmin = oxirgi[0] + max(0.0, off_mot - oxirgi[2]) * 3600
    taxmin = int(min(max(taxmin, oxirgi[0]), off_ts))
    return taxmin if off_ts - taxmin > 120 else None


def broker_nomi(host):
    return "hivemq" if "hivemq" in host else "mixtron-broker"


# Nazorat uchun: qurilma oxirgi marta qaysi brokerdan keldi (zaxira HiveMQ'da
# qolib ketsa ko'rinsin) va logger brokerlarga ulanganmi.
_oxirgi_broker = {}        # zavod -> (broker, birinchi_ts, oxirgi_ts)
_mqtt_ulangan = {}         # broker -> (ulanganmi, ts)


def on_connect(client, userdata, flags, rc, properties=None):
    print("[MQTT] connected ({}), rc =".format(userdata.get("broker")), rc)
    _mqtt_ulangan[broker_nomi(userdata["broker"])] = (True, int(time.time()))
    client.subscribe(DATA_TOPIC_FILTER)
    client.subscribe(EVENTS_TOPIC_FILTER)


def on_disconnect(client, userdata, flags, rc, properties=None):
    print("[MQTT] disconnected ({}), rc =".format(userdata.get("broker")), rc)
    _mqtt_ulangan[broker_nomi(userdata["broker"])] = (False, int(time.time()))


def on_message(client, userdata, msg):
    conn = userdata["conn"]
    device = msg.topic.split("/")[0]
    line = msg.payload.decode("utf-8", "ignore")
    hozir = int(time.time())
    br = broker_nomi(userdata["broker"])
    oldin = _oxirgi_broker.get(device)
    _oxirgi_broker[device] = (br, oldin[1] if oldin and oldin[0] == br else hozir, hozir)

    if line.startswith("DATA|"):
        try:
            parts = line.split("|")
            status, volt, amp, watt, motosoat, energy, freq, pf = parts[1:9]
            with db_lock:
                conn.execute(
                    "INSERT INTO readings (device, status, volt, amp, watt, motosoat, energy, freq, pf, received_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (device, status, float(volt), float(amp), float(watt), float(motosoat), float(energy), float(freq), float(pf), int(time.time())),
                )
                conn.commit()
            print("[DB] saved ({}): {}".format(device, line))
            holat_otishini_kuzat(conn, device, status, float(motosoat), int(time.time()))
        except Exception as e:
            print("[DB] parse/save error:", e, "line:", line)

    elif line.startswith("EVENT|"):
        try:
            parts = line.split("|")
            event_ts, event_type, motosoat = int(parts[1]), parts[2], parts[3]
            # Qurilma vaqtni aniqlay olmagan bo'lsa (NTP bloklangan tarmoq)
            # 0 yuboradi - bunda serverning O'Z soati ishlatiladi, aks holda
            # voqea 1970-yil sanasi bilan yozilib, hisobotlarni buzardi.
            #
            # Ishonchsiz KELAJAK sanasi ham shu yerda ushlanadi: NTP protokoli
            # 2036-02-07 da "aylanadi" va ba'zi javoblar 136 yil noto'g'ri vaqt
            # beradi. Bazada aynan shunday yozuv topilgan (zavod1, 2036-02-07).
            # Qurilmada ham himoya bor, lekin eski kodli qurilma ulanib qolsa
            # server oxirgi to'siq bo'lib turadi.
            now = int(time.time())
            if event_ts <= 0:
                event_ts = now
                print("[EVENT] qurilmada vaqt yo'q edi - server vaqti qo'yildi")
            elif event_ts > now + 86400 or event_ts < 1700000000:
                print("[EVENT] ishonchsiz sana", event_ts, "- server vaqti qo'yildi")
                event_ts = now
            elektr = None
            if event_type == "OFF":
                elektr = elektr_uzilish_vaqti(conn, device, event_ts, float(motosoat))
                if elektr is not None:
                    print("[EVENT] {} elektr uzilishi: OFF {} -> {} (motosoat bo'yicha)".format(
                        device, time.strftime("%H:%M:%S", time.gmtime(event_ts + UZ_OFFSET)),
                        time.strftime("%H:%M:%S", time.gmtime(elektr + UZ_OFFSET))))
                    event_ts = elektr
            event_time_local = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(event_ts + UZ_OFFSET))
            with db_lock:
                # Proshivka voqeani QoS 1 bilan yuboradi: PUBACK yo'qolsa bir xil
                # voqea qayta keladi. Bir xil (zavod, vaqt, tur) ikkinchi marta
                # yozilmaydi va kanalga ham qayta chiqmaydi.
                bor = conn.execute(
                    "SELECT 1 FROM cycle_events WHERE device = ? AND event_ts = ? AND event_type = ?",
                    (device, event_ts, event_type),
                ).fetchone()
                if not bor:
                    conn.execute(
                        "INSERT INTO cycle_events (device, event_ts, event_time_local, event_type, motosoat) VALUES (?, ?, ?, ?, ?)",
                        (device, event_ts, event_time_local, event_type, float(motosoat)),
                    )
                    conn.commit()
            if bor:
                print("[EVENT] takroriy ({}): {} at {} - o'tkazib yuborildi".format(
                    device, event_type, event_time_local))
                return
            # Qo'shimcha maydonlar (masalan BOOT uchun "rc=3" - qayta yuklanish
            # sababi: 1 quvvat/brownout, 2 dastur o'zi (machine.reset), 3 WDT) faqat logda ko'rinadi.
            print("[EVENT] saved ({}): {} at {} (mahalliy vaqt) motosoat = {}{}".format(
                device, event_type, event_time_local, motosoat,
                " " + " ".join(parts[4:]) if len(parts) > 4 else ""))
            if event_type in ("ON", "OFF"):          # BOOT - qurilma yoqilgani, drobilka ishi emas
                kanalga_holat_yubor(conn, device, event_type, event_ts, now,
                                    "⚡ elektr o'chgan edi" if elektr is not None else "")
            elif event_type == "BOOT":
                boot_oldidagi_offni_tuzat(conn, device, event_ts)
        except Exception as e:
            print("[EVENT] parse/save error:", e, "line:", line)

    elif line.startswith("LEVEL|"):
        solyarka_saqla(conn, device, line)

    elif line.startswith("CFG|"):
        solyarka_sozlama_saqla(conn, device, line)


# --- Solyarka bochkasi ---
# Qurilma faqat MASOFANI (sensordan suyuqlik yuzasigacha, sm) yuboradi.
# Litr shu yerda hisoblanadi - bochka o'lchami o'zgarsa yoki aniqlansa,
# proshivkaga tegmasdan Railway o'zgaruvchisini almashtirish kifoya.
SOLYARKA_SENSOR_SM = float(os.environ.get("SOLYARKA_SENSOR_SM", "200"))   # sensordan bochka tubigacha
SOLYARKA_LITR_SM = float(os.environ.get("SOLYARKA_LITR_SM", "28.65"))     # 1 sm sath = shuncha litr
SOLYARKA_SIGIM = float(os.environ.get("SOLYARKA_SIGIM", "5730"))          # to'liq bochka, litr
# Kesimi OVAL yotiq bochkalar. Plata faqat dumaloq kesimni biladi va CFG da
# "eski" o'lchamlarni yuboradi; plataga tegmaslik uchun ular shu yerda almashtiriladi.
# Plata boshqa o'lcham yuborsa (telefon sahifasidan o'zgartirilsa) - platanikiga ishoniladi.
# solyarka3: tub 166 sm, 21.12.2026 da quyilgan ~2200 L bilan tasdiqlangan (hisob: 2201 L).
SOLYARKA_OVAL = {
    "solyarka3": {
        # platadagi sensor_sm, diametr_sm, uzunlik_sm: eskisi va SET_CFG bilan tub to'g'rilangani
        "eski": ((237.0, 190.0, 360.0), (166.0, 190.0, 360.0)),
        "sensor_sm": 166.0, "balandlik_sm": 179.33, "eni_sm": 190.0, "uzunlik_sm": 355.0, "sigim": 9500.0,
    },
}
SOLYARKA_BOSH_ZAXIRA_SM = 3.0  # tubdan shuncha uzoq o'qish ham "bo'sh" deb qabul qilinadi
SOLYARKA_OLIK_ZONA_SM = 3.0  # A02YYUW bundan yaqinni o'lchamaydi
SOLYARKA_QADAM_L = 10        # saytda shu qadamga yaxlitlanadi - har daqiqa "sakramasin"
SOLYARKA_OYNA_S = 300        # oxirgi shuncha vaqt o'lchovlari medianasi ko'rsatiladi
SOLYARKA_JIM_S = 900         # shuncha vaqt o'lchov kelmasa - "aloqa yo'q"


def solyarka_saqla(conn, device, line):
    """LEVEL|unix_ts|masofa_sm|yaxshi/jami  (masofa -1 = datchik javob bermadi)."""
    try:
        parts = line.split("|")
        ts = int(parts[1])
        masofa = float(parts[2])
        yaxshi, jami = (int(x) for x in parts[3].split("/"))
        hozir = int(time.time())
        if ts <= 0 or ts > hozir + 86400 or ts < 1700000000:
            ts = hozir           # qurilmada vaqt yo'q yoki ishonchsiz - server vaqti
        with db_lock:
            conn.execute(
                "INSERT OR IGNORE INTO solyarka (device, ts, masofa, yaxshi, jami, received_ts) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (device, ts, masofa if masofa > 0 else None, yaxshi, jami, hozir),
            )
            conn.commit()
        # Deploy logida ko'rinsin (DATA qatorlari kabi): masofa va undan hisoblangan litr
        litr_matn = "-"
        if masofa > 0:
            litr_matn = "%.1f" % solyarka_litr(masofa, solyarka_olcham(conn, device), qadam=None)[1]
        print("[SOLYARKA] saved ({}): masofa={} sm litr={} yaxshi={}/{} ts={}".format(
            device, masofa if masofa > 0 else "yo'q", litr_matn, yaxshi, jami, ts))
    except Exception as e:
        print("[SOLYARKA] parse/save error:", e, "line:", line)


def solyarka_sozlama_saqla(conn, device, line):
    """CFG|sensor_sm|litr_sm|sigim[|yotiq|diametr_sm|uzunlik_sm] - qurilmadagi bochka o'lchamlari."""
    try:
        parts = line.split("|")
        sensor, lpcm, sigim = float(parts[1]), float(parts[2]), float(parts[3])
        if not (30 <= sensor <= 450 and 1 <= lpcm <= 500 and 10 <= sigim <= 100000):
            raise ValueError("chegaradan tashqari")
        shakl, diametr, uzunlik = None, None, None
        if len(parts) >= 7 and parts[4] == "yotiq":
            shakl, diametr, uzunlik = "yotiq", float(parts[5]), float(parts[6])
            if not (30 <= diametr <= 450 and 30 <= uzunlik <= 2000):
                raise ValueError("yotiq o'lcham chegaradan tashqari")
        with db_lock:
            conn.execute(
                "INSERT INTO solyarka_sozlama (device, sensor_sm, litr_sm, sigim, ts, shakl, diametr_sm, uzunlik_sm) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(device) DO UPDATE SET sensor_sm=excluded.sensor_sm, litr_sm=excluded.litr_sm, "
                "sigim=excluded.sigim, ts=excluded.ts, shakl=excluded.shakl, "
                "diametr_sm=excluded.diametr_sm, uzunlik_sm=excluded.uzunlik_sm",
                (device, sensor, lpcm, sigim, int(time.time()), shakl, diametr, uzunlik))
            conn.commit()
    except Exception as e:
        print("[SOLYARKA] CFG xato:", e, "line:", line)


def solyarka_olcham(conn, device):
    """(sensor_sm, litr_sm, sigim, manba, shakl, diametr_sm, uzunlik_sm[, eni_sm]).
    Oval bochkada diametr_sm = balandligi, eni_sm = kesim eni."""
    with db_lock:
        r = conn.execute("SELECT sensor_sm, litr_sm, sigim, shakl, diametr_sm, uzunlik_sm "
                         "FROM solyarka_sozlama WHERE device = ?", (device,)).fetchone()
    if r:
        v = SOLYARKA_OVAL.get(device)
        if v and r[3] == "yotiq" and (r[0], r[4], r[5]) in v["eski"]:
            return (v["sensor_sm"], r[1], v["sigim"], "server", "yotiq",
                    v["balandlik_sm"], v["uzunlik_sm"], v["eni_sm"])
        return r[0], r[1], r[2], "qurilma", r[3] or "tik", r[4], r[5]
    return SOLYARKA_SENSOR_SM, SOLYARKA_LITR_SM, SOLYARKA_SIGIM, "railway", "tik", None, None


def _median(qiymatlar):
    s = sorted(qiymatlar)
    n = len(s)
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2


def yotiq_hajm_l(D, L, h, eni=None):
    """Yotiq silindr: D kesim balandligi (diametr), L uzunlik, h suyuqlik balandligi (sm) -> litr.
    Oval kesim = eniga eni/D marta cho'zilgan doira, hajm ham shuncha marta o'zgaradi."""
    r = D / 2.0
    if h <= 0:
        return 0.0
    h = min(h, D)
    seg = r * r * math.acos((r - h) / r) - (r - h) * math.sqrt(max(0.0, 2 * r * h - h * h))
    return seg * L / 1000.0 * ((eni / D) if eni else 1.0)


def solyarka_litr(masofa, olcham=None, qadam=SOLYARKA_QADAM_L):
    """Masofadan (sm) sath va litr. Tik bochkada 1 sm sath doim bir xil hajm;
    yotiq bochkada (shakl="yotiq") hajm yotiq silindr formulasi bilan hisoblanadi.
    qadam=None bo'lsa litr yaxlitlanmaydi (kirim/chiqim hodisalarini topish uchun)."""
    o = olcham or (SOLYARKA_SENSOR_SM, SOLYARKA_LITR_SM, SOLYARKA_SIGIM)
    sensor, lpcm, sigim = o[:3]
    if len(o) >= 7 and o[4] == "yotiq" and o[5] and o[6]:
        eni = o[7] if len(o) >= 8 else None
        if eni:
            masofa = max(masofa, SOLYARKA_OLIK_ZONA_SM)
        sath = max(0.0, min(sensor - masofa, o[5]))
        litr = yotiq_hajm_l(o[5], o[6], sath, eni)
    else:
        sath = max(0.0, min(sensor - masofa, sigim / lpcm))
        litr = sath * lpcm
    if qadam:
        litr = int(round(litr / qadam) * qadam)
    return sath, litr


def solyarka_json(conn, device, soat=24, hozir=None):
    hozir = int(time.time()) if hozir is None else hozir
    with db_lock:
        oxirgi = conn.execute(
            "SELECT ts, received_ts, masofa, yaxshi, jami FROM solyarka WHERE device = ? "
            "ORDER BY ts DESC LIMIT 1", (device,)).fetchone()
        rows = conn.execute(
            "SELECT ts, masofa FROM solyarka WHERE device = ? AND ts >= ? AND masofa IS NOT NULL "
            "ORDER BY ts", (device, hozir - soat * 3600)).fetchall()
    olcham = solyarka_olcham(conn, device)
    natija = {
        "qurilma": device, "sigim": olcham[2], "sensor_sm": olcham[0],
        "litr_sm": olcham[1], "olcham_manba": olcham[3], "shakl": olcham[4], "litr": None, "foiz": None, "sath_sm": None,
        "masofa_sm": None, "oxirgi_vaqt": None, "daqiqa_oldin": None,
        "aloqa": False, "datchik_ok": False, "tarix": [],
    }
    if not oxirgi:
        return natija
    natija["oxirgi_vaqt"] = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(oxirgi[1] + UZ_OFFSET))
    natija["daqiqa_oldin"] = max(0, (hozir - oxirgi[1]) // 60)
    natija["aloqa"] = hozir - oxirgi[1] < SOLYARKA_JIM_S
    natija["datchik_ok"] = oxirgi[2] is not None
    # Ko'rsatiladigan qiymat: oxirgi o'lchov atrofidagi 5 daqiqa medianasi.
    # Bitta-ikkita noto'g'ri daqiqa (devordan aks-sado) natijani o'zgartirmaydi.
    oyna = [m for t, m in rows if t > oxirgi[0] - SOLYARKA_OYNA_S]
    if oyna:
        masofa = _median(oyna)
        sath, litr = solyarka_litr(masofa, olcham)
        natija.update(masofa_sm=round(masofa, 1), sath_sm=round(sath, 1), litr=litr,
                      foiz=round(litr / olcham[2] * 100) if olcham[2] else None)
    # Grafik: 10 daqiqalik bo'laklar medianasi
    bolak = {}
    for t, m in rows:
        bolak.setdefault(t // 600 * 600, []).append(m)
    natija["tarix"] = [
        {"vaqt": time.strftime("%Y-%m-%d %H:%M", time.gmtime(k + UZ_OFFSET)),
         "litr": solyarka_litr(_median(v), olcham)[1]}
        for k, v in sorted(bolak.items())
    ]
    return natija


SOLYARKA_BOLAK_S = 300       # hodisalar uchun o'lchovlar 5 daqiqalik medianaga yig'iladi
SOLYARKA_HODISA_MIN_L = 1.0  # shundan kichik o'zgarish kirim/chiqim hisoblanmaydi
# Datchik qadami 0,1 sm (4-7 litr): bundan kichik chiqim ro'yxatda ko'rsatilmaydi, lekin jamida qoladi
SOLYARKA_ROYXAT_MIN_L = 10.0
SOLYARKA_ORALIQ_S = 1800     # bundan uzun o'lchovsiz oraliq - o'zgarish vaqti noaniq


def _median3(qiymatlar):
    """Siljuvchi 3 ta medianasi: bitta bo'laklik tebranish (shovqin) hodisa bo'lib qolmasin."""
    n = len(qiymatlar)
    if n < 3:
        return list(qiymatlar)
    return [qiymatlar[0]] + [_median(qiymatlar[i - 1:i + 2]) for i in range(1, n - 1)] + [qiymatlar[-1]]


# Quyilmasa bochkada solyarka ko'paymaydi. Shuning uchun kirim - faqat katta va saqlanib qolgan
# ko'tarilish; qolgan hamma ko'tarilishlar (to'lqin, harorat, datchik) tebranish deb tekislanadi.
SOLYARKA_KIRIM_MIN_L = 100.0
SOLYARKA_KIRIM_MIN_SM = 3.0   # yotiq bochka o'rtasida 1 sm ~67 L: litr chegarasining o'zi yetmaydi
SOLYARKA_KIRIM_OYNA_S = 3600  # ko'tarilish shu vaqt ichida o'lchanadi va keyin ham shuncha vaqt tekshiriladi
SOLYARKA_BOSHGA_YAQIN_L = 150.0  # shundan kam qolgan bo'lsa, keyingi "0 litr" - rostdan bo'sh bochka


def _kamayuvchi(qiymatlar):
    """Ketma-ketlikka eng yaqin o'smaydigan chiziq (PAVA): pasayib qaytgan tebranish o'rtachalanadi."""
    bloklar = []
    for v in qiymatlar:
        bloklar.append((v, 1))
        while len(bloklar) > 1 and bloklar[-2][0] < bloklar[-1][0]:
            v2, n2 = bloklar.pop()
            v1, n1 = bloklar.pop()
            bloklar.append(((v1 * n1 + v2 * n2) / (n1 + n2), n1 + n2))
    return [v for v, n in bloklar for _ in range(n)]


def solyarka_kirimlar(seriya):
    """seriya = [(ts, litr, sath_sm)]. Quyishlar: [(a, b)] - a quyishdan oldingi, b undan keyingi indeks."""
    n = len(seriya)
    out = []
    i = 0
    while i < n - 1:
        # keyingi o'lchov uzilishdan keyin kelgan bo'lsa ham u oynaga kiradi
        j = i + 1
        while j + 1 < n and seriya[j + 1][0] - seriya[i][0] <= SOLYARKA_KIRIM_OYNA_S:
            j += 1
        b = max(range(i + 1, j + 1), key=lambda k: seriya[k][1])
        if (seriya[b][1] - seriya[i][1] < SOLYARKA_KIRIM_MIN_L
                or seriya[b][2] - seriya[i][2] < SOLYARKA_KIRIM_MIN_SM):
            i += 1
            continue
        eng_past = min(seriya[k][1] for k in range(i, b))
        a = max(k for k in range(i, b) if seriya[k][1] <= eng_past + 5)
        keyin = [s[1] for s in seriya[b:] if s[0] - seriya[b][0] <= SOLYARKA_KIRIM_OYNA_S]
        oldin = [s[1] for s in seriya[:a + 1] if seriya[a][0] - s[0] <= SOLYARKA_KIRIM_OYNA_S]
        if _median(keyin) - _median(oldin) < SOLYARKA_KIRIM_MIN_L * 0.8:
            i += 1              # ko'tarilish saqlanib qolmadi yoki faqat pasayishning qaytishi
            continue
        if out and seriya[a][0] - seriya[out[-1][1]][0] <= 2 * SOLYARKA_BOLAK_S:
            out[-1] = (out[-1][0], b)       # bitta quyishning davomi
        else:
            out.append((a, b))
        i = b
    return out


def solyarka_voqealar_hisobla(seriya, min_l=SOLYARKA_HODISA_MIN_L, oraliq_s=SOLYARKA_ORALIQ_S):
    """seriya = [(ts, litr, sath_sm)] vaqt bo'yicha tartiblangan.
    Qaytaradi [{tur, t0, t1, l0, l1, litr, oraliq, davom}]. Quyishlar orasida daraja faqat pasayadi,
    shuning uchun boshlang'ich qoldiq + kirim - chiqim = oxirgi qoldiq."""
    n = len(seriya)
    if n < 2:
        return []
    ts = [s[0] for s in seriya]
    kirimlar = solyarka_kirimlar(seriya)
    daraja = [None] * n
    bosh = 0
    qismlar = []
    for a, b in kirimlar + [(n - 1, n)]:
        qismlar.append((bosh, a))
        daraja[bosh:a + 1] = _kamayuvchi([s[1] for s in seriya[bosh:a + 1]])
        bosh = b

    def hodisa(tur, a, b, oraliq):
        return {"tur": tur, "t0": ts[a], "t1": ts[b], "l0": daraja[a], "l1": daraja[b],
                "litr": abs(daraja[b] - daraja[a]), "oraliq": oraliq, "davom": b >= n - 2}

    out = [hodisa("kirim", a, b, any(ts[k + 1] - ts[k] > oraliq_s for k in range(a, b))) for a, b in kirimlar]
    for x, y in qismlar:
        faol = None             # [a, b, oraliq]
        for k in range(x, y):
            if daraja[k] - daraja[k + 1] <= 0:
                continue
            uzilish = ts[k + 1] - ts[k] > oraliq_s
            if faol and not uzilish and not faol[2] and ts[k] - ts[faol[1]] <= SOLYARKA_BOLAK_S:
                faol[1] = k + 1
                continue
            if faol:
                out.append(hodisa("chiqim", *faol))
            faol = [k, k + 1, uzilish]
        if faol:
            out.append(hodisa("chiqim", *faol))
    return sorted((v for v in out if v["litr"] >= min_l), key=lambda v: (v["t0"], v["t1"]))


def solyarka_seriya(rows, olcham):
    """[(ts, masofa)] dan 5 daqiqalik [(ts, litr, sath_sm)]. Tubdan uzoq o'qish (0 litr) odatda datchik
    xatosi (yoqilganda, uzilishda) - tashlanadi; bochka rostdan bo'shagan bo'lsa - saqlanadi."""
    bolak = {}
    for t, m in rows:
        bolak.setdefault(t // SOLYARKA_BOLAK_S * SOLYARKA_BOLAK_S, []).append(m)
    bosh_sm = olcham[0] + SOLYARKA_BOSH_ZAXIRA_SM if len(olcham) >= 8 else 0
    out = []
    nollar = []                 # hali qaror qilinmagan ketma-ket "0 litr" lar

    def rostdan_bosh(keyingi, keyingi_t=None):
        uzoq = len(nollar) * SOLYARKA_BOLAK_S >= SOLYARKA_ORALIQ_S
        if not out:             # oyna bo'sh bochkadan boshlangan; uzilishdan oldingisi - datchik hali o'rnatilmagan
            return uzoq and keyingi_t is not None and keyingi_t - nollar[-1][0] <= SOLYARKA_ORALIQ_S
        oldingi = out[-1][1]
        if oldingi <= SOLYARKA_BOSHGA_YAQIN_L:
            return True
        # Datchik xatosidan keyin daraja o'z joyiga qaytadi, bo'shagan bochka esa to'ldiriladi
        if keyingi is None:
            return uzoq and oldingi <= SOLYARKA_BOSHGA_YAQIN_L * 4
        return uzoq and keyingi - oldingi >= SOLYARKA_KIRIM_MIN_L

    for k in sorted(bolak):
        m = _median(bolak[k])
        sath, l = solyarka_litr(m, olcham, qadam=None)
        if l <= 0.5 and m > bosh_sm:
            nollar.append((k, l, sath))
            continue
        if nollar and rostdan_bosh(l, k):
            out += nollar
        nollar = []
        out.append((k, l, sath))
    if nollar and rostdan_bosh(None):
        out += nollar
    tekis_l = _median3([s[1] for s in out])
    tekis_sm = _median3([s[2] for s in out])
    return [(s[0], l, sm) for s, l, sm in zip(out, tekis_l, tekis_sm)]


def solyarka_voqealar_json(conn, device, kun=7, min_l=SOLYARKA_HODISA_MIN_L, hozir=None):
    hozir = int(time.time()) if hozir is None else hozir
    with db_lock:
        rows = conn.execute(
            "SELECT ts, masofa FROM solyarka WHERE device = ? AND ts >= ? AND masofa IS NOT NULL "
            "ORDER BY ts", (device, hozir - kun * 86400)).fetchall()
    voqealar = solyarka_voqealar_hisobla(solyarka_seriya(rows, solyarka_olcham(conn, device)), min_l)

    def vaqt(ts):
        return time.strftime("%Y-%m-%d %H:%M", time.gmtime(ts + UZ_OFFSET))

    royxat = [{"tur": v["tur"], "boshlanish": vaqt(v["t0"]), "tugash": vaqt(v["t1"]),
               "litr": round(v["litr"], 1), "oldin": round(v["l0"]), "keyin": round(v["l1"]),
               "oraliq": v["oraliq"], "davom": v["davom"]} for v in voqealar
              if v["tur"] == "kirim" or v["litr"] >= SOLYARKA_ROYXAT_MIN_L]
    royxat.reverse()          # yangisi birinchi
    return {
        "qurilma": device, "kun": kun, "min_l": min_l, "voqealar": royxat,
        "jami_chiqim": round(sum(v["litr"] for v in voqealar if v["tur"] == "chiqim"), 1),
        "jami_kirim": round(sum(v["litr"] for v in voqealar if v["tur"] == "kirim"), 1),
    }


def local_midnight_utc_ts(date_str):
    """'YYYY-MM-DD' (mahalliy sana) ni o'sha kunning mahalliy 00:00'i uchun Unix (UTC) vaqtiga aylantiradi."""
    dt = time.strptime(date_str, "%Y-%m-%d")
    return calendar.timegm(dt) - UZ_OFFSET


def local_str_to_utc_ts(value):
    """Mahalliy sana yoki sana+vaqt satrini Unix (UTC) vaqtiga aylantiradi.
    Qabul qilinadigan formatlar: 'YYYY-MM-DD', 'YYYY-MM-DD HH:MM', 'YYYY-MM-DD HH:MM:SS'."""
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            dt = time.strptime(value, fmt)
            return calendar.timegm(dt) - UZ_OFFSET
        except ValueError:
            continue
    raise ValueError("noto'g'ri sana/vaqt format: " + value)


def motosoat_at(conn, device, target_utc_ts):
    """Berilgan zavod uchun berilgan vaqtdagi motosoat qiymati.

    Odatda - shu vaqtdan oldingi eng yaqin o'lchov. Lekin vaqt aloqa uzilgan
    oraliqqa tushsa (yaqin o'lchov yo'q), oldingi o'lchovni olish noto'g'ri:
    2026-10-31 zavod2 5 kun aloqasiz qolgan edi - 31.10 00:00 uchun 26.10 dagi
    o'lchov olinib, besh kunlik ish (84 soat) bitta kunga yozilgan. Shuning
    uchun oraliq ichida qurilma keyin yuborgan ON/OFF/BOOT voqealari ham
    hisobga olinadi (ular aniq vaqt va motosoat olib keladi) va qiymat eng
    yaqin ikki nuqta orasida chiziqli hisoblanadi. ON va OFF orasida motosoat
    tekis o'sadi, OFF va ON orasida o'zgarmaydi - ikkala holda ham aniq."""
    with db_lock:
        oldin = conn.execute(
            "SELECT received_ts, motosoat FROM readings WHERE device = ? AND received_ts <= ? "
            "ORDER BY received_ts DESC LIMIT 1", (device, target_utc_ts)).fetchone()
        if oldin and target_utc_ts - oldin[0] <= MOTOSOAT_YAQIN_S:
            return oldin[1]
        keyin = conn.execute(
            "SELECT received_ts, motosoat FROM readings WHERE device = ? AND received_ts >= ? "
            "ORDER BY received_ts ASC LIMIT 1", (device, target_utc_ts)).fetchone()
        # Uzilish oralig'i ichidagi voqealar (qurilma keyin yuborgan)
        pastki = oldin[0] if oldin else 0
        yuqori = keyin[0] if keyin else 2 ** 62
        v_oldin = conn.execute(
            "SELECT event_ts, motosoat FROM cycle_events WHERE device = ? AND event_ts > ? AND event_ts <= ? "
            "ORDER BY event_ts DESC LIMIT 1", (device, pastki, target_utc_ts)).fetchone()
        v_keyin = conn.execute(
            "SELECT event_ts, motosoat FROM cycle_events WHERE device = ? AND event_ts >= ? AND event_ts < ? "
            "ORDER BY event_ts ASC LIMIT 1", (device, target_utc_ts, yuqori)).fetchone()
    a = v_oldin or oldin
    b = v_keyin or keyin
    if a and b:
        if b[0] <= a[0] or b[1] < a[1]:
            return a[1]
        return a[1] + (b[1] - a[1]) * (target_utc_ts - a[0]) / (b[0] - a[0])
    if a:
        return a[1]
    return b[1] if b else 0.0


MOTOSOAT_YAQIN_S = 120      # o'lchov shundan yaqin bo'lsa - oraliq emas, o'sha olinadi


def compute_hours_range(conn, device, from_ts, to_ts):
    start_motosoat = motosoat_at(conn, device, from_ts)
    end_motosoat = motosoat_at(conn, device, to_ts)
    # Oraliq uzunligidan ko'p ishlash mumkin emas - qandaydir ma'lumot xatosi
    # (masalan eski proshivka, soat sakrashi) bo'lsa ham hisobot buzilmasin.
    return min(max(0.0, end_motosoat - start_motosoat), max(0.0, (to_ts - from_ts) / 3600.0))


def compute_hours_today(conn, device):
    now_utc = time.time()
    today_local = time.strftime("%Y-%m-%d", time.gmtime(now_utc + UZ_OFFSET))
    return compute_hours_range(conn, device, local_midnight_utc_ts(today_local), now_utc)


def compute_hours_month(conn, device):
    now_utc = time.time()
    month_start_local = time.strftime("%Y-%m-01", time.gmtime(now_utc + UZ_OFFSET))
    return compute_hours_range(conn, device, local_midnight_utc_ts(month_start_local), now_utc)


def soat_matn(soat):
    """Kasr soatni odam o'qiydigan ko'rinishga aylantiradi.

    17.83 -> "17.83 soat (17:50)". Kasr son hisob-kitobga qulay, lekin
    "17.83 soat" necha daqiqa ekanini ko'z bilan chamalash qiyin.
    """
    try:
        s = float(soat)
    except (TypeError, ValueError):
        return "-- soat"
    butun = int(s)
    daqiqa = int(round((s - butun) * 60))
    if daqiqa == 60:                 # yaxlitlash "17:60" bo'lib qolmasin
        butun += 1
        daqiqa = 0
    return "{:.2f} soat ({}:{:02d})".format(s, butun, daqiqa)


def parse_time_param(value, default):
    """Qiymat Unix vaqt yoki mahalliy sana/vaqt satri ('YYYY-MM-DD HH:MM') bo'lishi mumkin."""
    if value is None:
        return default
    try:
        return float(value)
    except ValueError:
        return local_str_to_utc_ts(value.replace("T", " "))


EVENTS_TABLE_STYLE = """
        body{font-family:Arial,sans-serif;background:#1c2530;color:#ecf0f1;padding:24px}
        h2{color:#f1c40f}
        a.download{display:inline-block;margin-bottom:16px;color:#fff;background:#2ecc71;
            padding:8px 14px;border-radius:4px;text-decoration:none;font-weight:bold}
        table{border-collapse:collapse;width:100%;background:#2c3e50}
        th,td{border:1px solid #445;padding:8px 12px;text-align:left}
        th{background:#34495e}
        tr:nth-child(even){background:#25303d}
        .jami{background:#2c3e50;border-left:5px solid #f1c40f;padding:12px 18px;
            margin:0 0 16px 0;font-size:18px;border-radius:4px;display:inline-block}
        .jami b{color:#f1c40f;font-size:22px}
        label.chk{display:inline-block;margin:0 18px 16px 0;cursor:pointer;
            background:#2c3e50;padding:9px 14px;border-radius:4px}
        label.chk input{margin-right:6px;transform:scale(1.2)}
        .izoh{color:#8aa0b3;font-size:12px;margin-left:10px}
        tr.boot td{color:#8aa0b3;font-style:italic}
"""


class Handler(BaseHTTPRequestHandler):
    def _send_json(self, obj, cors=False):
        body = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        if cors:
            self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_error(self, code, message):
        body = str(message).encode()
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)
        conn = self.server.db_conn
        device = params.get("zavod", [DEFAULT_DEVICE])[0]

        if parsed.path == "/today_hours":
            hours = compute_hours_today(conn, device)
            self._send_json({"zavod": device, "hours_today": round(hours, 3)})

        elif parsed.path == "/month_hours":
            hours = compute_hours_month(conn, device)
            self._send_json({"zavod": device, "hours_month": round(hours, 3)})

        elif parsed.path == "/hours":
            try:
                now_utc = time.time()
                from_ts = parse_time_param(params.get("from", [None])[0], now_utc - 86400)
                to_ts = parse_time_param(params.get("to", [None])[0], now_utc)
                hours = compute_hours_range(conn, device, from_ts, to_ts)
                self._send_json({"zavod": device, "from": from_ts, "to": to_ts, "hours": round(hours, 3)})
            except Exception as e:
                self._send_error(400, e)

        elif parsed.path == "/events":
            limit = int(params.get("limit", ["200"])[0])
            with db_lock:
                rows = conn.execute(
                    "SELECT event_time_local, event_type, motosoat, event_ts, received_at FROM cycle_events "
                    "WHERE device = ? ORDER BY event_ts DESC LIMIT ?",
                    (device, limit),
                ).fetchall()
            self._send_json({
                "zavod": device,
                "events": [voqea_json(r) for r in rows],
            })

        elif parsed.path == "/events.csv":
            # from/to berilmasa - butun tarix (eski xatti-harakat saqlanadi)
            try:
                from_ts = parse_time_param(params.get("from", [None])[0], 0)
                to_ts = parse_time_param(params.get("to", [None])[0], time.time())
            except Exception as e:
                self._send_error(400, e)
                return
            # boot=0 -> BOOT qatorlari chiqarilmaydi. Brauzerdagi kalochka
            # shu parametrni qo'shadi, shunda Excel ekranda ko'rinayotgan
            # ro'yxat bilan bir xil bo'ladi.
            boot_kerak = params.get("boot", ["1"])[0] != "0"
            shart = "" if boot_kerak else " AND event_type != 'BOOT'"
            with db_lock:
                rows = conn.execute(
                    "SELECT event_time_local, event_type, motosoat FROM cycle_events "
                    "WHERE device = ? AND event_ts BETWEEN ? AND ?" + shart +
                    " ORDER BY event_ts ASC",
                    (device, from_ts, to_ts),
                ).fetchall()
            lines = ["Vaqt;Holat;Motosoat"]
            for r in rows:
                lines.append("{};{};{}".format(r[0], r[1], str(r[2]).replace(".", ",")))
            body = b"\xef\xbb\xbf" + ("\n".join(lines)).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/csv; charset=utf-8")
            self.send_header("Content-Disposition", 'attachment; filename="{}_voqealar.csv"'.format(device))
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        elif parsed.path == "/readings.csv":
            try:
                now_utc = time.time()
                from_ts = parse_time_param(params.get("from", [None])[0], now_utc - 3600)
                to_ts = parse_time_param(params.get("to", [None])[0], now_utc)
            except Exception as e:
                self._send_error(400, e)
                return

            with db_lock:
                rows = conn.execute(
                    "SELECT received_ts, status, volt, amp, watt, motosoat, energy, freq, pf FROM readings "
                    "WHERE device = ? AND received_ts BETWEEN ? AND ? ORDER BY received_ts ASC",
                    (device, from_ts, to_ts),
                ).fetchall()
            lines = ["Vaqt;Status;Volt;Amper;Watt;Motosoat;Energiya;Chastota;CosPhi"]
            for r in rows:
                vaqt = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(r[0] + UZ_OFFSET)) if r[0] else ""
                lines.append(";".join([vaqt] + [str(v).replace(".", ",") for v in r[1:]]))
            body = b"\xef\xbb\xbf" + ("\n".join(lines)).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/csv; charset=utf-8")
            self.send_header("Content-Disposition", 'attachment; filename="{}_malumotlar.csv"'.format(device))
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        elif parsed.path == "/events.html":
            try:
                from_ts = parse_time_param(params.get("from", [None])[0], 0)
                to_ts = parse_time_param(params.get("to", [None])[0], time.time())
            except Exception as e:
                self._send_error(400, e)
                return
            with db_lock:
                rows = conn.execute(
                    "SELECT event_time_local, event_type, motosoat FROM cycle_events "
                    "WHERE device = ? AND event_ts BETWEEN ? AND ? "
                    "ORDER BY event_ts DESC LIMIT 1000",
                    (device, from_ts, to_ts),
                ).fetchall()
            # Ro'yxatning o'zi "jami qancha ishladi" degan savolga javob
            # bermaydi - odam ON/OFF larni qo'lda qo'shib chiqishi kerak
            # bo'lardi. Shuning uchun jami vaqt shu yerda hisoblanadi.
            #
            # DIQQAT: bu chaqiruv db_lock ICHIDA bo'lmasligi SHART -
            # compute_hours_range() ichida qulf qaytadan olinadi.
            jami_soat = compute_hours_range(conn, device, from_ts, to_ts)
            # BOOT qatorlari alohida belgilanadi - foydalanuvchi ularni
            # kalochka bilan yashira oladi. BOOT drobilkaning ishi emas,
            # qurilmaning qayta yoqilgani, shuning uchun ro'yxatni chalg'itadi.
            table_rows = "".join(
                "<tr class='{}'><td>{}</td><td>{}</td><td>{:.4f}</td></tr>".format(
                    "boot" if r[1] == "BOOT" else "ish", r[0], r[1], r[2])
                for r in rows
            )
            boot_soni = sum(1 for r in rows if r[1] == "BOOT")
            # Dashboard "BOOT siz" ochsa (&boot=0), sahifa DARROV shu holatda
            # ochilishi kerak - foydalanuvchi qayta bosib o'tirmasin.
            boot_kerak = params.get("boot", ["1"])[0] != "0"
            # Yuklab olish havolasi HAM shu davrga tegishli bo'lishi kerak,
            # aks holda jadvalda bir davr, Excel'da butun tarix chiqadi.
            span = ""
            if params.get("from") or params.get("to"):
                span = "&from={}&to={}".format(
                    quote(params.get("from", [""])[0]), quote(params.get("to", [""])[0]))
                sarlavha = ("{} - {} oralig&#39;idagi voqealar "
                            "(<span id='soni'>{}</span> ta)").format(
                    params.get("from", ["boshidan"])[0],
                    params.get("to", ["hozirgacha"])[0], len(rows))
            else:
                sarlavha = ("ON/OFF voqealari "
                            "(oxirgi <span id='soni'>{}</span> ta)").format(len(rows))
            html = (
                "<!doctype html><html><head><meta charset='utf-8'>"
                "<title>{device} - voqealar</title><style>{style}</style></head><body>"
                "<h2>{device} - {sarlavha}</h2>"
                "<div class='jami'>Jami ishlagan vaqt: <b>{jami}</b></div><br>"
                "<label class='chk'>"
                "<input type='checkbox' id='bootChk' {boot_belgi} onchange='bootToggle()'>"
                " BOOT ({boot_soni} ta) ko&#39;rsatilsin"
                "<span class='izoh'>BOOT - qurilma qayta yoqilgani, drobilkaning ishi emas</span>"
                "</label>"
                "<a class='download' id='yuk' href='/events.csv?zavod={device}{span}'>"
                "Excel (CSV) yuklab olish</a>"
                "<table><tr><th>Vaqt</th><th>Holat</th><th>Motosoat</th></tr>{rows}</table>"
                "<script>"
                "var JAMI={jami_qator},BOOTLAR={boot_soni},"
                "ASOS=\"/events.csv?zavod={device}{span}\";"
                "function bootToggle(){{"
                "var ko=document.getElementById('bootChk').checked;"
                "var q=document.querySelectorAll('tr.boot');"
                "for(var i=0;i<q.length;i++){{q[i].style.display=ko?'':'none';}}"
                "var s=document.getElementById('soni');"
                "if(s){{s.textContent=ko?JAMI:JAMI-BOOTLAR;}}"
                "document.getElementById('yuk').href=ASOS+(ko?'':'&boot=0');"
                "}}"
                "bootToggle();"          # sahifa ochilishida holat qo'llaniladi
                "</script>"
                "</body></html>"
            ).format(device=device, style=EVENTS_TABLE_STYLE, rows=table_rows,
                     sarlavha=sarlavha, span=span, jami=soat_matn(jami_soat),
                     boot_soni=boot_soni, jami_qator=len(rows),
                     boot_belgi="checked" if boot_kerak else "")
            body = html.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        elif parsed.path == "/export.db":
            # Faqat ko'chirish uchun. EXPORT_TOKEN o'rnatilmagan bo'lsa
            # endpoint umuman yo'qdek javob beradi.
            token = os.environ.get("EXPORT_TOKEN", "")
            if not token or not hmac.compare_digest(params.get("token", [""])[0], token):
                self._send_error(404, "not found")
                return
            fd, nusxa = tempfile.mkstemp(suffix=".db")
            os.close(fd)
            try:
                # backup() yozilayotgan baza'dan ham butun, izchil nusxa oladi
                dst = sqlite3.connect(nusxa)
                with db_lock:
                    # Ochiq (commit qilinmagan) tranzaksiya bo'lsa backup
                    # cheksiz kutib qoladi - get_conn() dagi 0 qatorli
                    # UPDATE ham shunday tranzaksiya ochib qoldiradi.
                    if conn.in_transaction:
                        conn.commit()
                    conn.backup(dst)
                dst.close()
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(os.path.getsize(nusxa)))
                self.end_headers()
                with open(nusxa, "rb") as f:
                    shutil.copyfileobj(f, self.wfile, 1024 * 1024)
            finally:
                os.remove(nusxa)

        elif parsed.path == "/latest":
            # Dashboard faqat oxirgi o'lchovni ko'rish uchun butun soatlik
            # /readings.csv ni yuklab olardi. Bu bitta qatorni qaytaradi.
            with db_lock:
                r = conn.execute(
                    "SELECT received_ts, status, volt, amp, watt, motosoat, energy, freq, pf FROM readings "
                    "WHERE device = ? ORDER BY received_ts DESC LIMIT 1",
                    (device,),
                ).fetchone()
            if not r:
                self._send_error(404, "olchov yoq")
                return
            self._send_json({
                "zavod": device,
                "received_ts": r[0],
                "vaqt": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(r[0] + UZ_OFFSET)) if r[0] else "",
                "status": r[1], "volt": r[2], "amp": r[3], "watt": r[4],
                "motosoat": r[5], "energy": r[6], "freq": r[7], "pf": r[8],
            })

        elif parsed.path == "/timeline":
            # Daqiqalik holat bo'laklari (hisobot rasmi bilan aynan bir xil hisob).
            # ?zavod=... (berilmasa - hammasi), ?sana=YYYY-MM-DD (berilmasa - bugun),
            # ?tur=smena - sana 08:00 dan keyingi kun 08:00 gacha.
            try:
                sana = params.get("sana", [None])[0] or time.strftime(
                    "%Y-%m-%d", time.gmtime(time.time() + UZ_OFFSET))
                tur = "smena" if params.get("tur", [""])[0] == "smena" else "kun"
                if "zavod" in params:
                    self._send_json(timeline_json(conn, params["zavod"][0], sana, tur))
                else:
                    self._send_json({"zavodlar": [timeline_json(conn, z, sana, tur)
                                                  for z in HISOBOT_ZAVODLAR]})
            except Exception as e:
                self._send_error(400, e)

        elif parsed.path == "/hisobot.png":
            # Hisobot rasmini ko'rish (kanalga yuborishdan oldin tekshirish uchun).
            # ?sana=YYYY-MM-DD, berilmasa - kecha. ?tur=smena - sana 08:00 dan
            # keyingi kun 08:00 gacha bo'lgan smena hisoboti.
            try:
                sana = params.get("sana", [None])[0] or kechagi_sana()
                if params.get("tur", [""])[0] == "smena":
                    png = smena_hisoboti(conn, sana)[0]
                else:
                    png = kunlik_hisobot(conn, sana)[0]
            except Exception as e:
                self._send_error(400, e)
                return
            self.send_response(200)
            self.send_header("Content-Type", "image/png")
            self.send_header("Content-Length", str(len(png)))
            self.end_headers()
            self.wfile.write(png)

        elif parsed.path == "/solyarka":
            # Saytning Solyarka sahifasi brauzerdan to'g'ridan so'raydi (CORS).
            try:
                soat = min(168, max(1, int(params.get("soat", ["24"])[0])))
            except ValueError:
                soat = 24
            qurilma = params.get("qurilma", ["solyarka1"])[0]
            self._send_json(solyarka_json(conn, qurilma, soat), cors=True)

        elif parsed.path == "/solyarka/voqealar":
            # Kirim (bochka to'ldirilgan) va chiqim (solyarka olingan) hodisalari, vaqti bilan.
            try:
                kun = min(30, max(1, int(params.get("kun", ["7"])[0])))
            except ValueError:
                kun = 7
            qurilma = params.get("qurilma", ["solyarka1"])[0]
            self._send_json(solyarka_voqealar_json(conn, qurilma, kun), cors=True)

        elif parsed.path == "/holat":
            zavodlar = jimlik_holati(conn)
            for h in zavodlar:
                br = _oxirgi_broker.get(h["zavod"])
                h["broker"] = br[0] if br else None
            self._send_json({
                "chegara_daqiqa": SILENCE_LIMIT_S // 60,
                "zavodlar": zavodlar,
            })

        elif parsed.path == "/nazorat":
            # Nazorat jamlanmasi. ?soat=12 (1-72) - oxirgi necha soat.
            try:
                soat = min(72, max(1, int(params.get("soat", ["12"])[0])))
                self._send_json(nazorat_json(conn, soat))
            except Exception as e:
                self._send_error(400, e)

        elif parsed.path == "/hisobot_yubor":
            # Ushlangan hisobotni ko'rib, tugma bilan kanalga yuborish. GET
            # hech narsa yubormaydi (havolani oldindan ochadigan dasturlar
            # tasodifan yuborib qo'ymasin) - faqat POST yuboradi.
            if not self._token_togri(params):
                self._send_error(404, "not found")
                return
            kalit = params.get("kalit", [""])[0]
            sana = kalit[6:] if kalit.startswith("smena:") else kalit
            tur = "&tur=smena" if kalit.startswith("smena:") else ""
            body = ("<!doctype html><meta charset=utf-8><meta name=viewport content='width=device-width'>"
                    "<h3>{k} hisobot</h3><img src='/hisobot.png?sana={s}{t}' style='max-width:100%'>"
                    "<form method=post><input type=hidden name=kalit value='{k}'>"
                    "<input type=hidden name=token value='{tok}'>"
                    "<p><button style='font-size:20px;padding:10px 20px'>Kanalga yuborish</button></form>").format(
                        k=quote(kalit, safe=":-"), s=quote(sana), t=tur, tok=quote(params["token"][0]))
            self._send_html(body)

        else:
            self._send_error(404, "not found")

    def _token_togri(self, params):
        return bool(NAZORAT_TOKEN) and hmac.compare_digest(params.get("token", [""])[0], NAZORAT_TOKEN)

    def _send_html(self, body):
        body = body.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        parsed = urlparse(self.path)
        uzunlik = min(int(self.headers.get("Content-Length") or 0), 64 * 1024)
        params = parse_qs(self.rfile.read(uzunlik).decode("utf-8", "ignore"))
        conn = self.server.db_conn
        if not self._token_togri(params):
            self._send_error(404, "not found")
            return
        if parsed.path == "/hisobot_yubor":
            kalit = params.get("kalit", [""])[0]
            try:
                ok = hisobotni_kanalga_yubor(conn, kalit)
            except Exception as e:
                self._send_error(400, e)
                return
            self._send_html("<!doctype html><meta charset=utf-8><h3>{} - {}</h3>".format(
                kalit, "kanalga yuborildi" if ok else "YUBORILMADI (jurnalni ko'ring)"))
        elif parsed.path == "/nazorat/xulosa":
            # Claude tahlili natijasi - shaxsiy chatga.
            matn = params.get("matn", [""])[0].strip()
            if not matn:
                self._send_error(400, "matn bo'sh")
                return
            ok = telegram_yubor("🤖 Claude nazorati" + chr(10) + matn[:3900], TELEGRAM_CHAT_ID)
            self._send_json({"yuborildi": ok})
        else:
            self._send_error(404, "not found")

    def log_message(self, format, *args):
        pass  # standart konsolni shovqindan tozalash


# --- Telegram toshqiniga qarshi chegara va jurnal ---
# Xato tufayli (masalan aloqa tiklanganda eski voqealar oqimi) kanalga
# o'nlab xabar ketib qolmasin: bir soatda chegaradan oshgani to'xtatiladi
# va shaxsiy chatga BITTA ogohlantirish boradi. Har bir xabar (yuborilgan,
# xato bergan yoki to'xtatilgan) telegram_jurnal jadvaliga yoziladi.
TG_SOATLIK_CHEGARA = {
    "kanal": int(os.environ.get("KANAL_SOATLIK_CHEGARA", "12")),
    "ogoh": int(os.environ.get("OGOH_SOATLIK_CHEGARA", "30")),
}
_tg_lock = threading.Lock()
_tg_yuborilgan = {"kanal": [], "ogoh": []}     # oxirgi soatda yuborilganlar vaqti
_tg_toxtatilgan = {}                           # tur -> oxirgi "to'xtatildi" ogohlantirishi
_jurnal_conn = None                            # main() da o'rnatiladi


def _tg_tur(chat_id):
    return "kanal" if TELEGRAM_CHANNEL_ID and str(chat_id) == str(TELEGRAM_CHANNEL_ID) else "ogoh"


def _jurnal(tur, matn, natija):
    if _jurnal_conn is None:
        return
    try:
        with db_lock:
            _jurnal_conn.execute("INSERT INTO telegram_jurnal (ts, tur, matn, natija) VALUES (?, ?, ?, ?)",
                                 (int(time.time()), tur, matn[:1500], natija))
            _jurnal_conn.commit()
    except Exception as e:
        print("[JURNAL] yozilmadi:", e)


def _tg_ruxsat(tur, matn):
    """Chegaradan oshmagan bo'lsa True. Oshgan bo'lsa xabar jurnalga
    "chegara" bo'lib yoziladi va soatiga bir marta shaxsiy chatga aytiladi."""
    hozir = time.time()
    with _tg_lock:
        oxirgi = [t for t in _tg_yuborilgan[tur] if hozir - t < 3600]
        _tg_yuborilgan[tur] = oxirgi
        if len(oxirgi) < TG_SOATLIK_CHEGARA[tur]:
            oxirgi.append(hozir)
            return True
        aytish = hozir - _tg_toxtatilgan.get(tur, 0) >= 3600
        if aytish:
            _tg_toxtatilgan[tur] = hozir
    print("[TOSHQIN] {} chegarasi ({}/soat) - xabar to'xtatildi: {}".format(
        tur, TG_SOATLIK_CHEGARA[tur], matn.replace(chr(10), " | ")[:200]))
    _jurnal(tur, matn, "chegara")
    if aytish:
        ogoh = "⛔ {} 1 soatda {} tadan ko'p xabar - qolganlari 1 soat to'xtatildi.{}Birinchisi: {}".format(
            "Kanalga" if tur == "kanal" else "Shaxsiy chatga", TG_SOATLIK_CHEGARA[tur], chr(10), matn[:300])
        _jurnal("ogoh", ogoh, "ok" if _tg_jonat(ogoh, TELEGRAM_CHAT_ID) else "xato")
    return False


def _tg_jonat(matn, chat_id):
    if not (TELEGRAM_TOKEN and chat_id):
        return False
    try:
        url = "https://api.telegram.org/bot{}/sendMessage".format(TELEGRAM_TOKEN)
        data = urlencode({"chat_id": chat_id, "text": matn}).encode("utf-8")
        with urllib.request.urlopen(url, data=data, timeout=15) as r:
            r.read()
        return True
    except Exception as e:
        print("[OGOH] Telegramga yuborilmadi:", e)
        return False


def telegram_yubor(matn, chat_id=None):
    """Xabar Telegramga yuboriladi. Sozlanmagan bo'lsa xizmat baribir ishlaydi -
    xabar faqat jurnalga tushadi, shunda sozlashdan oldin sinab ko'rish mumkin."""
    chat_id = chat_id or TELEGRAM_CHAT_ID
    tur = _tg_tur(chat_id)
    print("[OGOH]" if tur == "ogoh" else "[KANAL]", matn.replace(chr(10), " | "))
    if not (TELEGRAM_TOKEN and chat_id):
        return False
    if not _tg_ruxsat(tur, matn):
        return False
    ok = _tg_jonat(matn, chat_id)
    _jurnal(tur, matn, "ok" if ok else "xato")
    return ok


# --- Voqea yo'qolsa ham kanalga xabar ketishi (o'lchovdan) ---
# 2026-10-31: zavod3 13:17 da aloqasiz paytda yondi; ON voqeasi QoS 0 bilan
# yarim uzilgan ulanishga yuborilib yo'qoldi va kanalga hech narsa chiqmadi,
# vaholanki jonli o'lchovlarda OFF->ON aniq ko'rindi. Endi o'lchovdagi holat
# o'tishi kuzatiladi: VOQEA_KUTISH_S ichida mos voqea kelmasa, xabar
# o'lchov asosida yuboriladi. Bir zavod/turdagi xabar KANAL_TAKROR_S ichida
# faqat bir marta chiqadi - voqea keyin kechikib kelsa ham.
VOQEA_KUTISH_S = 120
KANAL_TAKROR_S = 600
_qoriq_lock = threading.Lock()
_oxirgi_olchov = {}        # zavod -> (status, ts, motosoat)
_kutilayotgan = []         # [zavod, tur, taxminiy_ts, muddat]
_kanalga_chiqqan = []      # [(zavod, tur, ts)] - oxirgi kunlar
_tiklanishlar = []         # [zavod, jimlik_boshi, tiklangan_ts, tekshirish_vaqti]

# --- Aloqa tiklanganda kanaldagi holatni to'g'rilash ---
# Aloqa uzilgan paytdagi ON/OFF lar 2 soatdan eski bo'lsa kanalga chiqmaydi
# (KANAL_ESKI_CHEGARA_S) - kanalda zavod "o'chdi" bo'lib qolib, aslida
# yoniq bo'lishi mumkin. Aloqa tiklangandan TIKLANISH_KUTISH_S keyin (datchik
# navbatidagi voqealar va o'lchovdan xabar shu orada chiqib bo'ladi) hozirgi
# holat kanalga oxirgi chiqqan holat bilan solishtiriladi; farq qilsa kanalga
# "aloqa tiklandi, hozir: ..." xabari ketadi. Bir xil bo'lsa - xabar yo'q.
TIKLANISH_KUTISH_S = 180


def kanaldagi_oxirgi_holat(conn, device):
    """Kanalga muvaffaqiyatli chiqqan oxirgi holat ('ON'/'OFF') yoki None.
    Jurnaldan olinadi - qayta ishga tushishda ham yo'qolmaydi."""
    nom = zavod_nomi(device)
    with db_lock:
        rows = conn.execute(
            "SELECT matn FROM telegram_jurnal WHERE tur = 'kanal' AND natija = 'ok' "
            "AND (matn LIKE ? OR matn LIKE ?) ORDER BY ts DESC, id DESC LIMIT 1",
            ("%" + nom + " —%", "%" + nom + " bilan aloqa tiklandi%")).fetchall()
    if not rows:
        return None
    matn = rows[0][0]
    if "— YONDI" in matn or "Hozir: 🟢" in matn:
        return "ON"
    if "— O'CHDI" in matn or "Hozir: 🔴" in matn:
        return "OFF"
    return None


def tiklanishni_tekshir(conn, device, jim_boshi, tiklangan, hozir):
    with db_lock:
        r = conn.execute("SELECT status FROM readings WHERE device = ? ORDER BY received_ts DESC LIMIT 1",
                         (device,)).fetchone()
    joriy = r[0] if r else None
    oldingi = kanaldagi_oxirgi_holat(conn, device)
    if joriy not in ("ON", "OFF") or oldingi is None or joriy == oldingi:
        print("[KANAL] {} aloqa tiklandi: hozir {}, kanalda {} - xabar kerak emas".format(device, joriy, oldingi))
        return

    def vaqt(ts):
        return time.strftime("%H:%M" if time.gmtime(ts + UZ_OFFSET)[:3] == time.gmtime(hozir + UZ_OFFSET)[:3]
                             else "%d.%m %H:%M", time.gmtime(ts + UZ_OFFSET))

    qatorlar = ["🔄 {} bilan aloqa tiklandi".format(zavod_nomi(device)),
                "Aloqa yo'q edi: {} – {}".format(vaqt(jim_boshi), vaqt(tiklangan)),
                "Hozir: " + ("🟢 YONIQ" if joriy == "ON" else "🔴 O'CHIQ")]
    try:
        qatorlar.append("Bugun ishlagan: " + hisobot.soat_daqiqa(compute_hours_today(conn, device)))
    except Exception as e:
        print("[KANAL] bugungi soat hisoblanmadi:", e)
    print("[KANAL] {} aloqa tiklandi: kanalda {}, hozir {} - xabar yuborildi".format(device, oldingi, joriy))
    kanalga_yubor(chr(10).join(qatorlar))


def _xuddi_shu_otish(device, tur, ts, x, royxat):
    """x vaqtdagi shu turdagi xabar ts dagisi bilan BIR o'tishmi: yaqin va
    orasida qarama-qarshi xabar yo'q. 2026-11-01 zavod1: 13:56 O'CHDI, 13:56
    YONDI, 13:58 O'CHDI - oddiy 10 daqiqalik oyna 13:58 dagisini takror deb
    tashlab yuborgan, kanalda ketma-ket ikki YONDI qolgan."""
    if abs(x - ts) > KANAL_TAKROR_S:
        return False
    a, b = min(x, ts), max(x, ts)
    return not any(d == device and t != tur and a < y < b for d, t, y in royxat)


def _chiqqanmi(device, tur, ts):
    return any(d == device and t == tur and _xuddi_shu_otish(device, tur, ts, x, _kanalga_chiqqan)
               for d, t, x in _kanalga_chiqqan)


def boot_oldidagi_offni_tuzat(conn, device, boot_ts):
    """OFF BOOT dan oldin kelib qolgan bo'lsa (navbat tartibi) - vaqtini shu yerda tuzatadi."""
    with db_lock:
        off = conn.execute(
            "SELECT id, event_ts, motosoat FROM cycle_events WHERE device = ? AND event_type = 'OFF' "
            "AND event_ts BETWEEN ? AND ?",
            (device, boot_ts - ELEKTR_BOOT_YAQIN_S, boot_ts + ELEKTR_BOOT_YAQIN_S)).fetchone()
    if not off:
        return
    yangi = elektr_uzilish_vaqti(conn, device, off[1], off[2])
    if yangi is None:
        return
    with db_lock:
        conn.execute("UPDATE cycle_events SET event_ts = ?, event_time_local = ? WHERE id = ?",
                     (yangi, time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(yangi + UZ_OFFSET)), off[0]))
        conn.commit()
    print("[EVENT] {} elektr uzilishi (BOOT dan keyin): OFF -> {}".format(
        device, time.strftime("%H:%M:%S", time.gmtime(yangi + UZ_OFFSET))))


def kanalga_holat_yubor(conn, device, tur, event_ts, hozir, qoshimcha=""):
    """ON/OFF xabarini kanalga BIR MARTA yuboradi (voqea yoki o'lchov - qaysi
    biri birinchi kelsa). KANAL_ESKI_CHEGARA_S dan eski voqea yuborilmaydi."""
    if hozir - event_ts > KANAL_ESKI_CHEGARA_S:
        print("[KANAL] {} {} ({}) - {} daqiqa eski, kanalga yuborilmadi".format(
            device, tur, time.strftime("%Y-%m-%d %H:%M", time.gmtime(event_ts + UZ_OFFSET)),
            int((hozir - event_ts) // 60)))
        return
    with _qoriq_lock:
        _kutilayotgan[:] = [k for k in _kutilayotgan
                            if not (k[0] == device and k[1] == tur
                                    and _xuddi_shu_otish(device, tur, event_ts, k[2], _kanalga_chiqqan))]
        if _chiqqanmi(device, tur, event_ts):
            return
        _kanalga_chiqqan.append((device, tur, event_ts))
        chegara = hozir - 3 * 86400
        _kanalga_chiqqan[:] = [c for c in _kanalga_chiqqan if c[2] > chegara]
    matn = holat_xabari(conn, device, tur, event_ts, hozir)
    kanalga_yubor(matn + chr(10) + qoshimcha if qoshimcha else matn)


def holat_otishini_kuzat(conn, device, status, motosoat, hozir):
    """Har DATA'da chaqiriladi: OFF<->ON o'tishi bo'lsa kutish ro'yxatiga qo'yadi.
    Aloqa uzilgan oraliqda o'tish bo'lsa vaqt motosoatdan taxmin qilinadi:
    yonganda - hozir minus shu oraliqda ishlagan vaqt, o'chganda - oraliq boshi
    plyus ishlagan vaqt."""
    if status not in ("ON", "OFF"):
        return
    oldin = _oxirgi_olchov.get(device)
    if oldin is None:
        with db_lock:
            r = conn.execute(
                "SELECT status, received_ts, motosoat FROM readings WHERE device = ? AND received_ts < ? "
                "ORDER BY received_ts DESC LIMIT 1", (device, hozir)).fetchone()
        oldin = tuple(r) if r else None
    _oxirgi_olchov[device] = (status, hozir, motosoat)
    if oldin and oldin[1] and hozir - oldin[1] > SILENCE_LIMIT_S:
        with _qoriq_lock:
            _tiklanishlar.append([device, oldin[1], hozir, hozir + TIKLANISH_KUTISH_S])
    if not oldin or oldin[0] == status or oldin[0] not in ("ON", "OFF"):
        return
    o_status, o_ts, o_mot = oldin
    ishlagan_s = max(0.0, (motosoat - (o_mot or motosoat)) * 3600)
    if hozir - o_ts > 60:                      # orada o'lchov kelmagan
        if status == "ON":
            taxmin = hozir - ishlagan_s
        else:
            taxmin = o_ts + ishlagan_s
        taxmin = int(min(max(taxmin, o_ts), hozir))
    else:
        taxmin = hozir
    with _qoriq_lock:
        _kutilayotgan.append([device, status, taxmin, hozir + VOQEA_KUTISH_S])


def voqea_qoriqchisi(conn):
    """Fon oqimi: muddati o'tgan, mos voqeasi kelmagan o'tishlar uchun
    kanalga o'lchov asosida xabar yuboradi."""
    while True:
        time.sleep(15)
        try:
            hozir = int(time.time())
            with _qoriq_lock:
                tayyor = [k for k in _kutilayotgan if k[3] <= hozir]
                _kutilayotgan[:] = [k for k in _kutilayotgan if k[3] > hozir]
            for device, tur, taxmin, _ in tayyor:
                with db_lock:
                    yaqin = [(device, t, x) for x, t in conn.execute(
                        "SELECT event_ts, event_type FROM cycle_events WHERE device = ? "
                        "AND event_type IN ('ON', 'OFF') AND event_ts BETWEEN ? AND ?",
                        (device, taxmin - KANAL_TAKROR_S, taxmin + KANAL_TAKROR_S)).fetchall()]
                if any(t == tur and _xuddi_shu_otish(device, tur, taxmin, x, yaqin) for _, t, x in yaqin):
                    continue
                print("[KANAL] {} {} voqeasi kelmadi - o'lchov bo'yicha yuborildi ({})".format(
                    device, tur, time.strftime("%H:%M:%S", time.gmtime(taxmin + UZ_OFFSET))))
                kanalga_holat_yubor(conn, device, tur, taxmin, hozir)
            with _qoriq_lock:
                tiklangan = [k for k in _tiklanishlar if k[3] <= hozir]
                _tiklanishlar[:] = [k for k in _tiklanishlar if k[3] > hozir]
            for device, jim_boshi, tiklanish, _ in tiklangan:
                tiklanishni_tekshir(conn, device, jim_boshi, tiklanish, hozir)
        except Exception as e:
            print("[KANAL] qoriqchida xato:", e)


def kanalga_yubor(matn):
    """Kanalga ALOHIDA oqimda yuboradi: Telegram sekin javob bersa ham MQTT
    xabarlarini qabul qilish va bazaga yozish to'xtab qolmasin."""
    if not TELEGRAM_CHANNEL_ID:
        return
    threading.Thread(target=telegram_yubor, args=(matn, TELEGRAM_CHANNEL_ID), daemon=True).start()


def zavod_nomi(device):
    """zavod2 -> Zavod 2"""
    if device.startswith("zavod") and device[5:].isdigit():
        return "Zavod " + device[5:]
    return device


def holat_xabari(conn, device, event_type, event_ts, hozir):
    belgi, soz = ("🟢", "YONDI") if event_type == "ON" else ("🔴", "O'CHDI")
    vaqt = time.gmtime(event_ts + UZ_OFFSET)
    bugun = time.gmtime(hozir + UZ_OFFSET)
    if vaqt[:3] == bugun[:3]:
        soat = time.strftime("%H:%M", vaqt)
    else:
        soat = time.strftime("%d.%m %H:%M", vaqt)
    qatorlar = ["{} {} — {}".format(belgi, zavod_nomi(device), soz), "🕐 " + soat]
    try:
        # Voqea paytidagi holat: kechikib kelgan xabarda yuborish paytidagi
        # soat ko'rsatilardi (2026-11-03 zavod3: 09:49 O'CHDI, 10:41 da
        # kelgan - 8:36 o'rniga 9:06 yozilgan).
        kun = time.strftime("%Y-%m-%d", vaqt)
        ishlagan = compute_hours_range(conn, device, local_midnight_utc_ts(kun), event_ts)
        qatorlar.append(("Bugun ishlagan: " if vaqt[:3] == bugun[:3] else "O'sha kuni ishlagan: ")
                        + hisobot.soat_daqiqa(ishlagan))
    except Exception as e:
        print("[KANAL] bugungi soat hisoblanmadi:", e)
    if hozir - event_ts > KECHIKKAN_VOQEA_S:
        qatorlar.append("⏳ kechikib keldi (aloqa uzilgan edi)")
    return chr(10).join(qatorlar)


def voqea_json(r):
    """cycle_events qatori (event_time_local, event_type, motosoat, event_ts,
    received_at) -> JSON. received_at - SQLite datetime('now'), ya'ni UTC.
    Qurilma aloqa yo'q paytda voqeani saqlab, keyin yuborsa, kechikish shu
    ikki vaqt farqidan ko'rinadi (Telegram'dagi "⏳" bilan bir xil qoida)."""
    d = {"vaqt": r[0], "holat": r[1], "motosoat": r[2]}
    try:
        qabul_ts = calendar.timegm(time.strptime(r[4], "%Y-%m-%d %H:%M:%S"))
        kech = max(0, qabul_ts - int(r[3]))
        d["qabul_qilingan"] = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(qabul_ts + UZ_OFFSET))
        d["kechikish_daqiqa"] = kech // 60
        d["kechikkan"] = kech > KECHIKKAN_VOQEA_S
    except Exception:
        d["qabul_qilingan"] = None
        d["kechikish_daqiqa"] = None
        d["kechikkan"] = None
    return d


HOLAT_NOMI = {1: "ishladi", 0: "toxtagan", hisobot.ALOQA_YOQ: "aloqa_yoq"}


def timeline_json(conn, device, sana, tur="kun"):
    """Bir zavodning 24 soatlik holati: bir xil (holat, manba) daqiqalar
    bo'laklarga yig'iladi. Bugungi kunning kelajak qismi qaytarilmaydi."""
    boshi = local_midnight_utc_ts(sana) + (SMENA_BOSHI_SOAT * 3600 if tur == "smena" else 0)
    st = hisobot.kun_statistikasi(conn, db_lock, device, boshi,
                                  lambda d, a, b: compute_hours_range(conn, d, a, b))

    def vaqt(daq):
        return time.strftime("%Y-%m-%d %H:%M", time.gmtime(boshi + daq * 60 + UZ_OFFSET))

    bolaklar = []
    holat, manba = st["holat"], st["manba"]
    i = 0
    while i < 1440:
        j = i
        while j < 1440 and holat[j] == holat[i] and manba[j] == manba[i]:
            j += 1
        if holat[i] in HOLAT_NOMI:
            bolaklar.append({"boshi": vaqt(i), "oxiri": vaqt(j),
                             "holat": HOLAT_NOMI[holat[i]], "manba": manba[i]})
        i = j
    return {
        "zavod": device,
        "tur": tur,
        "boshi": vaqt(0),
        "oxiri": vaqt(1440),
        "ishlagan": hisobot.soat_daqiqa(st["soat"]),
        "ishlagan_soat": round(st["soat"], 3),
        # aloqa uzilib tiklanmagan bo'lsa - oxirgi o'lchov vaqti; ishlagan soat to'liq emas
        "aloqa_yoq_dan": (time.strftime("%Y-%m-%d %H:%M", time.gmtime(st["aloqasiz_ts"] + UZ_OFFSET))
                          if st["aloqasiz_ts"] else None),
        "bolaklar": bolaklar,
        "belgilar": [{"vaqt": vaqt(m), "tur": "yondi" if t == "ON" else "ochdi"}
                     for m, t in st["belgilar"]],
    }


def kechagi_sana(hozir=None):
    hozir = time.time() if hozir is None else hozir
    return time.strftime("%Y-%m-%d", time.gmtime(hozir + UZ_OFFSET - 86400))


def kunlik_hisobot(conn, sana):
    """sana - 'YYYY-MM-DD' (mahalliy). (png, izoh) qaytaradi."""
    kun_boshi = local_midnight_utc_ts(sana)
    statlar = [
        hisobot.kun_statistikasi(conn, db_lock, z, kun_boshi,
                                 lambda d, a, b: compute_hours_range(conn, d, a, b))
        for z in HISOBOT_ZAVODLAR
    ]
    t = time.strptime(sana, "%Y-%m-%d")
    qisqa = time.strftime("%d.%m.%Y", t)
    return (hisobot.rasm_chizish(statlar, qisqa + ", " + HAFTA_KUNLARI[t.tm_wday]),
            hisobot.izoh_matni(statlar, qisqa), statlar)


def smena_hisoboti(conn, sana):
    """sana - smena boshlangan kun ('YYYY-MM-DD'): sana 08:00 -> keyingi kun 08:00."""
    boshi = local_midnight_utc_ts(sana) + SMENA_BOSHI_SOAT * 3600
    statlar = [
        hisobot.kun_statistikasi(conn, db_lock, z, boshi,
                                 lambda d, a, b: compute_hours_range(conn, d, a, b))
        for z in HISOBOT_ZAVODLAR
    ]
    t1 = time.gmtime(boshi + UZ_OFFSET)
    t2 = time.gmtime(boshi + 86400 + UZ_OFFSET)
    oraliq = "{} {:02d}:00 – {} {:02d}:00".format(
        time.strftime("%d.%m", t1), SMENA_BOSHI_SOAT, time.strftime("%d.%m.%Y", t2), SMENA_BOSHI_SOAT)
    return (hisobot.rasm_chizish(statlar, oraliq, sarlavha="smena hisoboti",
                                 boshlanish_daq=SMENA_BOSHI_SOAT * 60),
            hisobot.izoh_matni(statlar, oraliq), statlar)


def telegram_rasm(png, izoh, chat_id):
    """sendPhoto - multipart/form-data, faqat standart kutubxona bilan."""
    if not (TELEGRAM_TOKEN and chat_id):
        return False
    tur = _tg_tur(chat_id)
    yozuv = "[rasm] " + (izoh or "hisobot")
    if not _tg_ruxsat(tur, yozuv):
        return False
    ok = _tg_rasm_jonat(png, izoh, chat_id)
    _jurnal(tur, yozuv, "ok" if ok else "xato")
    return ok


def _tg_rasm_jonat(png, izoh, chat_id):
    chegara = "----mixtron" + str(int(time.time() * 1000))
    qismlar = []
    maydonlar = [("chat_id", str(chat_id))]
    if izoh:
        maydonlar.append(("caption", izoh))
    for nom, qiymat in maydonlar:
        qismlar.append(('--{}\r\nContent-Disposition: form-data; name="{}"\r\n\r\n{}\r\n'
                        .format(chegara, nom, qiymat)).encode("utf-8"))
    qismlar.append(('--{}\r\nContent-Disposition: form-data; name="photo"; filename="hisobot.png"\r\n'
                    'Content-Type: image/png\r\n\r\n'.format(chegara)).encode("utf-8") + png + b"\r\n")
    qismlar.append("--{}--\r\n".format(chegara).encode("utf-8"))
    req = urllib.request.Request(
        "https://api.telegram.org/bot{}/sendPhoto".format(TELEGRAM_TOKEN),
        data=b"".join(qismlar),
        headers={"Content-Type": "multipart/form-data; boundary=" + chegara})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            r.read()
        return True
    except Exception as e:
        print("[HISOBOT] Telegramga yuborilmadi:", e)
        return False


# (nom, yuborish vaqti, shu soatdan keyin o'tkazib yuboriladi, baza kaliti, yasovchi)
# Kalit: kunlik - "YYYY-MM-DD" (avvalgi yozuvlar bilan mos), smena - "smena:YYYY-MM-DD".
def _hisobot_turlari():
    return (
        ("kunlik", HISOBOT_VAQTI, 6, lambda sana: sana, kunlik_hisobot),
        ("smena", SMENA_VAQTI, 12, lambda sana: "smena:" + sana, smena_hisoboti),
    )


# --- Shubhali hisobotni kanalga chiqarmaslik ---
# 2026-10-31: zavod2 uchun "84 soat ishladi" hisobot kanalga chiqib ketdi.
# Hisobotdagi soat motosoatdan, chiziq esa daqiqalik holatdan hisoblanadi -
# ikkalasi bir-biriga mos kelishi kerak. 18.10-31.10 ma'lumotida oddiy
# kunlarda farq 0-17 daqiqa; xato kunlarda (zavod1 float32 davri, zavod2
# 31.10, zavod3 21.10) 66-124 daqiqa. Shubhali hisobot shaxsiy chatga
# ketadi va tasdiqlanmaguncha kanalga chiqmaydi.
SHUBHA_FARQ_DAQ = int(os.environ.get("SHUBHA_FARQ_DAQ", "45"))
NAZORAT_TOKEN = os.environ.get("NAZORAT_TOKEN", "")


def hisobot_shubhalari(statlar):
    sabablar = []
    for s in statlar:
        nom = zavod_nomi(s["zavod"])
        soat = s["soat"]
        if soat < 0 or soat > 24.01:
            sabablar.append("{}: {} ishladi - 24 soatdan ko'p".format(nom, hisobot.soat_daqiqa(soat)))
            continue
        chiziq = sum(1 for h in s["holat"] if h == 1)
        farq = soat * 60 - chiziq
        if abs(farq) > SHUBHA_FARQ_DAQ:
            sabablar.append("{}: raqamda {}, chiziqda {} ({:+d} daq)".format(
                nom, hisobot.soat_daqiqa(soat), hisobot.soat_daqiqa(chiziq / 60), int(round(farq))))
    return sabablar


def _yuborish_havolasi(kalit):
    domen = os.environ.get("RAILWAY_PUBLIC_DOMAIN", "")
    if not (domen and NAZORAT_TOKEN):
        return ""
    return "https://{}/hisobot_yubor?{}".format(domen, urlencode({"kalit": kalit, "token": NAZORAT_TOKEN}))


def hisobotni_ushla(conn, kalit, nom, png, sabablar):
    """Hisobot kanal o'rniga shaxsiy chatga sabablar bilan yuboriladi."""
    izoh = chr(10).join(["⚠ Shubhali {} hisobot ({}) - KANALGA YUBORILMADI".format(nom, kalit)]
                        + sabablar)
    havola = _yuborish_havolasi(kalit)
    if havola:
        izoh += chr(10) + "Tekshirib, baribir kanalga yuborish: " + havola
    print("[HISOBOT] ushlab qolindi:", kalit, "|", " | ".join(sabablar))
    if telegram_rasm(png, izoh[:1024], TELEGRAM_CHAT_ID):
        with db_lock:
            conn.execute("INSERT OR REPLACE INTO hisobot_ushlangan VALUES (?, ?, ?)",
                         (kalit, int(time.time()), " | ".join(sabablar)))
            conn.commit()


def hisobotni_kanalga_yubor(conn, kalit):
    """Ushlangan (yoki istalgan) hisobotni qo'lda kanalga yuborish. kalit -
    'YYYY-MM-DD' (kunlik) yoki 'smena:YYYY-MM-DD'."""
    if kalit.startswith("smena:"):
        png = smena_hisoboti(conn, kalit[6:])[0]
    else:
        png = kunlik_hisobot(conn, kalit)[0]
    if not telegram_rasm(png, "⏳ kechikib keldi (tekshiruvdan keyin)", TELEGRAM_CHANNEL_ID):
        return False
    with db_lock:
        conn.execute("INSERT OR REPLACE INTO hisobot_yuborilgan VALUES (?, ?)", (kalit, int(time.time())))
        conn.execute("DELETE FROM hisobot_ushlangan WHERE kalit = ?", (kalit,))
        conn.commit()
    print("[HISOBOT] qo'lda kanalga yuborildi:", kalit)
    return True


def nazorat_json(conn, soat=12):
    """mixtron-nazorat servisi va Claude tahlili uchun bitta jamlanma:
    har zavod bo'yicha o'lchovlar sifati, voqealar, broker, Telegram jurnali,
    hisobotlar holati. soat - oxirgi necha soat."""
    hozir = int(time.time())
    dan = hozir - soat * 3600

    def mahalliy(ts):
        return time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(ts + UZ_OFFSET)) if ts else None

    jim = {h["zavod"]: h for h in jimlik_holati(conn, hozir)}
    zavodlar = []
    for z in HISOBOT_ZAVODLAR:
        with db_lock:
            rows = conn.execute(
                "SELECT received_ts, status, watt, motosoat FROM readings "
                "WHERE device = ? AND received_ts >= ? ORDER BY received_ts", (z, dan)).fetchall()
            ev = conn.execute(
                "SELECT event_time_local, event_type, motosoat, event_ts, received_at FROM cycle_events "
                "WHERE device = ? AND (event_ts >= ? OR received_at >= datetime(?, 'unixepoch')) "
                "ORDER BY event_ts", (z, dan, dan)).fetchall()
        orqaga, sakrash, boshliq = [], [], []
        for (t1, _, _, m1), (t2, _, _, m2) in zip(rows, rows[1:]):
            dt = (t2 - t1) / 3600
            dm = (m2 or 0) - (m1 or 0)
            if dm < -0.001:
                orqaga.append({"vaqt": mahalliy(t2), "oldin": m1, "keyin": m2})
            elif dm > dt * 1.05 + 0.02:
                sakrash.append({"vaqt": mahalliy(t2), "oraliq_daq": round(dt * 60, 1), "motosoat_osdi_soat": round(dm, 3)})
            if t2 - t1 > 300:
                boshliq.append({"dan": mahalliy(t1), "gacha": mahalliy(t2), "daq": int((t2 - t1) // 60)})
        # oyna boshi va oxiridagi uzilish ham bo'shliq (2026-11-03 zavod3:
        # 09:06-10:40 oyna boshida bo'lgani uchun ro'yxatga tushmagan)
        if not rows:
            boshliq.append({"dan": mahalliy(dan), "gacha": mahalliy(hozir), "daq": (hozir - dan) // 60})
        else:
            if rows[0][0] - dan > 300:
                boshliq.insert(0, {"dan": mahalliy(dan), "gacha": mahalliy(rows[0][0]),
                                   "daq": int((rows[0][0] - dan) // 60)})
            if hozir - rows[-1][0] > 300:
                boshliq.append({"dan": mahalliy(rows[-1][0]), "gacha": mahalliy(hozir),
                                "daq": int((hozir - rows[-1][0]) // 60)})
        on_w = sorted(r[2] for r in rows if r[1] == "ON" and r[2] is not None)
        off_w = [r[2] for r in rows if r[1] == "OFF" and r[2] is not None]
        voqealar = []
        for r in ev:
            d = voqea_json(r)
            try:
                farq = calendar.timegm(time.strptime(r[4], "%Y-%m-%d %H:%M:%S")) - int(r[3])
                d["qabul_minus_voqea_s"] = farq     # manfiy - qurilma soati oldinda
            except Exception:
                pass
            voqealar.append(d)
        br = _oxirgi_broker.get(z)
        zavodlar.append({
            "zavod": z,
            "oxirgi_olchov": jim.get(z, {}).get("oxirgi"),
            "jim_daqiqa": jim.get(z, {}).get("jim_daqiqa"),
            "broker": br[0] if br else None,
            "broker_dan": mahalliy(br[1]) if br else None,
            "olchovlar_soni": len(rows),
            "on_soni": len(on_w),
            "off_soni": len(off_w),
            "on_watt": {"min": on_w[0], "median": on_w[len(on_w) // 2], "max": on_w[-1]} if on_w else None,
            "off_watt_max": max(off_w) if off_w else None,
            "motosoat_boshi": rows[0][3] if rows else None,
            "motosoat_oxiri": rows[-1][3] if rows else None,
            "motosoat_orqaga": orqaga[:20],
            "motosoat_sakrash": sakrash[:20],
            "boshliqlar_5daq_dan": boshliq[:50],
            "voqealar": voqealar[-100:],
            "boot_soni": sum(1 for r in ev if r[1] == "BOOT"),
        })
    with db_lock:
        jurnal = conn.execute(
            "SELECT ts, tur, matn, natija FROM telegram_jurnal WHERE ts >= ? ORDER BY ts", (dan,)).fetchall()
        yuborilgan = conn.execute(
            "SELECT sana, yuborilgan_ts FROM hisobot_yuborilgan ORDER BY yuborilgan_ts DESC LIMIT 8").fetchall()
        ushlangan = conn.execute(
            "SELECT kalit, ts, sabab FROM hisobot_ushlangan ORDER BY ts DESC LIMIT 8").fetchall()
    return {
        "hozir": mahalliy(hozir),
        "oraliq_soat": soat,
        "mqtt": {b: {"ulangan": u, "dan": mahalliy(t)} for b, (u, t) in _mqtt_ulangan.items()},
        "zavodlar": zavodlar,
        "telegram": [{"vaqt": mahalliy(t), "tur": tu, "matn": m, "natija": n} for t, tu, m, n in jurnal[-300:]],
        "hisobotlar_yuborilgan": [{"kalit": k, "vaqt": mahalliy(t)} for k, t in yuborilgan],
        "hisobotlar_ushlangan": [{"kalit": k, "vaqt": mahalliy(t), "sabab": s} for k, t, s in ushlangan],
    }


def hisobot_kuzatuvchisi(conn):
    """Fon oqimi: har kuni kunlik (00:02) va smena (08:01) hisobotlarini
    kanalga BIR MARTADAN yuboradi. Ikkalasi ham kechagi sana bo'yicha: kunlik -
    kechagi 00:00-24:00, smena - kechagi 08:00 dan bugungi 08:00 gacha.
    Yuborilgani bazada belgilanadi - deploy yoki qayta ishga tushish takror
    yuborishga olib kelmaydi. Kechikib ishga tushsa ham kunlik 06:00 gacha,
    smena 12:00 gacha yuboriladi; undan keyin o'tkazib yuboriladi (eski
    hisobot kun o'rtasida chiqib qolmasin)."""
    print("[HISOBOT] yoqildi: kunlik {}, smena {} da; zavodlar: {}".format(
        HISOBOT_VAQTI, SMENA_VAQTI, ",".join(HISOBOT_ZAVODLAR)))
    oxirgi_urinish = {}
    while True:
        time.sleep(30)
        if not TELEGRAM_CHANNEL_ID:
            continue
        for nom, vaqt, chegara_soat, kalit_fn, yasovchi in _hisobot_turlari():
            try:
                hozir = time.time()
                mahalliy = time.gmtime(hozir + UZ_OFFSET)
                if not (time.strftime("%H:%M", mahalliy) >= vaqt and mahalliy.tm_hour < chegara_soat):
                    continue
                if hozir - oxirgi_urinish.get(nom, 0) < 300:   # xato bo'lsa 5 daqiqada qayta
                    continue
                sana = kechagi_sana(hozir)
                kalit = kalit_fn(sana)
                with db_lock:
                    bor = conn.execute("SELECT 1 FROM hisobot_yuborilgan WHERE sana = ?", (kalit,)).fetchone()
                    ushlangan = conn.execute("SELECT 1 FROM hisobot_ushlangan WHERE kalit = ?", (kalit,)).fetchone()
                if bor or ushlangan:
                    continue
                oxirgi_urinish[nom] = hozir
                png, _, statlar = yasovchi(conn, sana)
                sabablar = hisobot_shubhalari(statlar)
                if sabablar:
                    hisobotni_ushla(conn, kalit, nom, png, sabablar)
                    continue
                # rasm matnsiz yuboriladi - foydalanuvchi so'rovi (hamma narsa rasmda)
                if telegram_rasm(png, "", TELEGRAM_CHANNEL_ID):
                    with db_lock:
                        conn.execute("INSERT OR REPLACE INTO hisobot_yuborilgan VALUES (?, ?)", (kalit, int(hozir)))
                        conn.commit()
                    print("[HISOBOT] yuborildi:", kalit)
            except Exception as e:
                print("[HISOBOT] xato ({}):".format(nom), e)


def jimlik_holati(conn, hozir=None):
    """Har bir qurilma uchun: oxirgi ma'lumot qachon kelgan va jim qolganmi."""
    hozir = time.time() if hozir is None else hozir
    with db_lock:
        rows = conn.execute(
            "SELECT device, MAX(received_ts) FROM readings "
            "WHERE received_ts > ? GROUP BY device",
            (hozir - SILENCE_FORGET_S,),
        ).fetchall()
    natija = []
    for device, oxirgi in rows:
        if not oxirgi:
            continue
        jim_s = hozir - oxirgi
        natija.append({
            "zavod": device,
            "oxirgi": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(oxirgi + UZ_OFFSET)),
            "jim_daqiqa": int(jim_s // 60),
            "jim": jim_s >= SILENCE_LIMIT_S,
        })
    natija.sort(key=lambda x: x["zavod"])
    return natija


_jim_belgilangan = {}      # qurilma -> ogohlantirish yuborilganmi


def jimlik_kuzatuvchisi(conn):
    """Fon oqimi: jimlik boshlanganda va tugaganda BITTADAN xabar yuboradi.
    Holat o'zgarmasa qayta yubormaydi - aks holda har daqiqada bezovta qilardi."""
    print("[OGOH] jimlik nazorati yoqildi: chegara {} daqiqa, Telegram {}".format(
        SILENCE_LIMIT_S // 60,
        "sozlangan" if (TELEGRAM_TOKEN and TELEGRAM_CHAT_ID) else "SOZLANMAGAN"))
    while True:
        time.sleep(SILENCE_CHECK_S)
        try:
            for h in jimlik_holati(conn):
                zavod = h["zavod"]
                oldin = _jim_belgilangan.get(zavod, False)
                if h["jim"] and not oldin:
                    _jim_belgilangan[zavod] = True
                    telegram_yubor(
                        "⚠ {} - {} daqiqadan beri ma'lumot yo'q".format(
                            zavod, h["jim_daqiqa"])
                        + chr(10) + "Oxirgi ma'lumot: " + h["oxirgi"])
                elif (not h["jim"]) and oldin:
                    _jim_belgilangan[zavod] = False
                    telegram_yubor("✅ {} - aloqa tiklandi".format(zavod))
        except Exception as e:
            print("[OGOH] kuzatuvda xato:", e)


class DualStackServer(ThreadingHTTPServer):
    # Railway ichki tarmog'i (*.railway.internal) IPv6 orqali ishlaydi,
    # tashqi domen esa IPv4. "::" + V6ONLY=0 ikkalasini ham qabul qiladi.
    address_family = socket.AF_INET6

    def server_bind(self):
        self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        super().server_bind()


def run_http_server(conn):
    try:
        server = DualStackServer(("::", HTTP_PORT), Handler)
    except OSError:
        server = ThreadingHTTPServer(("0.0.0.0", HTTP_PORT), Handler)
    server.db_conn = conn
    print("[HTTP] /today_hours xizmati port", HTTP_PORT, "da ishga tushdi")
    server.serve_forever()


def bazani_urug_dan_olish():
    """Ko'chirish uchun: baza fayli hali yo'q bo'lsa va SEED_URL berilgan
    bo'lsa, eski servisning /export.db sidan bazani yuklab oladi.
    Baza allaqachon bor bo'lsa hech narsa qilmaydi - qayta ishga tushganda
    ustidan yozib yubormaydi."""
    seed_url = os.environ.get("SEED_URL", "")
    if not seed_url or os.path.exists(DB_PATH):
        return
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    qism = DB_PATH + ".part"
    url = seed_url + ("&" if "?" in seed_url else "?") + urlencode({"token": os.environ.get("SEED_TOKEN", "")})
    print("[SEED] baza yuklanmoqda...")
    with urllib.request.urlopen(url, timeout=600) as r, open(qism, "wb") as f:
        shutil.copyfileobj(r, f, 1024 * 1024)
    tekshir = sqlite3.connect(qism)
    natija = tekshir.execute("PRAGMA quick_check").fetchone()[0]
    soni = tekshir.execute("SELECT COUNT(*) FROM readings").fetchone()[0]
    tekshir.close()
    if natija != "ok":
        os.remove(qism)
        raise RuntimeError("[SEED] yuklangan baza buzuq: " + natija)
    os.replace(qism, DB_PATH)
    print("[SEED] tayyor: {} MB, readings = {}".format(os.path.getsize(DB_PATH) // 2**20, soni))


def main():
    global _jurnal_conn
    bazani_urug_dan_olish()
    conn = get_conn()
    _jurnal_conn = conn

    http_thread = threading.Thread(target=run_http_server, args=(conn,), daemon=True)
    http_thread.start()

    ogoh_thread = threading.Thread(target=jimlik_kuzatuvchisi, args=(conn,), daemon=True)
    ogoh_thread.start()

    threading.Thread(target=hisobot_kuzatuvchisi, args=(conn,), daemon=True).start()
    threading.Thread(target=voqea_qoriqchisi, args=(conn,), daemon=True).start()

    # Ikkinchi broker (o'zimizning mixtron-broker, ichki tarmoq). Qurilmalar
    # ulardan biriga yuboradi - avval o'zimiznikiga, u ishlamasa HiveMQ'ga -
    # shuning uchun logger ikkalasini birdan tinglaydi. Bir xabar ikki
    # brokerga tushmaydi, demak takroriy yozuv bo'lmaydi.
    broker2 = os.environ.get("MQTT_BROKER2", "")
    if broker2:
        threading.Thread(
            target=mqtt_tsikli,
            args=(conn, broker2, int(os.environ.get("MQTT_PORT2", "1883")),
                  os.environ.get("MQTT_TLS2", "0") == "1", "-2"),
            daemon=True,
        ).start()

    mqtt_tsikli(conn, MQTT_BROKER, MQTT_PORT, True, "")


def mqtt_tsikli(conn, broker, port, tls, qoshimcha):
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        # Ikki servis bir xil client_id bilan ulansa broker ularni navbatma-navbat
        # uzib turadi - ko'chirish paytida yangisiga boshqa id beriladi.
        client_id=os.environ.get("MQTT_CLIENT_ID", "railway-mixtron-logger") + qoshimcha,
        userdata={"conn": conn, "broker": broker},
    )
    client.username_pw_set(MQTT_USER, MQTT_PASSWORD)
    if tls:
        client.tls_set()
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    while True:
        try:
            client.connect(broker, port, 60)
            client.loop_forever()
        except Exception as e:
            print("[MQTT] connection error ({}):".format(broker), e)
            time.sleep(5)


if __name__ == "__main__":
    main()
