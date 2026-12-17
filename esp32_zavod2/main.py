"""
ZAVOD 2 - Drobilka runtime & energy monitor
ESP32 / MicroPython v1.28.0
PZEM-004T (UART2, TX=17, RX=16) -> moto-hours -> HiveMQ Cloud (MQTT/SSL)
"""

import ujson
import machine
import network
import time
import ssl
import gc
import os
import sys
import select
import socket
import struct
import binascii
from machine import UART, Pin, WDT

try:
    from umqtt.simple import MQTTClient
except ImportError:
    raise RuntimeError("umqtt.simple topilmadi - mip.install('umqtt.simple')")

# ---------------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------------

DEVICE = "zavod2"

WIFI_CONFIG_FILE = "wifi_config.json"
# Zaxira tarmoqlar: [[ssid, parol], ...]. Asosiy tarmoqqa ulanib bo'lmasa
# navbat bilan sinab ko'riladi. MQTT orqali ADD_WIFI bilan qo'shiladi - router
# almashtirilishidan OLDIN yuborib qo'yilsa, qurilma yangisiga o'zi o'tadi.
WIFI_EXTRA_FILE = "wifi_extra.json"
WIFI_EXTRA_MAX = 5
MQTT_CONFIG_FILE = "mqtt_config.json"   # faqat qurilmada, GitHub'ga hech qachon ketmaydi
MOTOHOURS_FILE = "motohours.txt"
MOTOHOURS_BAK_FILE = "motohours.bak"    # ikkinchi nusxa - biri buzilsa yo'qolmasin
EVENTS_QUEUE_FILE = "events_queue.txt"  # internet yo'q paytda ON/OFF voqealari
THRESHOLD_FILE = "threshold.txt"
STATUS_FILE = "last_status.txt"         # reboot'dan keyin soxta voqea yozilmasligi uchun
BOOT_ID_FILE = "boot_id.txt"            # oflayn voqea qaysi yoqilishda yozilganini bilish uchun

MQTT_PORT = 8883

# O'z brokerimiz (Railway, mixtron loyihasi, mixtron-broker servisi),
# HTTPS domeni orqali WebSocket bilan (pastda WSMQTTClient).
# 2026-10-19 dan HiveMQ Cloud'ga O'zbekistondan ulanib bo'lmay qoldi. Avval
# shu broker sinanadi; ketma-ket BROKER_SWITCH_AFTER_FAILS marta ulanmasa
# mqtt_config.json dagi broker'ga (HiveMQ) o'tiladi va yana navbat bilan.
# Shunda yangi broker ishlamay qolsa ham qurilma eskisidan yomon bo'lmaydi.
# Login/parol ikkalasida bir xil - mqtt_config.json dan olinadi.
OWN_BROKER = "mixtron-broker-production.up.railway.app"   # WebSocket, 443
OWN_PORT = 443
BROKER_SWITCH_AFTER_FAILS = 3
# Zaxira (HiveMQ) brokerda qolib ketmaslik uchun: shuncha vaqtdan keyin o'z
# brokerimizga bir marta qayta urinib ko'riladi. 2026-10-29 da zavod3 o'z
# broker bir zum yopilganda HiveMQ'ga o'tib, ikki kun o'sha yerda qolgan edi.
PRIMARY_RETRY_S = 1800
MQTT_KEEPALIVE = 60
MQTT_TOPIC = DEVICE + "/data"
MQTT_EVENTS_TOPIC = DEVICE + "/events"
MQTT_COMMAND_TOPIC = DEVICE + "/command"

DEFAULT_AMP_THRESHOLD = 1.5
POLL_INTERVAL_S = 2             # PZEM o'qish oralig'i
PUBLISH_INTERVAL_S = 5          # MQTT yuborish oralig'i
MOTOHOURS_SAVE_INTERVAL_S = 60  # flesh xotiraga yozish oralig'i
CHECK_MSG_INTERVAL_S = 1        # MQTT buyruqlarni tekshirish oralig'i

WIFI_CONNECT_TIMEOUT_S = 15
WIFI_RETRY_INTERVAL_S = 20      # ulanmasa, shuncha soniyada qayta urinadi
WIFI_HEALTH_INTERVAL_S = 30     # ish paytida WiFi uzilmaganini tekshirish oralig'i
WIFI_RETRY_BACKOFF_S = (30, 60, 300)   # ketma-ket ulanmasa, urinishlar orasi uzayadi
# --- Tarmoq "qotib" qolganda o'zini tiklash ---
# 2026-11-07 zavod1: 21:54 da tarmoq uzildi va 2.5 kun qaytmadi. Qurilma bu
# vaqt davomida o'lchab, voqealarni yozib turdi (WDT oziqlangani uchun qayta
# yuklanmadi), lekin brokerga birorta ham urinish yetib bormadi. Wi-Fi moduli
# sog' edi va o'sha router'ga yangi qurilma darhol ulandi - elektrdan uzib
# yoqish tuzatardi. Endi buni qurilmaning o'zi qiladi:
WIFI_RADIO_RESET_AFTER_FAILS = 3        # shuncha ketma-ket urinishdan keyin Wi-Fi moduli o'chirib-yoqiladi
OFFLINE_REBOOT_S = 1800                 # broker bilan aloqa shuncha bo'lmasa - qayta yuklanadi
OFFLINE_REBOOT_MAX_S = 6 * 3600         # internet uzoq yo'q bo'lsa oraliq 2x o'sib, shundan oshmaydi
OFFLINE_REBOOTS_FILE = "offline_reboots.txt"   # ketma-ket "aloqasizlik" qayta yuklanishlari soni
MOTOSOAT_SET_MAX_S = 500 * 3600         # SET_MOTOSOAT faqat oshiradi, bundan ko'pga emas
NTP_RETRY_INTERVAL_S = 60       # vaqt sozlanmagan bo'lsa, qayta urinish oralig'i
MAX_SANE_DT_S = 300             # bundan katta vaqt farqi = soat sakragan, hisobga olinmaydi
# NTP protokoli 2036-02-07 da "aylanadi" va ba'zi javoblar 136 yil noto'g'ri
# vaqt beradi. Bu faraz emas: zavod1 ma'lumotlarida aynan 2036-02-07 sanali
# yozuv topilgan. Bunday vaqt qabul qilinsa, hisobotlar butunlay buziladi.
MIN_VALID_TIME_S = 1785000000   # ~2026-07: bundan oldingi vaqt = xato
MAX_VALID_TIME_S = 2082758400   # 2036-01-01: NTP aylanishi 2036-02-07 da
                                # bo'ladi, shuning uchun chegara undan OLDIN

# --- CHIROQ REJIMI (2026-12) ---
# Zavod2 da PZEM yo'q. Soat "Конус 1" chirog'i yonganda sanaladi: chiroq 220V
# optron moduliga (HIGH-VOLTAGE, PC817) ulangan, modul OUT -> GPIO27.
# Chiroq yonsa OUT = 0 (faol past), o'chiq bo'lsa OUT = 1 (47K tortadi).
# False qilinsa eski PZEM rejimi (tok > chegara) ishlaydi.
LAMP_MODE = True
LAMP_PIN = 27
LAMP_ACTIVE_LOW = True
LAMP_SAMPLES = 20               # bitta o'lchashda nechta namuna
LAMP_SAMPLE_GAP_MS = 5          # namunalar oralig'i (jami ~100 ms)
LAMP_MIN_ACTIVE = 10            # shundan kam "faol" namuna bo'lsa - o'chiq (shovqinga chidamli)

PZEM_SLAVE_ADDR = 0xF8
PZEM_DEBUG = False             # True qilinsa xom baytlarni chop etadi (nosozlik izlashda)
PZEM_REINIT_AFTER_FAILS = 15    # ~30 soniya javobsizlikdan keyin UART qayta ishga tushadi

SOCKET_TIMEOUT_S = 15           # HECH QANDAY tarmoq amali bundan uzoq kutmaydi
NET_WRITE_TIMEOUT_MS = 5000     # soket shuncha vaqtda yozishga tayyor bo'lmasa - o'lik
WDT_TIMEOUT_MS = 120000         # asosiy tsikl shuncha qotib qolsa - majburiy reboot
BOOT_SAFE_WINDOW_S = 5          # WDT yoqilishidan oldingi "qutqaruv oynasi"

EVENTS_QUEUE_MAX_LINES = 500    # navbat cheksiz o'smasligi uchun chegara
PRINT_DATA_LINES = True         # serial'ga har o'qishni chop etish (nosozlik izlashda qulay)

# --- HOLAT CHIROG'I ---
# Qutini ochmasdan, noutbuksiz turib qurilma holatini bilish uchun.
# GPIO2 - ko'p ESP32 DevKit platalarida O'RNATILGAN ko'k chiroq (qo'shimcha
# sim kerak emas). Tashqi chiroq qo'ysangiz: GPIO -> 330 Om -> LED -> GND.
LED_ENABLED = True
LED_PIN = 2
LED_ACTIVE_HIGH = True          # ba'zi platalarda chiroq teskari ulangan: False qiling
LED_CYCLE_MS = 3000             # naqsh takrorlanish davri
LED_BLINK_MS = 300              # bitta miltillash uchun ajratilgan vaqt

OTA_ENABLED = True
OTA_URL = "https://raw.githubusercontent.com/behzodsaidvaliyev-cmd/mixtron-system/main/esp32_zavod2/app.mpy"
OTA_CHECK_INTERVAL_S = 86400    # kuniga bir marta
APP_FILE = "app.mpy"               # asosiy kod - oldindan kompilyatsiya qilingan
# NIMA UCHUN .mpy: ESP32 katta .py faylni O'ZI kompilyatsiya qilganda MicroPython
# uyumi kengayadi va bu xotira TIZIMGA QAYTMAYDI. Natijada TLS uchun yaxlit
# bo'lak qolmaydi va MQTT ulanmaydi (qurilmada o'lchangan: 59 KB yo'qotish).
OTA_PREV_FILE = "app_prev.mpy"     # OTA'dan oldingi ISHLAYDIGAN kod (orqaga qaytish uchun)
OTA_PENDING_FILE = "ota_pending.txt"  # yangi kod hali barqarorligi tasdiqlanmagan belgisi
OTA_STABLE_AFTER_S = 180        # shuncha vaqt muammosiz ishlasa, yangi kod "yaxshi"
OTA_MAX_BOOT_ATTEMPTS = 2       # yangi kodga shuncha yoqilish imkoni beriladi

NTP_RESYNC_INTERVAL_S = 86400   # ESP32 soati sekin adashadi - kuniga bir marta to'g'rilanadi
NTP_GIVEUP_S = 600              # shuncha kutib NTP ishlamasa, voqealar vaqtsiz yuboriladi

UNIX_EPOCH_OFFSET = 946684800   # MicroPython 2000-yildan, Unix 1970-yildan sanaydi

# ---------------------------------------------------------------------------
# TARMOQ: har bir socket'ga majburiy vaqt chegarasi
# ---------------------------------------------------------------------------
# MUHIM: umqtt/urequests o'zi socket yaratganda timeout QO'YMAYDI. Timeout'siz
# socket "yarim ochiq" ulanishda (router qayta yuklangandan keyin tez-tez
# uchraydi) ABADIY kutib qoladi -> WDT reboot -> yana o'sha holat -> cheksiz
# qayta yuklanish tsikli. Aynan shu sabab qurilmalar "o'lgan"dek ko'rinadi.
#
# Ikkinchi tuzoq: umqtt'ning check_msg() ichida setblocking(True) chaqiriladi,
# bu MicroPython'da timeout'ni BEKOR QILADI. HAQIQIY QURILMADA ANIQLANDI:
# ESP32'da TLS soketiga (SSLSocket) timeout'ni QAYTA QO'YIB HAM BO'LMAYDI -
# unda settimeout() umuman yo'q. Shu sabab asosiy himoya net_write_ready():
# har bir yuborishdan oldin poll() bilan soket tirikligi tekshiriladi.

def _install_socket_timeout(mod):
    """Modul ichidagi socket yaratuvchini timeout qo'yadigan variantga almashtiradi."""
    if getattr(mod, "_timeout_patched", False):
        return
    # Ba'zi MicroPython versiyalarida "usocket" moduli mavjud, LEKIN ichida
    # socket() yo'q (eskirgan bo'sh modul). Buni tekshirmasak, dastur shu
    # yerda qulab, qurilma umuman ishga tushmaydi.
    if not hasattr(mod, "socket"):
        return
    orig = mod.socket

    def _patched(*args, **kwargs):
        s = orig(*args, **kwargs)
        try:
            s.settimeout(SOCKET_TIMEOUT_S)
        except Exception:
            pass
        return s

    mod.socket = _patched
    mod._timeout_patched = True


# MUHIM: umqtt "usocket" nomi bilan, urequests esa "socket" nomi bilan import
# qilishi mumkin. Ba'zi MicroPython versiyalarida bular AYRIM modul obyektlari -
# faqat bittasini tuzatsak, ikkinchisi himoyasiz qoladi (aynan MQTT qotib
# qolardi). Shu sabab ikkalasi ham tuzatiladi.
# DIQQAT (haqiqiy qurilmada aniqlangan): ESP32'dagi MicroPython'da "socket"
# moduli C tilida yozilgan va uning ichiga YANGI QIYMAT YOZIB BO'LMAYDI.
# Ya'ni quyidagi usul faqat ba'zi platformalarda ishlaydi, ESP32'da esa yo'q.
# Shu sabab asosiy himoya boshqa joyda: mqtt_connect() ulanish uchun aniq
# vaqt chegarasi beradi, har bir yuborishdan oldin esa net_write_ready()
# poll() orqali soket rostdan yozishga tayyorligini tekshiradi. poll() TLS
# soketida ham ishlaydi - bu qurilmada sinab ko'rilgan.
try:
    _install_socket_timeout(socket)
except Exception:
    pass
try:
    import usocket as _usocket
    if _usocket is not socket:
        _install_socket_timeout(_usocket)
except Exception:
    pass


_timeout_warned = False


def restore_socket_timeout(client):
    """Soketga vaqt chegarasini qaytadan qo'yishga urinadi (qo'shimcha himoya).

    Ba'zi platformalarda bu ishlaydi, ESP32'da esa TLS soketida settimeout()
    umuman yo'q. Shu sabab bunga TAYANIB BO'LMAYDI - asosiy himoya
    net_write_ready()."""
    global _timeout_warned
    if client is None:
        return True
    try:
        client.sock.settimeout(SOCKET_TIMEOUT_S)
        return True
    except Exception:
        if not _timeout_warned:
            _timeout_warned = True
            print("[NET] TLS soketida settimeout yo'q - himoya poll() orqali ishlaydi")
        return False


def net_write_ready(client, timeout_ms=NET_WRITE_TIMEOUT_MS):
    """QOTIB QOLISHGA QARSHI ASOSIY HIMOYA.

    Har bir yuborishdan OLDIN soket rostdan yozishga tayyormi - poll() bilan
    so'raladi. "Yarim ochiq" ulanishda (router qayta yuklangan, operator
    aloqani uzgan) soket hech qachon tayyor bo'lmaydi: bu yerda eng ko'pi
    timeout_ms kutamiz va ulanishni o'lik deb hisoblaymiz. Himoyasiz write()
    esa ABADIY kutib qolardi - qurilmalar aynan shundan "o'lgan" edi.

    poll() TLS soketida ishlashi haqiqiy qurilmada tekshirilgan."""
    sock = getattr(client, "sock", None)
    if sock is None:
        return False
    sock = getattr(sock, "raw", sock)     # WebSocket: poll() TLS soketining o'ziga
    try:
        p = select.poll()
        p.register(sock, select.POLLOUT)
        events = p.poll(timeout_ms)
    except Exception:
        return True                  # poll ishlamasa - ishni to'xtatmaymiz
    bad = getattr(select, "POLLERR", 0) | getattr(select, "POLLHUP", 0)
    for _s, ev in events:
        if bad and (ev & bad):
            return False
        if ev & select.POLLOUT:
            return True
    return False


# ---------------------------------------------------------------------------
# KONFIG FAYLLAR
# ---------------------------------------------------------------------------

def load_mqtt_config():
    with open(MQTT_CONFIG_FILE) as f:
        cfg = ujson.load(f)
    return cfg["broker"], cfg["user"], cfg["password"]


def load_wifi_config():
    with open(WIFI_CONFIG_FILE) as f:
        cfg = ujson.load(f)
    return cfg["ssid"].strip(), cfg["password"].strip()


def load_wifi_candidates():
    """[(ssid, parol), ...] - avval asosiy, keyin zaxiralar (takrorsiz)."""
    royxat = []
    try:
        royxat.append(load_wifi_config())
    except Exception as e:
        print("[WIFI] wifi_config.json o'qilmadi:", e)
    try:
        with open(WIFI_EXTRA_FILE) as f:
            for ssid, password in ujson.load(f):
                if ssid and all(ssid != s for s, _ in royxat):
                    royxat.append((ssid.strip(), password.strip()))
    except Exception:
        pass
    return royxat


def add_wifi_extra(ssid, password):
    """Zaxira tarmoq qo'shadi yoki parolini yangilaydi. Asosiy tarmoq o'zgarmaydi."""
    ssid = ssid.strip()
    if not ssid:
        raise ValueError("ssid bo'sh")
    try:
        with open(WIFI_EXTRA_FILE) as f:
            royxat = [list(x) for x in ujson.load(f)]
    except Exception:
        royxat = []
    royxat = [x for x in royxat if x[0] != ssid]
    royxat.insert(0, [ssid, password])
    _atomic_write(WIFI_EXTRA_FILE, ujson.dumps(royxat[:WIFI_EXTRA_MAX]))
    print("[WIFI] zaxira tarmoq saqlandi:", ssid, "- jami", min(len(royxat), WIFI_EXTRA_MAX))


def set_wifi(ssid, password):
    _atomic_write(WIFI_CONFIG_FILE, ujson.dumps({"ssid": ssid, "password": password}))


def _replace(src, dst):
    """src -> dst ko'chirish, dst mavjud bo'lsa ham.
    MUHIM: littlefs'da os.rename mavjud faylni bosib yozadi, lekin FAT bilan
    formatlangan qurilmada XATO beradi. Bunga tayanib qolsak, motosoat/holat
    saqlash JIMGINA ishlamay qolishi mumkin edi."""
    try:
        os.rename(src, dst)
        return
    except OSError:
        pass
    try:
        os.remove(dst)
    except OSError:
        pass
    os.rename(src, dst)


def _atomic_write(path, text):
    """Yozish yarmida quvvat uzilsa ham fayl buzilmasligi uchun."""
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        f.write(text)
    _replace(tmp, path)


def _safe_remove(path):
    try:
        os.remove(path)
    except OSError:
        pass


def _exists(path):
    try:
        os.stat(path)
        return True
    except OSError:
        return False


def _copy_file(src, dst):
    """Bo'lakma-bo'lak nusxalash (RAM'ni to'ldirmasdan)."""
    tmp = dst + ".tmp"
    with open(src, "rb") as fs, open(tmp, "wb") as fd:
        while True:
            chunk = fs.read(512)
            if not chunk:
                break
            fd.write(chunk)
    _replace(tmp, dst)


def _read_float(path, default):
    try:
        with open(path) as f:
            return float(f.read().strip())
    except (OSError, ValueError):
        return default


def load_threshold():
    return _read_float(THRESHOLD_FILE, DEFAULT_AMP_THRESHOLD)


def save_threshold(value):
    _atomic_write(THRESHOLD_FILE, str(value))


# --- MOTOSOAT BUTUN SEKUNDLARDA ---
# MUHIM: ESP32 MicroPython'da float 32-BITLI (~7 xona aniqlik). Motosoat
# avval soatda float bilan yig'ilardi: har 2 soniyada +0.000556 soat qo'shilib,
# natija float32 ning eng kichik qadamiga yaxlitlanardi. 1024 soatdan keyin bu
# qadam 0.44 s - har 2 s ish 2.197 s bo'lib sanalardi (+9.9%). zavod1'da aynan
# shunday bo'ldi: 2026-10-15 da 1024 soatdan o'tgach kunlik soatlar 10% oshib
# ketdi. 1024 dan past -1.1%, 2048 dan keyin -12%, 16384 da umuman to'xtaydi.
# Shu sabab motosoat ichkarida BUTUN SEKUND (int) bo'lib yig'iladi - butun
# sonlar MicroPython'da aniq. Soat matni faqat yuborish/saqlash payti
# butun son arifmetikasi bilan yasaladi; fayl va MQTT formati o'zgarmaydi.

def hours_text(sec, places=4):
    """Butun sekundni soat matniga ("1156.1302") aylantiradi - float'siz.
    Kasr qismi qirqiladi (yaxlitlanmaydi), shuning uchun qiymat hech qachon
    orqaga ketmaydi."""
    if places == 6:
        return "{}.{:06d}".format(sec // 3600, (sec % 3600) * 1000000 // 3600)
    return "{}.{:04d}".format(sec // 3600, (sec % 3600) * 10000 // 3600)


def _hours_text_to_sec(txt):
    """Soat matnini butun sekundga aylantiradi. float() orqali EMAS: 32-bitli
    float 1156 soatda ~0.2 s xato beradi. Noto'g'ri matnda ValueError."""
    parts = txt.split(".")
    if (len(parts) <= 2 and parts[0].isdigit()
            and (len(parts) == 1 or parts[1].isdigit())):
        frac = (parts[1] + "000000")[:6] if len(parts) == 2 else "0"
        return int(parts[0]) * 3600 + (int(frac) * 3600 + 500000) // 1000000
    h = float(txt)                     # boshqa format (masalan "1e3")
    if not (0 <= h < 10000000):        # nan, manfiy, mantiqsiz
        raise ValueError(txt)
    return int(h * 3600 + 0.5)


def _read_motosec(path):
    try:
        with open(path) as f:
            return _hours_text_to_sec(f.read().strip())
    except (OSError, ValueError, OverflowError):
        return -1


def load_motosec():
    """Motosoat IKKI nusxada saqlanadi. Bittasi buzilsa (quvvat yozish paytida
    uzilsa, flesh eskirsa) ikkinchisi qoladi. Motosoat faqat o'sadi, shuning
    uchun ikkalasidan KATTASI olinadi - hech qachon nolga tushib ketmaydi.
    Bir nusxada bu xato butun ish tarixini yo'qotardi."""
    a = _read_motosec(MOTOHOURS_FILE)
    b = _read_motosec(MOTOHOURS_BAK_FILE)
    best = max(a, b)
    if best < 0:
        return 0
    if a != b:
        # O'Z-O'ZINI TIKLASH: bitta nusxa buzilgan/eskirgan bo'lsa, darhol
        # ikkalasi ham to'g'ri qiymat bilan qayta yoziladi. Busiz buzilishlar
        # to'planib borar va oxiri IKKALA nusxa ham yo'qolib, butun ish
        # tarixi nolga tushib ketardi.
        print("[MOTOSOAT] nusxalar farq qildi (a={}s, b={}s) - {} tiklandi".format(
            a, b, hours_text(best)))
        save_motosec(best)
    return best


def save_motosec(sec):
    """Ikkala nusxaga ham yozadi. Disk to'lgan/nosoz bo'lsa QULAMAYDI -
    o'lchash davom etadi, faqat saqlash keyinga qoladi. Fayl soat matnida
    (6 xona) - eski proshivka ham o'qiy oladi (OTA orqaga qaytsa)."""
    txt = hours_text(sec, 6)
    ok = False
    for path in (MOTOHOURS_FILE, MOTOHOURS_BAK_FILE):
        try:
            _atomic_write(path, txt)
            ok = True
        except Exception as e:
            print("[MOTOSOAT] saqlashda xato ({}): {}".format(path, e))
    return ok


def load_last_status():
    """Reboot'dan keyin takroriy soxta ON/OFF voqeasi yozilmasligi uchun."""
    try:
        with open(STATUS_FILE) as f:
            v = f.read().strip()
            return v if v in ("ON", "OFF") else None
    except OSError:
        return None


def save_last_status(status):
    try:
        _atomic_write(STATUS_FILE, status)
    except Exception:
        pass


# Konfig buzilgan/yo'q bo'lsa ham dastur ISHGA TUSHISHI kerak - aks holda
# qurilma REPL'ga tushib, hech qanday buyruq qabul qilmay qoladi va uni faqat
# to'liq qayta flash qilib tiklash mumkin bo'lardi.
CONFIG_OK = True
try:
    MQTT_BROKER, MQTT_USER, MQTT_PASSWORD = load_mqtt_config()
except Exception as _e:
    CONFIG_OK = False
    MQTT_BROKER, MQTT_USER, MQTT_PASSWORD = "", "", ""
    print("[CONFIG] mqtt_config.json o'qilmadi:", _e)

MQTT_CLIENT_ID = "esp32-" + DEVICE + "-" + "".join("{:02x}".format(b) for b in machine.unique_id())
amp_threshold = load_threshold()

# ---------------------------------------------------------------------------
# WIFI
# ---------------------------------------------------------------------------

wdt = None  # main() ichida yoqiladi


def feed_wdt():
    if wdt is not None:
        wdt.feed()


# ---------------------------------------------------------------------------
# HOLAT CHIROG'I
# ---------------------------------------------------------------------------
# Miltillash naqshi (har 3 soniyada takrorlanadi):
#   1 marta  - HAMMASI JOYIDA (WiFi + server + datchik ishlayapti)
#   2 marta  - WiFi yo'q
#   3 marta  - WiFi bor, lekin serverga ulanmadi
#   4 marta  - datchik (PZEM) javob bermayapti
#   uzluksiz yonib turibdi - qurilma endi yonmoqda (yoki xavfsiz rejimda)

LED_OK = 1
LED_NO_WIFI = 2
LED_NO_SERVER = 3
LED_NO_SENSOR = 4

_led = None
if LED_ENABLED:
    try:
        _led = Pin(LED_PIN, Pin.OUT)
    except Exception as e:
        print("[LED] chiroqni sozlab bo'lmadi:", e)


def led_set(on):
    if _led is None:
        return
    try:
        _led.value(1 if (on == LED_ACTIVE_HIGH) else 0)
    except Exception:
        pass


def led_update(blinks):
    """Tsikldan chaqiriladi. Kutmaydi (bloklamaydi) - shunchaki hozirgi
    vaqtga qarab chiroqni yoqadi/o'chiradi."""
    if _led is None:
        return
    phase = time.ticks_ms() % LED_CYCLE_MS
    span = blinks * LED_BLINK_MS
    if phase < span:
        led_set((phase % LED_BLINK_MS) < (LED_BLINK_MS // 2))
    else:
        led_set(False)


# WiFi ulanishi BLOKLAMAYDI.
#
# NIMA UCHUN (haqiqiy qurilmada o'lchangan): avval ulanish tugaguncha kutilardi.
# Tarmoq yo'q bo'lsa bu har 30 soniyada 16 SONIYA to'xtash degani edi - o'sha
# paytda PZEM so'rov olmas, holat chirog'i yangilanmas va o'lchovlarning YARMI
# yo'qolardi (75 soniyada 37 o'rniga 20 ta o'lchov). Endi ulanish faqat
# BOSHLANADI, natijasi keyingi aylanishlarda tekshiriladi - asosiy tsikl
# hech qachon to'xtamaydi.
_wifi_pending = False        # ulanish urinishi davom etyaptimi
_wifi_started = 0            # urinish boshlangan payt (yoqilgandan beri, soniya)
_wifi_fails = 0              # ketma-ket muvaffaqiyatsiz urinishlar


def wifi_begin():
    """Ulanishni BOSHLAYDI va darhol qaytadi. Hech narsa kutmaydi."""
    global _wifi_pending, _wifi_started
    wlan = network.WLAN(network.STA_IF)
    wlan.active(True)
    if wlan.isconnected():
        _wifi_pending = False
        return True
    tarmoqlar = load_wifi_candidates()
    if not tarmoqlar:
        return False
    # Har muvaffaqiyatsiz urinishdan keyin navbatdagi tarmoq: asosiysi
    # ishlamasa ~30 s da zaxirasiga o'tiladi.
    ssid, password = tarmoqlar[_wifi_fails % len(tarmoqlar)]
    if _wifi_fails and _wifi_fails % WIFI_RADIO_RESET_AFTER_FAILS == 0:
        print("[WIFI] {} marta ulanmadi - Wi-Fi moduli o'chirib-yoqilmoqda".format(_wifi_fails))
        try:
            wlan.active(False)
            time.sleep(0.5)
            wlan.active(True)
        except Exception as e:
            print("[WIFI] modulni qayta yoqib bo'lmadi:", e)
    print("[WIFI] ulanmoqda:", ssid)
    try:
        wlan.disconnect()
    except Exception:
        pass
    try:
        wlan.connect(ssid, password)
    except Exception as e:
        print("[WIFI] ulanishni boshlab bo'lmadi:", e)
    _wifi_pending = True
    _wifi_started = uptime_s()
    return False


def wifi_poll():
    """Har aylanishda chaqiriladi, kutmaydi.
    Endigina ulangan bo'lsa True qaytaradi - shunda NTP darrov urinadi."""
    global _wifi_pending, _wifi_fails
    if not _wifi_pending:
        return False
    if wifi_is_up():
        _wifi_pending = False
        _wifi_fails = 0
        try:
            print("[WIFI] ulandi, ip =", network.WLAN(network.STA_IF).ifconfig()[0])
        except Exception:
            print("[WIFI] ulandi")
        return True
    if uptime_s() - _wifi_started >= WIFI_CONNECT_TIMEOUT_S:
        _wifi_pending = False
        _wifi_fails += 1
        print("[WIFI] ulanmadi ({}-urinish) - o'lchash davom etmoqda".format(_wifi_fails))
    return False


def wifi_retry_interval():
    """Tarmoq uzoq vaqt yo'q bo'lsa, bekorga urinavermaslik uchun oraliq o'sadi."""
    if _wifi_fails <= 0:
        return WIFI_HEALTH_INTERVAL_S
    i = _wifi_fails - 1
    if i >= len(WIFI_RETRY_BACKOFF_S):
        i = len(WIFI_RETRY_BACKOFF_S) - 1
    return WIFI_RETRY_BACKOFF_S[i]


def wifi_is_up():
    try:
        return network.WLAN(network.STA_IF).isconnected()
    except Exception:
        return False


time_synced = False


def time_is_valid():
    """NTP sozlanmagan bo'lsa, ESP32 vaqti 2000-yildan boshlanadi. Bunday
    vaqt bilan yozilgan voqealar Railway'da 26 yil xato sana bilan tushadi,
    hisobotlarni butunlay buzadi. Shu sabab vaqt haqiqiyligi tekshiriladi."""
    # 2025-01-01 (MicroPython epoch'ida) dan katta bo'lsa - haqiqiy vaqt
    return time.time() > 789000000


# --- Qayta yuklanishda soatni yo'qotmaslik ---
# 2026-12-16 zavod2: internet 3.5 soat yo'q edi, qurilma o'zini ikki marta
# qayta yukladi (OFFLINE_REBOOT_S) va har safar soatini yo'qotdi. Internetsiz
# soat tiklanmagani uchun 11:45 dagi YONDI "13:47" bilan ketdi va smena
# hisobotining chizig'i motosoatdan 82 daqiqa kam chiqdi. Endi qurilma o'zini
# o'zi qayta yuklashidan oldin vaqtni yozib qo'yadi va yonganda undan tiklaydi
# (xatosi bir necha soniya). Elektr o'chib-yonganda (PWRON) o'chiq turgan vaqt
# noma'lum - u holda tiklanmaydi.
SOAT_FILE = "soat.txt"


def qayta_yukla():
    try:
        if time_is_valid():
            _atomic_write(SOAT_FILE, str(int(time.time())))
    except Exception:
        pass
    machine.reset()


def soatni_tikla():
    try:
        with open(SOAT_FILE) as f:
            saqlangan = int(f.read().strip())
    except Exception:
        return
    _safe_remove(SOAT_FILE)
    if time_is_valid():
        return                       # soat qayta yuklanishda saqlanib qolgan
    try:
        rc = machine.reset_cause()
    except Exception:
        rc = 0
    if rc == getattr(machine, "PWRON_RESET", 1):
        print("[TIME] elektr o'chib-yongan - saqlangan soat ishlatilmaydi")
        return
    t = time.gmtime(saqlangan + 1 + uptime_s())
    try:
        machine.RTC().datetime((t[0], t[1], t[2], t[6], t[3], t[4], t[5], 0))
        print("[TIME] soat qayta yuklanishdan oldingi qiymatdan tiklandi")
    except Exception as e:
        print("[TIME] soatni tiklab bo'lmadi:", e)


def sync_time():
    """NTP sinxronizatsiyasi. Vaqt SAKRAB ketishi mumkin (2000 -> 2026), shu
    sabab chaqirgan joy taymerlarni qayta hisoblashi shart (aks holda
    dt_hours ulkan chiqib, motosoatni butunlay buzib yuboradi)."""
    global time_synced
    try:
        import ntptime
        from machine import RTC
        rtc = RTC()
        before = rtc.datetime()          # xato vaqt kelsa qaytarish uchun
        ntptime.settime()
        now_unix = time.time() + UNIX_EPOCH_OFFSET
        if now_unix < MIN_VALID_TIME_S or now_unix > MAX_VALID_TIME_S:
            # NTP ishonchsiz javob berdi (masalan 2036 aylanishi). Soatni
            # eski holiga qaytaramiz: noto'g'ri vaqt bilan yozilgan voqealar
            # hisobotni buzadi, vaqtsiz voqea esa keyinroq tiklanadi.
            try:
                rtc.datetime(before)
            except Exception:
                pass
            print("[TIME] NTP ishonchsiz vaqt qaytardi - rad etildi:", time.localtime())
            return False
        time_synced = True
        print("[TIME] NTP sozlandi (UTC):", time.localtime())
        return True
    except Exception as e:
        print("[TIME] NTP xato:", e)
        return False


def _decode_ssid(raw):
    if not raw:
        return ""
    try:
        return raw.decode("utf-8")
    except Exception:
        pass
    try:
        return raw.decode("latin-1")
    except Exception:
        return ""


def scan_wifi():
    wlan = network.WLAN(network.STA_IF)
    wlan.active(True)
    seen = []
    for n in wlan.scan():
        name = _decode_ssid(n[0])
        if name and name not in seen:
            seen.append(name)
    gc.collect()
    return seen


# ---------------------------------------------------------------------------
# PZEM-004T v3.0 / Modbus RTU (UART2)
# ---------------------------------------------------------------------------

uart = UART(2, baudrate=9600, tx=Pin(17), rx=Pin(16), bits=8, parity=None, stop=1, timeout=200)
pzem_fail_count = 0

_lamp_pin = None
if LAMP_MODE:
    try:
        _lamp_pin = Pin(LAMP_PIN, Pin.IN, Pin.PULL_UP)
    except Exception as e:
        print("[LAMP] pinni sozlab bo'lmadi:", e)


def lamp_is_on():
    """Chiroq yonib turibdimi. ~100 ms davomida bir necha namuna olib, ko'pchilik
    ovoz bilan hal qiladi - bitta tasodifiy shovqin soatni buzmasin.
    Pin sozlanmagan bo'lsa False (soat sanalmaydi)."""
    if _lamp_pin is None:
        return False
    active = 0
    for _ in range(LAMP_SAMPLES):
        v = _lamp_pin.value()
        if (v == 0) == LAMP_ACTIVE_LOW:
            active += 1
        time.sleep_ms(LAMP_SAMPLE_GAP_MS)
    return active >= LAMP_MIN_ACTIVE


def reinit_uart():
    global uart
    try:
        uart.deinit()
    except Exception:
        pass
    time.sleep_ms(100)
    uart = UART(2, baudrate=9600, tx=Pin(17), rx=Pin(16), bits=8, parity=None, stop=1, timeout=200)
    print("[PZEM] UART qayta ishga tushirildi")


def modbus_crc16(data):
    crc = 0xFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            if crc & 0x0001:
                crc = (crc >> 1) ^ 0xA001
            else:
                crc >>= 1
    return crc & 0xFFFF


def build_read_request(slave_addr, start_reg, num_regs):
    frame = bytearray([slave_addr, 0x04,
                       (start_reg >> 8) & 0xFF, start_reg & 0xFF,
                       (num_regs >> 8) & 0xFF, num_regs & 0xFF])
    crc = modbus_crc16(frame)
    frame.append(crc & 0xFF)
    frame.append((crc >> 8) & 0xFF)
    return frame


def pzem_read():
    """Muvaffaqiyatli bo'lsa dict, aks holda None qaytaradi."""
    req = build_read_request(PZEM_SLAVE_ADDR, 0x0000, 10)
    uart.read()          # eski baytlarni tozalash
    uart.write(req)
    time.sleep_ms(150)
    resp = uart.read()

    if not resp or len(resp) < 25:
        if PZEM_DEBUG:
            print("[PZEM] javob yo'q/qisqa:", resp)
        return None

    if resp[0] != PZEM_SLAVE_ADDR or resp[1] != 0x04:
        if PZEM_DEBUG:
            print("[PZEM] kutilmagan javob:", resp)
        return None

    if modbus_crc16(resp[:-2]) != (resp[-2] | (resp[-1] << 8)):
        return None

    p = resp[3:-2]
    voltage = ((p[0] << 8) | p[1]) * 0.1
    current = (((p[2] << 8) | p[3]) | ((p[4] << 8) | p[5]) << 16) * 0.001
    power = (((p[6] << 8) | p[7]) | ((p[8] << 8) | p[9]) << 16) * 0.1
    energy = (((p[10] << 8) | p[11]) | ((p[12] << 8) | p[13]) << 16)
    freq = ((p[14] << 8) | p[15]) * 0.1
    pf = ((p[16] << 8) | p[17]) * 0.01

    if not (80.0 <= voltage <= 300.0) or not (0.0 <= current <= 100.0) or not (40.0 <= freq <= 65.0):
        if PZEM_DEBUG:
            print("[PZEM] chegaradan tashqari: V={} A={} Hz={}".format(voltage, current, freq))
        return None

    return {"voltage": voltage, "current": current, "power": power,
            "energy": energy, "freq": freq, "pf": pf}


# ---------------------------------------------------------------------------
# OTA - GitHub'dan yangilash (XOTIRAGA XAVFSIZ)
# ---------------------------------------------------------------------------
# Eski versiya butun yangi kodni VA butun joriy kodni bir vaqtda RAM'ga olardi
# (~50-60 KB) - ochiq SSL ulanish ustiga. Aynan shu MBEDTLS_ERR_MPI_ALLOC_FAILED
# xatosini bergan. Endi fayl bo'lakma-bo'lak (512 bayt) diskka yoziladi va
# solishtirish ham bo'laklab qilinadi - RAM'da hech qachon 1 KB'dan ortiq turmaydi.

def _files_identical(path_a, path_b):
    try:
        if os.stat(path_a)[6] != os.stat(path_b)[6]:
            return False
    except OSError:
        return False
    try:
        with open(path_a, "rb") as fa, open(path_b, "rb") as fb:
            while True:
                feed_wdt()
                ca = fa.read(512)
                cb = fb.read(512)
                if ca != cb:
                    return False
                if not ca:
                    return True
    except OSError:
        return False


def check_for_update():
    if not OTA_ENABLED:
        return False
    if not wifi_is_up():
        print("[OTA] WiFi yo'q, o'tkazib yuborildi")
        return False

    try:
        import urequests
    except ImportError:
        print("[OTA] urequests yo'q - mip.install('urequests')")
        return False

    tmp_path = "ota_tmp.mpy"
    gc.collect()
    r = None
    total = 0
    expected = 0
    try:
        r = urequests.get(OTA_URL)
        if r.status_code != 200:
            print("[OTA] HTTP status:", r.status_code)
            return False
        # Server aytgan hajm - yuklab olingan hajm bilan solishtiriladi.
        # Matnli faylda oxirgi qatordan to'liqlikni bilardik; ikkilik .mpy'da
        # bunday belgi yo'q, shuning uchun hajm yagona ishonchli o'lchov.
        # Sarlavha nomlari turli registrda kelishi mumkin, kalitlar esa str
        # yoki bytes bo'lishi mumkin - shuning uchun hammasi bir xilga
        # keltirilib solishtiriladi (qurilmada tekshirilgan).
        try:
            h = getattr(r, "headers", None) or {}
            for k in h:
                ks = k.decode() if isinstance(k, bytes) else str(k)
                if ks.lower() == "content-length":
                    v = h[k]
                    expected = int(v.decode() if isinstance(v, bytes) else v)
                    break
        except Exception:
            expected = 0
        with open(tmp_path, "wb") as f:
            while True:
                feed_wdt()
                try:
                    chunk = r.raw.read(512)
                except Exception:
                    break          # timeout yoki ulanish yopildi = oqim tugadi
                if not chunk:
                    break
                f.write(chunk)
                total += len(chunk)
        print("[OTA] yuklandi:", total, "bayt")
    except Exception as e:
        print("[OTA] yuklab olishda xato:", e)
    finally:
        try:
            if r is not None:
                r.close()
        except Exception:
            pass
        gc.collect()

    # Yaxlitlik tekshiruvi. Yarim yuklangan fayl o'rnatilsa qurilma butunlay
    # ishlamay qolardi, shuning uchun uch shart ham bajarilishi kerak:
    #   1) fayl .mpy sehrli belgisi bilan boshlanadi ('M')
    #   2) diskdagi hajm yuklab olingan hajmga teng (yozish to'liq tugagan)
    #   3) server aytgan hajmga teng (oqim yarmida uzilmagan)
    valid = False
    if total > 1000:
        try:
            with open(tmp_path, "rb") as f:
                head = f.read(2)
            size = os.stat(tmp_path)[6]
            valid = (len(head) == 2 and head[0] == 0x4D and size == total)
            if valid and expected <= 0:
                # Hajmni bilmasak, yarim yuklangan faylni to'liqdan ajrata
                # olmaymiz. Bunday holatda YANGILAMAYMIZ - ishlab turgan
                # qurilmani buzgandan ko'ra eski kod bilan qolgan yaxshi.
                print("[OTA] server fayl hajmini aytmadi - yangilash bekor qilindi")
                valid = False
            elif valid:
                valid = (total == expected)
        except Exception:
            valid = False

    if not valid:
        print("[OTA] fayl to'liq emas yoki noto'g'ri -", APP_FILE, "tegilmadi")
        try:
            os.remove(tmp_path)
        except OSError:
            pass
        return False

    if _files_identical(tmp_path, APP_FILE):
        try:
            os.remove(tmp_path)
        except OSError:
            pass
        print("[OTA] o'zgarish yo'q")
        return False

    # ORQAGA QAYTISH HIMOYASI: joriy (ishlayotgani aniq) kod zaxiraga olinadi va
    # "hali tasdiqlanmagan" belgisi qo'yiladi. Agar yangi kod barqaror ishlamasa
    # (qotib qolsa, WDT qayta yuklasa), keyingi yoqilishda ESKI VERSIYA O'ZI
    # TIKLANADI. Busiz nosoz yangilanish uch zavodni ham birdan o'ldirishi mumkin
    # va har biriga borib qo'lda tuzatishga to'g'ri kelardi.
    try:
        _copy_file(APP_FILE, OTA_PREV_FILE)
        _atomic_write(OTA_PENDING_FILE, "1")
    except Exception as e:
        print("[OTA] zaxira olinmadi, yangilash bekor qilindi:", e)
        _safe_remove(tmp_path)
        return False

    _replace(tmp_path, APP_FILE)
    print("[OTA] yangi kod o'rnatildi, qayta yuklanmoqda...")
    time.sleep(1)
    qayta_yukla()
def handle_ota_rollback():
    """Yoqilishda chaqiriladi. Yangi OTA kodiga bir necha yoqilish imkoni
    beriladi; shuncha urinishdan keyin ham barqarorlik tasdiqlanmasa, eski
    versiya tiklanadi.

    Belgidagi son = yangi kod bilan nechinchi marta yoqilgani. Buni sanamasak,
    yangi kod BIRINCHI yoqilishdayoq orqaga qaytarilib, hech qachon ishlay
    olmagan bo'lardi."""
    if not _exists(OTA_PENDING_FILE):
        return
    if not _exists(OTA_PREV_FILE):
        _safe_remove(OTA_PENDING_FILE)
        return

    try:
        with open(OTA_PENDING_FILE) as f:
            attempts = int(f.read().strip())
    except (OSError, ValueError):
        attempts = 0

    if attempts < OTA_MAX_BOOT_ATTEMPTS:
        try:
            _atomic_write(OTA_PENDING_FILE, str(attempts + 1))
        except Exception:
            pass
        print("[OTA] yangi kod sinovda ({}/{}-yoqilish)".format(
            attempts + 1, OTA_MAX_BOOT_ATTEMPTS))
        return

    print("[OTA] yangi kod {} marta barqaror ishlamadi - ESKI VERSIYA tiklanmoqda".format(attempts))
    _safe_remove(OTA_PENDING_FILE)
    try:
        _copy_file(OTA_PREV_FILE, APP_FILE)
        time.sleep(1)
        qayta_yukla()
    except Exception as e:
        print("[OTA] orqaga qaytishda xato:", e)


def confirm_ota_stable():
    """Yangi kod yetarli vaqt muammosiz ishladi - belgi olib tashlanadi."""
    if _exists(OTA_PENDING_FILE):
        _safe_remove(OTA_PENDING_FILE)
        print("[OTA] yangi kod barqaror deb tasdiqlandi")


# ---------------------------------------------------------------------------
# MQTT (SSL) - HiveMQ Cloud
# ---------------------------------------------------------------------------

# Motosoatni masofadan to'g'rilash (qurilma almashtirilganda hisoblagich
# eskisidan davom etishi uchun). Callback motosec ga yeta olmaydi - qiymat shu
# yerda kutadi va main() keyingi aylanishda qo'llaydi.
_motosoat_buyruq = None


def _motosoat_buyrugi(matn):
    global _motosoat_buyruq
    try:
        _motosoat_buyruq = _hours_text_to_sec(matn.strip())
        print("[MOTOSOAT] buyruq qabul qilindi:", matn.strip())
    except Exception as e:
        print("[MOTOSOAT] noto'g'ri qiymat:", matn, e)


def mqtt_message_callback(topic, msg):
    global amp_threshold
    try:
        t = topic.decode() if isinstance(topic, bytes) else topic
        cmd = (msg.decode("utf-8", "ignore") if isinstance(msg, bytes) else str(msg)).strip()
    except Exception:
        return
    if t != MQTT_COMMAND_TOPIC:
        return

    print("[MQTT] buyruq:", cmd)
    if cmd == "CHECK_UPDATE":
        try:
            check_for_update()
        except Exception as e:
            print("[OTA] xato:", e)
    elif cmd == "REBOOT":
        print("[MQTT] masofadan qayta yuklash")
        time.sleep(1)
        qayta_yukla()
    elif cmd.startswith("SET_THRESHOLD|"):
        try:
            value = float(cmd.split("|", 1)[1])
            amp_threshold = value
            save_threshold(value)
            print("[THRESHOLD] yangi chegara:", value)
        except Exception as e:
            print("[THRESHOLD] xato:", e)
    elif cmd.startswith("SET_MOTOSOAT|"):
        _motosoat_buyrugi(cmd.split("|", 1)[1])
    elif cmd.startswith("ADD_WIFI|"):
        try:
            _, ssid, password = cmd.split("|", 2)
            add_wifi_extra(ssid, password)
            # Tasdiq serverga (voqealar ro'yxatida ko'rinadi) - parolsiz
            queue_event("WIFI_ADD", load_motosec(), "ssid=" + ssid.strip())
        except Exception as e:
            print("[WIFI] ADD_WIFI xato:", e)


# ---------------------------------------------------------------------------
# MQTT WebSocket orqali (443) - WS-BLOCK-BEGIN
# ---------------------------------------------------------------------------
# NIMA UCHUN: 2026-10-19 sinovlari - O'zbekistondan nostandart portdagi TLS
# (HiveMQ 8883, Railway TCP proxy) beqaror: ulanish o'rnatilib uzilib turadi,
# xabarlar qaytmaydi. 443 port (oddiy HTTPS) esa 15/15 ishladi va 3 daqiqalik
# sinovda bir marta ham uzilmadi. Shu sabab o'z brokerimizga Railway HTTPS
# domeni orqali WebSocket bilan ulanamiz.
#
# QANDAY: umqtt.simple faqat self.sock.write()/read()/setblocking() ni
# ishlatadi. WSStream shu uchtasini WebSocket ramkalari bilan bajaradi, shuning
# uchun publish/subscribe/check_msg o'zgarmasdan ishlayveradi.

WS_PATH = b"/mqtt"


def _ws_mask(data):
    mask = os.urandom(4)
    body = bytearray(data)
    for i in range(len(body)):
        body[i] ^= mask[i & 3]
    return mask, body


class WSStream:
    def __init__(self, tls):
        self.raw = tls          # net_write_ready() poll() ni shu soketga qiladi
        self._buf = b""
        self._nb = False

    def setblocking(self, flag):
        # TLS soketiga UZATILMAYDI: ESP32'da setblocking(True) vaqt chegarasini
        # bekor qiladi. Bloklanmaydigan o'qish poll() orqali qilinadi.
        self._nb = not flag

    def settimeout(self, t):
        self.raw.settimeout(t)

    def _send(self, data):
        mv = memoryview(data)
        while len(mv):
            n = self.raw.write(mv)
            if not n:
                raise OSError("ws: yozib bo'lmadi")
            mv = mv[n:]

    def _frame_out(self, op, data):
        if isinstance(data, str):           # umqtt client_id/login'ni str holida yozadi
            data = data.encode()
        ln = len(data)
        if ln < 126:
            hdr = bytearray((op, 0x80 | ln))
        else:
            hdr = bytearray((op, 0xFE, ln >> 8, ln & 0xFF))
        mask, body = _ws_mask(data)
        self._send(hdr + mask + body)

    def write(self, data, n=None):
        if n is not None:
            data = data[:n]
        self._frame_out(0x82, data)
        return len(data)

    def _rx(self, n):
        out = b""
        while len(out) < n:
            b = self.raw.read(n - len(out))
            if not b:
                raise OSError("ws: ulanish yopildi")
            out += b
        return out

    def _frame_in(self):
        h = self._rx(2)
        op = h[0] & 0x0F
        ln = h[1] & 0x7F
        if ln == 126:
            ln = struct.unpack("!H", self._rx(2))[0]
        elif ln == 127:
            ln = struct.unpack("!Q", self._rx(8))[0]
        mask = self._rx(4) if h[1] & 0x80 else None
        data = self._rx(ln) if ln else b""
        if mask:
            data = bytes(bytearray(data[i] ^ mask[i & 3] for i in range(ln)))
        if op in (0, 1, 2):
            self._buf += data
        elif op == 8:
            raise OSError("ws: server ulanishni yopdi")
        elif op == 9:
            self._frame_out(0x8A, data)      # ping -> pong

    def _readable(self):
        try:
            p = select.poll()
            p.register(self.raw, select.POLLIN)
            return bool(p.poll(0))
        except Exception:
            return True

    def read(self, n):
        if self._nb and not self._buf:
            if not self._readable():
                return None
            # Kelgan ramka ping/pong bo'lishi mumkin - unda MQTT ma'lumoti yo'q.
            # Keyingisini kutib qolmaymiz: aks holda 15 s timeout -> xato ->
            # ulanish yopiladi (2026-10-19: har ~5 daqiqada shunday bo'lgan).
            self._frame_in()
            if not self._buf:
                return None
        while len(self._buf) < n:
            self._frame_in()
        out = self._buf[:n]
        self._buf = self._buf[n:]
        return out

    def close(self):
        try:
            self._frame_out(0x88, b"")
        except Exception:
            pass
        self.raw.close()


class WSMQTTClient(MQTTClient):
    """umqtt.simple MQTTClient, faqat ulanish WebSocket (wss://) orqali."""

    def connect(self, clean_session=True, timeout=None):
        if self.sock:
            try:
                self.sock.close()
            except Exception:
                pass
            self.sock = None
        raw = socket.socket()
        raw.settimeout(timeout or SOCKET_TIMEOUT_S)
        raw.connect(socket.getaddrinfo(self.server, self.port)[0][-1])
        tls = ssl.wrap_socket(raw, server_hostname=self.server, cert_reqs=ssl.CERT_NONE)
        host = self.server.encode() if isinstance(self.server, str) else self.server
        key = binascii.b2a_base64(os.urandom(16)).strip()
        ws = WSStream(tls)
        ws._send(b"GET " + WS_PATH + b" HTTP/1.1\r\nHost: " + host +
                 b"\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                 b"Sec-WebSocket-Key: " + key +
                 b"\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: mqtt\r\n\r\n")
        resp = b""
        while not resp.endswith(b"\r\n\r\n"):
            resp += ws._rx(1)
            if len(resp) > 2048:
                break
        if b" 101 " not in resp.split(b"\r\n", 1)[0]:
            tls.close()
            raise OSError("ws: upgrade rad etildi: " + resp.split(b"\r\n", 1)[0].decode())
        self.sock = ws
        # Quyidagi - umqtt.simple connect() dagi CONNECT paketi (o'zgarishsiz).
        premsg = bytearray(b"\x10\0\0\0\0\0")
        msg = bytearray(b"\x04MQTT\x04\x02\0\0")
        sz = 10 + 2 + len(self.client_id)
        msg[6] = clean_session << 1
        if self.user:
            sz += 2 + len(self.user) + 2 + len(self.pswd)
            msg[6] |= 0xC0
        if self.keepalive:
            msg[7] |= self.keepalive >> 8
            msg[8] |= self.keepalive & 0x00FF
        i = 1
        while sz > 0x7F:
            premsg[i] = (sz & 0x7F) | 0x80
            sz >>= 7
            i += 1
        premsg[i] = sz
        self.sock.write(premsg, i + 2)
        self.sock.write(msg)
        self._send_str(self.client_id)
        if self.user:
            self._send_str(self.user)
            self._send_str(self.pswd)
        resp = self.sock.read(4)
        if resp and len(resp) > 3 and resp[0] == 0x20 and resp[1] == 0x02 and not resp[3]:
            return resp[2] & 1
        raise OSError("mqtt: CONNACK rad etildi: " + str(resp))
# WS-BLOCK-END


_broker_idx = 0         # 0 - o'z brokerimiz, 1 - mqtt_config.json dagisi
_broker_fails = 0
_fallback_since = 0     # zaxira brokerga qachon o'tilgan (uptime_s)


def mqtt_connect():
    global _broker_idx, _broker_fails, _fallback_since
    if not CONFIG_OK:
        raise RuntimeError("mqtt_config.json yo'q/buzuq - MQTT ishlamaydi")
    brokers = ((OWN_BROKER, OWN_PORT), (MQTT_BROKER, MQTT_PORT))
    host, port = brokers[_broker_idx]
    try:
        client = _mqtt_connect_to(host, port)
    except Exception:
        _broker_fails += 1
        if _broker_fails >= BROKER_SWITCH_AFTER_FAILS:
            _broker_fails = 0
            _broker_idx = 1 - _broker_idx
            _fallback_since = uptime_s()
            print("[MQTT] boshqa brokerga o'tiladi:", brokers[_broker_idx][0])
        raise
    _broker_fails = 0
    return client


def maybe_return_to_primary(client):
    """Zaxira brokerda PRIMARY_RETRY_S dan ko'p turgan bo'lsa ulanish yopiladi
    va keyingi ulanish o'z brokerimizga BIR MARTA sinaladi: o'xshamasa,
    _broker_fails chegarada turgani uchun darhol zaxiraga qaytiladi."""
    global _broker_idx, _broker_fails, _fallback_since
    if client is None or _broker_idx != 1:
        return client
    if uptime_s() - _fallback_since < PRIMARY_RETRY_S:
        return client
    print("[MQTT] zaxira brokerda uzoq qolindi - o'z brokerga qayta urinilmoqda")
    _broker_idx = 0
    _broker_fails = BROKER_SWITCH_AFTER_FAILS - 1
    _fallback_since = uptime_s()
    return mqtt_close(client)


def publish_event(client, out):
    """ON/OFF voqeasi. O'z brokerda QoS 1: broker PUBACK bilan tasdiqlamaguncha
    publish xato beradi va voqea navbatda qoladi (keyin qayta yuboriladi).
    2026-10-31 zavod3 ning ON voqeasi QoS 0 bilan yarim uzilgan ulanishga
    ketib yo'qolgan edi. Takroriy voqeani server o'tkazib yuboradi.
    HiveMQ (oddiy umqtt TLS soketi) da QoS 0 qoladi: u yerda setblocking(True)
    vaqt chegarasini bekor qiladi va PUBACK kutish abadiy qotib qolishi mumkin;
    WSStream esa o'qishni TLS soketining o'z vaqt chegarasi bilan qiladi."""
    if isinstance(client, WSMQTTClient):
        client.publish(MQTT_EVENTS_TOPIC, out, qos=1)
    else:
        client.publish(MQTT_EVENTS_TOPIC, out)


def _mqtt_connect_to(host, port):
    gc.collect()  # SSL handshake uchun maksimal bo'sh xotira
    if host == OWN_BROKER:
        client = WSMQTTClient(
            client_id=MQTT_CLIENT_ID,
            server=host,
            port=port,
            user=MQTT_USER,
            password=MQTT_PASSWORD,
            keepalive=MQTT_KEEPALIVE,
        )
    else:
        client = MQTTClient(
            client_id=MQTT_CLIENT_ID,
            server=host,
            port=port,
            user=MQTT_USER,
            password=MQTT_PASSWORD,
            keepalive=MQTT_KEEPALIVE,
            ssl=True,
            ssl_params={"server_hostname": host, "cert_reqs": ssl.CERT_NONE},
        )
    client.set_callback(mqtt_message_callback)
    # Ulanish (TCP + SSL) bosqichiga aniq vaqt chegarasi. Yangi umqtt
    # kutubxonalari buni qo'llab-quvvatlaydi; eskilarida bu parametr yo'q,
    # shuning uchun xatoga tushsa oddiy usulda ulanadi.
    try:
        client.connect(timeout=SOCKET_TIMEOUT_S)
    except TypeError:
        client.connect()
    restore_socket_timeout(client)      # o'rnatilgan ulanishga chegara qo'yiladi
    client.subscribe(MQTT_COMMAND_TOPIC)
    restore_socket_timeout(client)
    print("[MQTT] ulandi:", host)
    return client


def mqtt_close(client):
    if client is None:
        return None
    try:
        client.disconnect()
    except Exception:
        pass
    try:
        client.sock.close()
    except Exception:
        pass
    return None


def mqtt_publish(client, topic, payload):
    """Bitta urinish. Muvaffaqiyatsiz bo'lsa ulanish yopiladi va None qaytadi -
    asosiy tsikl keyingi safar o'zi qayta ulanadi (bu yerda kutib turmaydi)."""
    if client is None:
        return None
    if not net_write_ready(client):
        print("[MQTT] soket yozishga tayyor emas - o'lik ulanish yopildi")
        return mqtt_close(client)
    try:
        client.publish(topic, payload)
        restore_socket_timeout(client)
        return client
    except Exception as e:
        print("[MQTT] yuborishda xato:", e)
        return mqtt_close(client)


# ---------------------------------------------------------------------------
# VOQEALAR NAVBATI (internet yo'q paytda ham saqlanadi)
# ---------------------------------------------------------------------------

def _queue_line_count():
    n = 0
    try:
        with open(EVENTS_QUEUE_FILE) as f:
            for _ in f:
                n += 1
    except OSError:
        pass
    return n


_boot_ticks = time.ticks_ms()


def uptime_s():
    return time.ticks_diff(time.ticks_ms(), _boot_ticks) // 1000


def _next_boot_id():
    """Har yoqilishda oshib boradigan raqam. Oflayn voqea QAYSI yoqilishda
    yozilganini bilish uchun kerak: qurilma qayta yuklangan bo'lsa, 'necha
    soniya oldin' hisobi ma'nosini yo'qotadi (uptime noldan boshlanadi)."""
    try:
        with open(BOOT_ID_FILE) as f:
            n = int(f.read().strip())
    except (OSError, ValueError):
        n = 0
    n = (n + 1) % 1000000
    try:
        _atomic_write(BOOT_ID_FILE, str(n))
    except Exception:
        pass
    return n


BOOT_ID = _next_boot_id()


def queue_event(event_type, motosec, extra=None):
    # Agar NTP hali sozlanmagan bo'lsa (internetsiz yonganda), haqiqiy sana
    # ma'lum emas. Bunday paytda vaqt o'rniga MANFIY "uptime belgisi" yoziladi.
    # Yuborish paytida (vaqt allaqachon sozlangan bo'ladi) u haqiqiy sanaga
    # aylantiriladi - shunday qilib oflayn voqealar ham to'g'ri vaqtga tushadi.
    # extra - qo'shimcha "kalit=qiymat" maydoni (masalan BOOT uchun "rc=3").
    # Server faqat dastlabki 4 maydonni o'qiydi, qolgani eski logger'ni buzmaydi.
    if time_is_valid():
        line = "EVENT|{}|{}|{}".format(
            int(time.time() + UNIX_EPOCH_OFFSET), event_type, hours_text(motosec))
        if extra:
            line += "|" + extra
    else:
        # 5-maydon: yoqilish raqami. Yuborishda shu raqam joriy yoqilishga
        # mos kelsa, aniq vaqt hisoblanadi; mos kelmasa (orada qayta yuklangan)
        # aniq vaqtni bilib bo'lmaydi - internet qaytgan payt taxminan olinadi.
        line = "EVENT|{}|{}|{}|{}".format(-uptime_s(), event_type, hours_text(motosec), BOOT_ID)
        if extra:
            line += "|" + extra
    try:
        if _queue_line_count() >= EVENTS_QUEUE_MAX_LINES:
            print("[EVENT] navbat to'ldi, eng eskilari tashlab yuborildi")
            _trim_queue(EVENTS_QUEUE_MAX_LINES // 2)
        with open(EVENTS_QUEUE_FILE, "a") as f:
            f.write(line + "\n")
        print("[EVENT] navbatga qo'shildi:", line)
    except Exception as e:
        print("[EVENT] navbatga yozishda xato:", e)


def _trim_queue(keep_last):
    """Eng oxirgi keep_last qatorni qoldiradi (RAM'ni to'ldirmasdan)."""
    total = _queue_line_count()
    skip = max(0, total - keep_last)
    tmp = EVENTS_QUEUE_FILE + ".tmp"
    try:
        with open(EVENTS_QUEUE_FILE) as src, open(tmp, "w") as dst:
            i = 0
            for line in src:
                if i >= skip:
                    dst.write(line)
                i += 1
        _replace(tmp, EVENTS_QUEUE_FILE)
    except Exception:
        pass


def _resolve_event_time(line):
    """Manfiy vaqtli (oflayn yozilgan) voqeani haqiqiy sanaga aylantiradi.
    Vaqt hali sozlanmagan bo'lsa None qaytaradi - voqea navbatda qoladi."""
    try:
        parts = line.split("|")
        ts = int(parts[1])
    except Exception:
        return line          # tushunarsiz qator - o'z holicha yuboriladi
    if ts >= 0:
        return line
    if not time_is_valid():
        # Zavod tarmog'i NTP'ni (UDP 123) bloklab qo'ygan bo'lishi mumkin -
        # bunda vaqt HECH QACHON to'g'rilanmaydi. Agar shu holat davom etsa,
        # voqealar navbatda abadiy qolib, 500 taga yetgach eskisi o'chib
        # ketardi - ya'ni JIMGINA yo'qolardi. Shu sabab uzoq kutgandan keyin
        # vaqtsiz yuboriladi: server o'z soati bilan belgilaydi.
        if uptime_s() < NTP_GIVEUP_S:
            return None      # hali NTP tuzalishi mumkin - kutamiz
        parts[1] = "0"       # "vaqt noma'lum" belgisi; serverda to'ldiriladi
        return "|".join(parts[:4] + parts[5:])

    same_boot = False
    if len(parts) >= 5:
        try:
            same_boot = (int(parts[4]) == BOOT_ID)
        except Exception:
            same_boot = False

    if same_boot:
        age = uptime_s() + ts        # ts manfiy: yozilganidan beri o'tgan vaqt
        if age < 0:
            age = 0
    else:
        # Orada qayta yuklangan: qurilmada soat yo'q, u o'chiq turgan vaqtni
        # bilolmaydi. Lekin bitta narsa ANIQ - voqea joriy yoqilishdan OLDIN
        # bo'lgan. Shuning uchun "hozir" emas, "shu yoqilish boshlangan payt"
        # olinadi: bu xatoni kamaytiradi va hech qachon kelajakka surmaydi.
        age = uptime_s()

    parts[1] = str(int(time.time() + UNIX_EPOCH_OFFSET) - age)
    # 5-maydon (yoqilish raqami) yuborilmaydi, undan keyingilari (extra) qoladi
    return "|".join(parts[:4] + parts[5:])


def flush_event_queue(client):
    """Navbatdagi voqealarni yuboradi. Fayl RAM'ga TO'LIQ o'qilmaydi -
    qatorma-qator o'qiladi (eski readlines() versiyasi MemoryError berardi)."""
    try:
        os.stat(EVENTS_QUEUE_FILE)
    except OSError:
        return client  # navbat bo'sh

    if client is None:
        return client  # ulanish yo'q - keyingi safar

    # Vaqt hali noma'lum bo'lsa, navbatni yuborishdan OLDIN soat tiklanadi.
    # HAQIQIY QURILMADA KUZATILGAN: qayta yoqilgandan keyin internet 5 soat
    # yo'q bo'lgan; navbat soatdan OLDIN yuborilgani uchun uchala voqea
    # "vaqtsiz" ketgan va serverda QABUL QILINGAN lahza (02:40) bilan
    # yozilgan - aslida ular 21:31 da sodir bo'lgan edi.
    # Bu yerda ulanish bor (client mavjud), demak NTP ham yetib borishi kerak.
    if not time_is_valid():
        sync_time()

    sent = 0
    kept = 0                 # navbatda QOLDIRILGAN qatorlar soni
    failed = False
    tmp = EVENTS_QUEUE_FILE + ".tmp"
    try:
        with open(EVENTS_QUEUE_FILE) as src, open(tmp, "w") as dst:
            for line in src:
                line = line.strip()
                if not line:
                    continue
                if failed:
                    dst.write(line + "\n")   # qolganlari saqlanadi
                    kept += 1
                    continue
                feed_wdt()
                out = _resolve_event_time(line)
                if out is None:
                    dst.write(line + "\n")   # vaqt hali noma'lum - keyinroq
                    kept += 1
                    continue
                try:
                    if not net_write_ready(client):
                        raise OSError("soket yozishga tayyor emas")
                    publish_event(client, out)
                    restore_socket_timeout(client)
                    sent += 1
                except Exception as e:
                    print("[EVENT] yuborishda xato:", e)
                    client = mqtt_close(client)
                    failed = True
                    dst.write(line + "\n")
                    kept += 1
        _replace(tmp, EVENTS_QUEUE_FILE)
        # DIQQAT: faylni faqat HAMMA qator yuborilgan bo'lsa o'chirish mumkin.
        # Avval "xato bo'lmasa o'chir" edi - natijada vaqti hali aniqlanmagan
        # (yuborilmagan) voqealar JIMGINA O'CHIB KETARDI.
        if kept == 0:
            try:
                os.remove(EVENTS_QUEUE_FILE)
            except OSError:
                pass
    except Exception as e:
        print("[EVENT] navbatni qayta yozishda xato:", e)

    if sent:
        print("[EVENT] {} ta voqea yuborildi".format(sent))
    return client


# ---------------------------------------------------------------------------
# SERIAL BUYRUQLAR
# ---------------------------------------------------------------------------
# Poller BIR MARTA yaratiladi. Eski versiya buni sekundiga 20 marta yaratardi -
# bu heap'ni parchalab, vaqt o'tishi bilan xotira muammosiga olib kelardi.

_poller = select.poll()
_poller.register(sys.stdin, select.POLLIN)


def check_serial_commands():
    global amp_threshold
    if not _poller.poll(0):
        return

    line = sys.stdin.readline()
    if not line:
        return
    line = line.strip()
    if not line:
        return

    if line == "SCAN_WIFI":
        try:
            print("WIFI_LIST|" + ",".join(scan_wifi()))
        except Exception as e:
            print("WIFI_LIST_ERROR|" + str(e))

    elif line.startswith("SET_WIFI|"):
        try:
            _, ssid, password = line.split("|", 2)
            set_wifi(ssid, password)
            print("WIFI_SET_OK")
            time.sleep(1)
            qayta_yukla()
        except Exception as e:
            print("WIFI_SET_ERROR|" + str(e))

    elif line == "CHECK_UPDATE":
        try:
            if not check_for_update():
                print("[OTA] yangilanish kerak emas")
        except Exception as e:
            print("[OTA] xato:", e)

    elif line.startswith("SET_THRESHOLD|"):
        try:
            value = float(line.split("|", 1)[1])
            amp_threshold = value
            save_threshold(value)
            print("THRESHOLD_SET_OK|" + str(value))
        except Exception as e:
            print("THRESHOLD_SET_ERROR|" + str(e))

    elif line == "STATUS":
        print("STATUS|{}|thr={}|mem={}|wifi={}|config={}|vaqt={}".format(
            DEVICE, amp_threshold, gc.mem_free(), wifi_is_up(),
            "OK" if CONFIG_OK else "XATO", "OK" if time_is_valid() else "SOZLANMAGAN"))

    elif line.startswith("SET_MOTOSOAT|"):
        _motosoat_buyrugi(line.split("|", 1)[1])

    elif line.startswith("ADD_WIFI|"):
        try:
            _, ssid, password = line.split("|", 2)
            add_wifi_extra(ssid, password)
            print("WIFI_ADD_OK")
        except Exception as e:
            print("WIFI_ADD_ERROR|" + str(e))

    elif line == "REBOOT":
        print("REBOOTING")
        time.sleep(1)
        qayta_yukla()
# ---------------------------------------------------------------------------
# BOOT: QUTQARUV OYNASI
# ---------------------------------------------------------------------------
# MUHIM: ESP32'da WDT bir marta yoqilsa, uni HECH QACHON o'chirib bo'lmaydi.
# Agar kodda xato bo'lsa, qurilma har 60 soniyada qayta yuklanaveradi va
# Thonny hech qachon barqaror ulana olmaydi ("Device is busy" tuzog'i).
# Shu sabab WDT yoqilishidan OLDIN qisqa oyna beriladi: shu vaqt ichida
# serial orqali "SAFE" yozilsa, dastur to'xtaydi va REPL ochiq qoladi.

def boot_safe_window():
    print("[BOOT] {} soniya qutqaruv oynasi - to'xtatish uchun 'SAFE' yozing".format(BOOT_SAFE_WINDOW_S))
    led_set(True)          # yonish paytida chiroq uzluksiz yonadi
    t0 = time.time()
    while time.time() - t0 < BOOT_SAFE_WINDOW_S:
        if _poller.poll(0):
            line = sys.stdin.readline()
            if line and line.strip().upper() == "SAFE":
                print("[BOOT] XAVFSIZ REJIM - dastur to'xtatildi, REPL ochiq")
                return False        # chiroq yonib qoladi = xavfsiz rejim belgisi
        time.sleep(0.1)
    led_set(False)
    return True


# ---------------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------------

def main():
    global wdt, pzem_fail_count, _motosoat_buyruq

    if not boot_safe_window():
        return  # xavfsiz rejim: WDT yoqilmaydi, REPL bilan ishlash mumkin

    soatni_tikla()          # o'zi qayta yuklagan bo'lsa - soat saqlangan qiymatdan
    handle_ota_rollback()   # nosoz OTA'dan keyin eski versiyani tiklaydi

    wdt = WDT(timeout=WDT_TIMEOUT_MS)
    print("[BOOT] WDT yoqildi ({} ms)".format(WDT_TIMEOUT_MS))

    # WiFi'ga bir marta urinamiz, LEKIN ulanmasa ham monitoring boshlanadi.
    # MUHIM: eski kod WiFi ulanmaguncha kutib turardi - ya'ni zavodda internet
    # butunlay yo'q bo'lsa, motosoat UMUMAN sanalmasdi va ON/OFF voqealari
    # yozilmasdi. Holbuki oflayn hisoblash tizimning asosiy vazifasi.
    # Endi tarmoq bo'lmasa ham o'lchash ishlaydi, WiFi fonda tiklanadi.
    try:
        wifi_begin()          # boshlanadi, kutilmaydi - o'lchash darrov ishlaydi
    except Exception as e:
        print("[WIFI] ulanishni boshlab bo'lmadi:", e, "- OFLAYN davom etadi")

    # NTP: vaqt sozlanmasa voqealar noto'g'ri sanaga tushadi. Ulanmasa,
    # tsikl ichida qayta urinib turiladi.
    if wifi_is_up():
        sync_time()

    motosec = load_motosec()           # BUTUN sekund - float emas (yuqoriga qarang)
    last_status = load_last_status()   # reboot'dan keyin soxta voqea yozilmaydi
    now = time.time()
    last_poll = now
    last_publish = 0
    last_save = now
    last_check_msg = now
    last_ota_check = now
    last_wifi_check = now
    last_ntp_retry = now
    last_ntp_resync = now
    boot_mono = uptime_s()             # OTA barqarorligini o'lchash uchun
    saved_motosec = motosec            # flesh'ga keraksiz yozmaslik uchun

    # Yoqilish xabari: Railway'da ko'rinadi. Qurilma tez-tez qayta yuklanayotgan
    # bo'lsa (nosozlik alomati) buni darhol payqash mumkin - avval uch qurilma
    # 6 kun jim turgani sezilmay qolgan edi.
    # rc = machine.reset_cause(): 1 = quvvat yoqildi / kuchlanish tushdi,
    # 2 = dastur o'zi qayta yukladi - machine.reset() (OTA, REBOOT buyrug'i,
    # xato; zavod3 OTA'sida 2026-10-22 kuzatilgan), 3 = WDT (kod qotgan).
    # zavod1 2026-10-21 da 3 marta qayta yuklangan - sababi noma'lum edi.
    try:
        rc = machine.reset_cause()
    except Exception:
        rc = 0
    queue_event("BOOT", motosec, "rc={}".format(rc))

    client = None
    try:
        client = mqtt_connect()
    except Exception as e:
        print("[MQTT] boshlang'ich ulanish xatosi:", e)

    offline_reboots = int(_read_float(OFFLINE_REBOOTS_FILE, 0))
    offline_limit = min(OFFLINE_REBOOT_S * (2 ** min(offline_reboots, 8)), OFFLINE_REBOOT_MAX_S)
    last_online = uptime_s()

    while True:
        feed_wdt()
        check_serial_commands()
        now = time.time()

        # --- Broker bilan aloqa uzoq yo'q -> o'zini qayta yuklash ---
        if client is not None:
            last_online = uptime_s()
            if offline_reboots:
                offline_reboots = 0
                _safe_remove(OFFLINE_REBOOTS_FILE)
        elif uptime_s() - last_online >= offline_limit:
            print("[NET] {} daqiqa broker bilan aloqa yo'q - qayta yuklanmoqda".format(offline_limit // 60))
            if motosec != saved_motosec:
                save_motosec(motosec)
            try:
                _atomic_write(OFFLINE_REBOOTS_FILE, str(offline_reboots + 1))
            except Exception:
                pass
            time.sleep(1)
            qayta_yukla()
        # --- Motosoatni masofadan to'g'rilash (SET_MOTOSOAT) ---
        if _motosoat_buyruq is not None:
            yangi = _motosoat_buyruq
            _motosoat_buyruq = None
            if motosec <= yangi <= motosec + MOTOSOAT_SET_MAX_S:
                print("[MOTOSOAT] {} -> {}".format(hours_text(motosec), hours_text(yangi)))
                motosec = yangi
                if save_motosec(motosec):
                    saved_motosec = motosec
            else:
                print("[MOTOSOAT] rad etildi: {} (joriy {})".format(hours_text(yangi), hours_text(motosec)))

        # WiFi ulanishi FONDA kuzatiladi - bu yerda hech narsa kutilmaydi.
        if wifi_poll():                # endigina ulandi
            last_ntp_retry = 0         # NTP darrov urinsin, 60 soniya kutmasin

        # --- Holat chirog'i ---
        if not wifi_is_up():
            led_update(LED_NO_WIFI)
        elif client is None:
            led_update(LED_NO_SERVER)
        elif pzem_fail_count > 0:
            led_update(LED_NO_SENSOR)
        else:
            led_update(LED_OK)

        # --- Yangi OTA kodi yetarli vaqt ishladi -> "barqaror" deb belgilanadi ---
        if boot_mono is not None and uptime_s() - boot_mono >= OTA_STABLE_AFTER_S:
            boot_mono = None
            confirm_ota_stable()

        # --- Soatni davriy to'g'rilash (ESP32 soati sekin adashadi) ---
        if wifi_is_up() and time_is_valid() and now - last_ntp_resync >= NTP_RESYNC_INTERVAL_S:
            last_ntp_resync = now
            if sync_time():
                now = time.time()
                last_poll = now        # vaqt siljigan bo'lishi mumkin - taymerlar tiklanadi
                last_publish = last_save = last_check_msg = now
                last_wifi_check = last_ntp_retry = now

        # --- WiFi salomatligi ---
        # MUHIM: ishlash paytida WiFi uzilib qolsa (router qayta yuklandi,
        # signal yo'qoldi), eski kod uni HECH QACHON qayta ulamas edi - qurilma
        # abadiy "ko'r" holatda ishlab yuraverardi. Endi davriy tekshiriladi.
        # Ulanish BOSHLANADI va shu yerda tugaydi - natijasi wifi_poll() da
        # kuzatiladi. Shuning uchun PZEM va chiroq bir zum ham to'xtamaydi.
        if (not _wifi_pending) and now - last_wifi_check >= wifi_retry_interval():
            last_wifi_check = now
            if not wifi_is_up():
                print("[WIFI] uzilgan - qayta ulanmoqda (o'lchash to'xtamaydi)")
                client = mqtt_close(client)
                try:
                    wifi_begin()
                except Exception as e:
                    print("[WIFI] ulanishni boshlab bo'lmadi:", e)

        # --- NTP hali sozlanmagan bo'lsa, qayta urinish ---
        if (not time_is_valid()) and wifi_is_up() and now - last_ntp_retry >= NTP_RETRY_INTERVAL_S:
            last_ntp_retry = now
            if sync_time():
                now = time.time()                  # vaqt sakradi - taymerlarni tiklash
                last_poll = now
                last_publish = last_save = last_check_msg = now
                last_wifi_check = last_ntp_retry = now

        # --- MQTT buyruqlarni tekshirish (sekundiga bir marta yetarli) ---
        if client is not None and now - last_check_msg >= CHECK_MSG_INTERVAL_S:
            last_check_msg = now
            try:
                client.check_msg()
                restore_socket_timeout(client)   # qo'shimcha; asosiysi net_write_ready()
            except Exception as e:
                print("[MQTT] xabar tekshirishda xato:", e)
                client = mqtt_close(client)

        # --- PZEM o'qish ---
        if now - last_poll >= POLL_INTERVAL_S:
            # Butun sekundlar farqi: qurilmada time.time() o'zi butun son.
            # int() ikkala tomonda - yig'indi baribir to'liq vaqtga teng bo'ladi.
            dt_raw = int(now) - int(last_poll)
            last_poll = now
            # HIMOYA: vaqt sakrashi (NTP, soat nosozligi) dt'ni ulkan qilib,
            # motosoatni butunlay buzib yuborishi mumkin - u esa flesh'ga
            # saqlanadi, ya'ni xato ABADIY qolardi. Mantiqsiz qiymat rad etiladi.
            if dt_raw < 0 or dt_raw > MAX_SANE_DT_S:
                print("[TIME] mantiqsiz vaqt farqi ({}s) - motosoatga qo'shilmadi".format(dt_raw))
                dt_s = 0
            else:
                dt_s = dt_raw

            if LAMP_MODE:
                # Chiroq rejimi: PZEM yo'q, holat GPIO27 dan. Maydonlar (volt, amp,
                # watt...) logger formatini saqlash uchun nol bilan to'ldiriladi.
                status = "ON" if lamp_is_on() else "OFF"
                if status == "ON":
                    motosec += dt_s
                data_line = "DATA|{}|0.0|0.000|0.0|{}|0|0.0|0.00".format(status, hours_text(motosec))
            else:
                reading = pzem_read()

            if LAMP_MODE:
                pass
            elif reading is None:
                pzem_fail_count += 1
                # Uzoq javobsizlik NORMAL (tunda svet o'chganda) - reboot QILINMAYDI,
                # faqat UART davriy tozalanadi.
                if pzem_fail_count % PZEM_REINIT_AFTER_FAILS == 0:
                    reinit_uart()
                status = "OFF"
                data_line = "DATA|OFF|0.0|0.000|0.0|{}|0|0.0|0.00".format(hours_text(motosec))
            else:
                pzem_fail_count = 0
                status = "ON" if reading["current"] > amp_threshold else "OFF"
                if status == "ON":
                    motosec += dt_s
                data_line = "DATA|{}|{:.1f}|{:.3f}|{:.1f}|{}|{}|{:.1f}|{:.2f}".format(
                    status, reading["voltage"], reading["current"], reading["power"],
                    hours_text(motosec), reading["energy"], reading["freq"], reading["pf"])

            if PRINT_DATA_LINES:
                print(data_line)

            # --- ON/OFF o'zgarishi ---
            if status != last_status:
                queue_event(status, motosec)
                last_status = status
                save_last_status(status)
                # Sikl tugagan payt - motosoatni darhol saqlash (quvvat shu
                # zahoti uzilsa ham oxirgi ish vaqti yo'qolmasin)
                if motosec != saved_motosec:
                    if save_motosec(motosec):
                        saved_motosec = motosec
                client = flush_event_queue(client)

            # --- MQTT'ga yuborish ---
            if now - last_publish >= PUBLISH_INTERVAL_S:
                last_publish = now
                client = maybe_return_to_primary(client)
                if client is None and wifi_is_up():
                    try:
                        client = mqtt_connect()
                    except Exception as e:
                        print("[MQTT] qayta ulanish xatosi:", e)
                client = mqtt_publish(client, MQTT_TOPIC, data_line)

            # --- Motosoatni saqlash + navbatni yuborishga urinish ---
            # Faqat QIYMAT O'ZGARGANDA yoziladi. Drobilka o'chiq turganda
            # motosoat o'zgarmaydi - eski kod baribir har daqiqada yozardi
            # (kuniga 1440 marta), bu yillar davomida flesh xotirani eskirtiradi.
            if now - last_save >= MOTOHOURS_SAVE_INTERVAL_S:
                last_save = now
                if motosec != saved_motosec:
                    if save_motosec(motosec):
                        saved_motosec = motosec
                client = flush_event_queue(client)

            # --- OTA (kuniga bir marta) ---
            if now - last_ota_check >= OTA_CHECK_INTERVAL_S:
                last_ota_check = now
                try:
                    check_for_update()
                except Exception as e:
                    print("[OTA] xato:", e)

            gc.collect()

        time.sleep(0.05)


def run():
    try:
        main()
    except KeyboardInterrupt:
        pass
    except Exception as e:
        # Kutilmagan xato: WDT baribir qayta yuklaydi, lekin sabab ko'rinib qolsin
        print("[FATAL]", e)
        try:
            sys.print_exception(e)
        except Exception:
            pass
        time.sleep(5)
        qayta_yukla()
if __name__ == "__main__":
    run()

# OTA-FAYL-OXIRI  <- bu qatorsiz OTA yangilanishni qabul qilmaydi (yarim fayl himoyasi)
