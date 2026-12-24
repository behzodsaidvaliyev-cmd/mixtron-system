"""
SOLYARKA 1 - zavod 1/2 solyarka bochkasi qoldig'i
ESP32 / MicroPython v1.28.0
A02YYUW (DYP, UART avtomatik) ultratovush datchigi -> masofa -> o'z broker (wss 443) -> logger

Ulanish (3.3 V, rezistorsiz - sensor 3V3 dan oziqlanadi, signal ham 3.3 V):
    qizil  VCC -> ESP32 3V3
    qora   GND -> ESP32 GND
    sariq  RX  -> D19 (rejim: 1 = ishlov berilgan qiymat, 0 = xom qiymat)
    oq     TX  -> D5  (UART2 RX, 9600 8N1)
Sim ranglari DFRobot hujjatidan - sensorning o'zida tekshirilsin.
DIQQAT: sensor 5 V ga ulansa, TX 5 V chiqaradi - unda D5 oldiga
rezistorli bo'luvchi SHART, aks holda ESP32 kuyadi.

Tarmoq, OTA, WebSocket MQTT va navbat qismlari esp32_zavod1/main.py dan
o'zgarishsiz olingan - ular zavodlarda oylab sinalgan. Bu yerda yangi
narsa faqat datchik o'lchovi va uni yuborish.

Qurilma litrni HISOBLAMAYDI - faqat masofani (sm) yuboradi. Bochka
o'lchamlari logger'da (Railway o'zgaruvchilari): o'lchamni o'zgartirish
uchun proshivkaga tegish shart emas.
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
import math
from machine import Pin, WDT, UART
try:
    import esp32
except ImportError:
    esp32 = None

try:
    from umqtt.simple import MQTTClient
except ImportError:
    raise RuntimeError("umqtt.simple topilmadi - mip.install('umqtt.simple')")

# ---------------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------------

DEVICE = "solyarka1"
# Boshqa bochka (masalan zavod 3) uchun nom qurilmadagi device_name.txt faylidan
# olinadi - proshivka bir xil, faqat shu fayl farq qiladi. Fayl yo'q bo'lsa - solyarka1.
try:
    with open("device_name.txt") as _f:
        _n = _f.read().strip()
    if _n:
        DEVICE = _n
except OSError:
    pass

WIFI_CONFIG_FILE = "wifi_config.json"
MQTT_CONFIG_FILE = "mqtt_config.json"   # faqat qurilmada, GitHub'ga hech qachon ketmaydi
EVENTS_QUEUE_FILE = "readings_queue.txt"  # internet yo'q paytdagi o'lchovlar
BOOT_ID_FILE = "boot_id.txt"            # oflayn o'lchov qaysi yoqilishda yozilganini bilish uchun

MQTT_PORT = 8883
OWN_BROKER = "mixtron-broker-production.up.railway.app"   # WebSocket, 443
OWN_PORT = 443
BROKER_SWITCH_AFTER_FAILS = 3
PRIMARY_RETRY_S = 1800
MQTT_KEEPALIVE = 60
MQTT_TOPIC = DEVICE + "/data"
MQTT_COMMAND_TOPIC = DEVICE + "/command"
FW_VERSION = "3.9"                       # masofadan ko'rinadi (STATUS)
WIFI_EXTRA_FILE = "wifi_extra.json"      # zaxira WiFi tarmoqlari [[ssid, parol], ...]
WIFI_EXTRA_MAX = 5
UPD_PENDING_FILE = "upd_pending.txt"     # tasdiqlanmagan kod yangilanishi (yuklovchi app.py ham o'qiydi)

# --- Datchik ---
SENSOR_RX_PIN = 5               # sensor TX (oq) -> ESP32 qabul qiladi
SENSOR_MODE_PIN = 19            # sensor RX (sariq): 1 = ishlov berilgan (barqaror) qiymat
SENSOR_UART_ID = 2
SENSOR_UART_TX_PIN = 17         # ishlatilmaydi (TX2 bo'sh), UART uchun shart
SENSOR_BAUD = 9600
SAMPLE_WINDOW_MS = 1000         # bitta namuna = shu oraliqdagi kadrlar medianasi
SAMPLE_MIN_FRAMES = 2           # ishlov berilgan rejimda kadr 100-300 ms da keladi (3-10 ta)
MIN_CM = 3                      # A02YYUW o'lik zonasi 3 sm
MAX_CM = 450
SAMPLE_INTERVAL_S = 2           # har 2 soniyada bitta namuna
REPORT_INTERVAL_S = 60          # har daqiqada namunalar medianasi yuboriladi
# Sakrashga qarshi: daqiqadagi ~30 namunaning MEDIANASI olinadi. Bitta-ikkita
# devor/ko'pikdan qaytgan xato aks-sado natijaga ta'sir qilmaydi. Logger
# ustidan yana 5 daqiqalik median va yaxlitlash qo'yadi.

CHECK_MSG_INTERVAL_S = 1
MQTT_PING_S = 20        # mobil modemlar jim ulanishni ~30-60 s da uzadi: har 20 s da PINGREQ
TLS_MIN_BLOCK = 40000       # TLS handshake uchun eng kam IDF bo'sh blok (bayt)
WS_IO_TIMEOUT_MS = 15000    # TLS o'qish/yozish/handshake uchun eng ko'p kutish
LOWMEM_REBOOT_AFTER_S = 200  # shundan keyin xotira kam bo'lsa darhol qayta yuklanadi

WIFI_CONNECT_TIMEOUT_S = 15
WIFI_HEALTH_INTERVAL_S = 30
WIFI_RETRY_BACKOFF_S = (30, 60, 300)
WIFI_RADIO_RESET_AFTER_FAILS = 3
OFFLINE_REBOOT_S = 1800
OFFLINE_REBOOT_MAX_S = 6 * 3600
OFFLINE_REBOOTS_FILE = "offline_reboots.txt"
NTP_RETRY_INTERVAL_S = 60
MIN_VALID_TIME_S = 1785000000   # ~2026-07: bundan oldingi vaqt = xato
MAX_VALID_TIME_S = 2082758400   # 2036-01-01: NTP aylanishidan OLDIN

SOCKET_TIMEOUT_S = 15
NET_WRITE_TIMEOUT_MS = 5000
WDT_TIMEOUT_MS = 120000
BOOT_SAFE_WINDOW_S = 5

# Daqiqada bitta qator: 1500 qator = ~25 soat internetsiz ishlash
EVENTS_QUEUE_MAX_LINES = 1500
FLUSH_BUDGET_S = 20          # navbat yuborishga bir siklda ajratiladigan vaqt
PRINT_DATA_LINES = True

LED_ENABLED = True
LED_PIN = 2
LED_ACTIVE_HIGH = True
LED_CYCLE_MS = 3000
LED_BLINK_MS = 300

OTA_ENABLED = True
OTA_URL = "https://raw.githubusercontent.com/behzodsaidvaliyev-cmd/mixtron-system/main/esp32_solyarka/app.mpy"
OTA_CHECK_INTERVAL_S = 86400
APP_FILE = "app.mpy"
OTA_PREV_FILE = "app_prev.mpy"
OTA_PENDING_FILE = "ota_pending.txt"
OTA_STABLE_AFTER_S = 180
OTA_MAX_BOOT_ATTEMPTS = 2

NTP_RESYNC_INTERVAL_S = 86400
NTP_GIVEUP_S = 600

UNIX_EPOCH_OFFSET = 946684800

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
    import usocket
    if usocket is not socket:
        _install_socket_timeout(usocket)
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


def set_wifi(ssid, password):
    _atomic_write(WIFI_CONFIG_FILE, ujson.dumps({"ssid": ssid, "password": password}))
    _safe_remove(OFFLINE_REBOOTS_FILE)      # wifi_begin() aynan shu yangi tarmoqdan boshlasin


def _read_wifi_extra():
    try:
        with open(WIFI_EXTRA_FILE) as f:
            return [[s, p] for s, p in ujson.load(f)]
    except Exception:
        return []


def wifi_networks():
    """[(ssid, parol), ...] - avval asosiy, keyin zaxiralar (takrorsiz)."""
    out = []
    try:
        out.append(load_wifi_config())
    except Exception as e:
        print("[WIFI] wifi_config.json o'qilmadi:", e)
    for s, p in _read_wifi_extra():
        s = s.strip()
        if s and all(s != x for x, _ in out):
            out.append((s, p.strip()))
    return out


def wifi_set_primary(ssid, password):
    """Yangi tarmoq ASOSIY bo'ladi, eskisi zaxiraga tushadi: yangisi ishlamasa
    qurilma o'zi eskisiga o'tadi va aloqasiz qolmaydi."""
    try:
        old = load_wifi_config()
    except Exception:
        old = None
    extra = [x for x in _read_wifi_extra() if x[0] != ssid]
    if old and old[0] != ssid:
        extra.insert(0, [old[0], old[1]])
    _atomic_write(WIFI_EXTRA_FILE, ujson.dumps(extra[:WIFI_EXTRA_MAX]))
    set_wifi(ssid, password)


def wifi_add_extra(ssid, password):
    extra = [x for x in _read_wifi_extra() if x[0] != ssid]
    extra.insert(0, [ssid, password])
    _atomic_write(WIFI_EXTRA_FILE, ujson.dumps(extra[:WIFI_EXTRA_MAX]))


def wifi_del_extra(ssid):
    extra = _read_wifi_extra()
    rest = [x for x in extra if x[0] != ssid]
    if len(rest) == len(extra):
        return False
    _atomic_write(WIFI_EXTRA_FILE, ujson.dumps(rest))
    return True


def _replace(src, dst):
    """src -> dst ko'chirish, dst mavjud bo'lsa ham.
    MUHIM: littlefs'da os.rename mavjud faylni bosib yozadi, lekin FAT bilan
    formatlangan qurilmada XATO beradi. Bunga tayanib qolsak, motosoat/holat
    saqlash JIMGINA ishlamay qolishi mumkin edi."""
    try:
        os.rename(src, dst)
        return
    except OSError:
        # Manba yo'q bo'lsa xato SHU yerda chiqadi: aks holda pastda mavjud
        # dst o'chirilib, asl nusxa ham yo'qolardi (Codex #09).
        os.stat(src)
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


def _read_int(path):
    """Fayldagi butun son; fayl yo'q yoki buzilgan bo'lsa 0."""
    try:
        with open(path) as f:
            return int(f.read().strip())
    except (OSError, ValueError):
        return 0

# Konfig buzilgan/yo'q bo'lsa ham dastur ISHGA TUSHISHI kerak (zavod kodidagidek).
CONFIG_OK = True
try:
    MQTT_BROKER, MQTT_USER, MQTT_PASSWORD = load_mqtt_config()
except Exception as _e:
    CONFIG_OK = False
    MQTT_BROKER, MQTT_USER, MQTT_PASSWORD = "", "", ""
    print("[CONFIG] mqtt_config.json o'qilmadi:", _e)

MQTT_CLIENT_ID = "esp32-" + DEVICE + "-" + "".join("{:02x}".format(d) for d in machine.unique_id())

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
#   4 marta  - datchik ishonchli javob bermayapti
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
    tarmoqlar = wifi_networks()
    if not tarmoqlar:
        _wifi_pending = False
        print("[WIFI] saqlangan tarmoq yo'q")
        return False
    # Ketma-ket muvaffaqiyatsiz urinishlarda navbat bilan keyingi tarmoq sinaladi.
    # WiFi bor, lekin internet yo'q bo'lsa plata OFFLINE_REBOOT_S dan keyin qayta
    # yonadi va shunda ham KEYINGI tarmoqdan boshlaydi: aks holda masofadan
    # yozilgan internetsiz tarmoqda abadiy qolardi (24.12 simulyatsiyada isbotlangan).
    ssid, password = tarmoqlar[(_wifi_fails + _read_int(OFFLINE_REBOOTS_FILE)) % len(tarmoqlar)]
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
    return WIFI_RETRY_BACKOFF_S[min(_wifi_fails, 3) - 1]


def wifi_is_up():
    try:
        return network.WLAN(network.STA_IF).isconnected()
    except Exception:
        return False


_soat_ok = 0             # 2 - NTP/HTTP shu yoqilishda tasdiqladi, 1 - tasdiqsiz qabul qilingan
_vaqt_yangi = False      # soat hozirgina to'g'rilandi - main() taymerlarni tiklasin


def time_is_valid():
    """Soatga faqat SHU YOQILISHDA NTP/HTTP tasdiqlagandan keyin ishoniladi.
    Tok uzilsa ESP32 vaqti 2000-yildan boshlanadi - bu darrov ko'rinadi.
    Dasturiy qayta yonishda esa soat davom etadi, lekin o'tgan vaqtni kvars
    emas, ichki RC generator sanaydi (ESP-IDF esp_rtc_get_time_us): 1% xato
    20 kun ishlagan platada ~5 soat beradi. Ilgari bunday soatga ishonilib,
    NTP faqat 24 soatdan keyin so'ralardi va shu paytgacha hamma o'lchov
    noto'g'ri sana bilan ketardi (24.12 simulyatsiyada isbotlangan)."""
    return _soat_ok


def _vaqt_mumkin(t):
    """2026-07 .. 2036 oralig'idan tashqaridagi vaqt ishonchsiz."""
    return MIN_VALID_TIME_S <= t + UNIX_EPOCH_OFFSET <= MAX_VALID_TIME_S


_OYLAR = "janfebmaraprmayjunjulaugsepoctnovdec"


def time_from_http():
    """NTP (UDP 123) to'silgan bo'lsa soatni o'z brokerimiz serverining oddiy
    HTTP (80-port, TLS'siz) javobidagi "Date:" sarlavhasidan oladi.
    WebSocket (101) javobida "Date" YO'Q - 24.12 da jonli tekshirilgan, shuning
    uchun alohida so'rov yuboriladi. Aniqlik ~1 s.
    Faqat MQTT kamida bir marta ulangan bo'lsa chaqiriladi: internetsiz WiFi'da
    har DNS so'rovi ~15 s kutadi va har daqiqada o'lchash uchun vaqt qolmasdi."""
    s = None
    try:
        s = socket.socket()
        s.settimeout(5)
        s.connect(socket.getaddrinfo(OWN_BROKER, 80)[0][-1])
        s.send(b"HEAD / HTTP/1.0\r\nHost: " + OWN_BROKER.encode() + b"\r\n\r\n")
        resp = b""
        while b"\r\n\r\n" not in resp and len(resp) < 1024:
            d = s.recv(256)
            if not d:
                break
            resp += d
        for ln in resp.decode().split("\r\n"):
            if ln[:5].lower() != "date:":
                continue
            p = ln[5:].split()                  # Thu, 24 Dec 2026 10:00:00 GMT
            y, mon, d = int(p[3]), _OYLAR.index(p[2][:3].lower()) // 3 + 1, int(p[1])
            hh, mm, ss = [int(x) for x in p[4].split(":")]
            mp = time.mktime((y, mon, d, hh, mm, ss, 0, 0))
            if not _vaqt_mumkin(mp):
                print("[TIME] HTTP vaqti ishonchsiz - rad etildi:", ln)
                return False
            machine.RTC().datetime((y, mon, d, time.localtime(mp)[6], hh, mm, ss, 0))
            print("[TIME] vaqt HTTP orqali olindi (UTC):", time.localtime())
            return True
        print("[TIME] HTTP javobida Date yo'q")
    except Exception as e:
        print("[TIME] HTTP vaqti olinmadi:", e)
    finally:
        if s is not None:
            try:
                s.close()
            except Exception:
                pass
    return False


def sync_time():
    """NTP sinxronizatsiyasi. Vaqt oldinga ham, ORQAGA ham sakrashi mumkin.
    main() dagi taymerlar shu soatda yuradi: ular tiklanmasa, soat 30 daqiqa
    orqaga qaytganda plata 30 daqiqa o'lchamay qo'yardi (24.12 test). Shu
    sabab bu yerda _vaqt_yangi qo'yiladi, taymerlarni main() tiklaydi."""
    global _soat_ok, _vaqt_yangi
    ok = False
    try:
        import ntptime
        from machine import RTC
        rtc = RTC()
        before = rtc.datetime()          # xato vaqt kelsa qaytarish uchun
        ntptime.settime()
        ok = _vaqt_mumkin(time.time())
        print("[TIME] NTP:", time.localtime(), "" if ok else "ISHONCHSIZ - rad etildi")
        if not ok:
            # NTP ishonchsiz javob berdi (masalan 2036 aylanishi). Soatni
            # eski holiga qaytaramiz: noto'g'ri vaqt bilan yozilgan voqealar
            # hisobotni buzadi, vaqtsiz voqea esa keyinroq tiklanadi.
            rtc.datetime(before)
    except Exception as e:
        print("[TIME] NTP xato:", e)
    ok = ok or _mqtt_ok_once and time_from_http()
    if ok:
        _soat_ok = 2
        _vaqt_yangi = True
    return ok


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
# DATCHIK: A02YYUW (UART avtomatik chiqish)
# ---------------------------------------------------------------------------
# Sensor o'zi ~100 ms da bir kadr yuboradi: 0xFF, H, L, SUM
#   masofa_mm = H * 256 + L,  SUM = (0xFF + H + L) & 0xFF
# Bitta kadrga ishonilmaydi: SAMPLE_WINDOW_MS ichidagi kadrlar medianasi =
# namuna; daqiqadagi ~30 namunaning medianasi yuboriladi.

Pin(SENSOR_MODE_PIN, Pin.OUT, value=1)           # 1 = ishlov berilgan qiymat
_uart = UART(SENSOR_UART_ID, baudrate=SENSOR_BAUD, bits=8, parity=None, stop=1,
             rx=SENSOR_RX_PIN, tx=SENSOR_UART_TX_PIN, rxbuf=256)


def _median(vals):
    s = sorted(vals)
    n = len(s)
    m = n // 2
    return s[m] if n % 2 else (s[m - 1] + s[m]) / 2


def parse_frames(buf):
    """Baytlardan kadrlarni ajratadi. (masofa_mm ro'yxati, qolgan baytlar).
    Nazorat yig'indisi mos kelmasa, 1 bayt surilib sinxron qayta qidiriladi."""
    out = []
    i = 0
    n = len(buf)
    while i + 4 <= n:
        if buf[i] != 0xFF:
            i += 1
            continue
        h, l, s = buf[i + 1], buf[i + 2], buf[i + 3]
        if (0xFF + h + l) & 0xFF != s:
            i += 1
            continue
        out.append(h * 256 + l)
        i += 4
    return out, bytes(buf[i:])


def take_sample():
    """Bitta namuna: SAMPLE_WINDOW_MS ichidagi to'g'ri kadrlar medianasi (sm).
    Kadr kam bo'lsa yoki hammasi diapazondan tashqarida - None."""
    try:
        while _uart.any():
            _uart.read()          # eski kadrlarni tashlab yuborish
    except Exception:
        pass
    buf = b""
    vals = []
    t0 = time.ticks_ms()
    while time.ticks_diff(time.ticks_ms(), t0) < SAMPLE_WINDOW_MS:
        try:
            chunk = _uart.read()
        except Exception:
            chunk = None
        if chunk:
            mm, buf = parse_frames(buf + chunk)
            for v in mm:
                cm = v / 10
                if MIN_CM <= cm <= MAX_CM:
                    vals.append(cm)
        time.sleep_ms(20)
    feed_wdt()
    if len(vals) < SAMPLE_MIN_FRAMES:
        return None
    return _median(vals)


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
    machine.reset()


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
        machine.reset()
    except Exception as e:
        print("[OTA] orqaga qaytishda xato:", e)


def confirm_ota_stable():
    """Yangi kod yetarli vaqt muammosiz ishladi - belgi olib tashlanadi."""
    if _exists(OTA_PENDING_FILE):
        _safe_remove(OTA_PENDING_FILE)
        print("[OTA] yangi kod barqaror deb tasdiqlandi")

# ---------------------------------------------------------------------------
# MQTT buyruqlari
# ---------------------------------------------------------------------------

def mqtt_message_callback(topic, msg):
    try:
        t = topic.decode() if isinstance(topic, bytes) else topic
        cmd = (msg.decode("utf-8", "ignore") if isinstance(msg, bytes) else str(msg)).strip()
    except Exception:
        return
    if t != MQTT_COMMAND_TOPIC:
        return
    # PIN, WiFi paroli va fayl bo'laklari logga chiqmasligi uchun faqat buyruq nomi
    if cmd.startswith("K|"):
        print("[MQTT] buyruq: K|***|" + cmd.split("|", 3)[2][:12] if cmd.count("|") >= 2 else "[MQTT] buyruq: K|?")
        remote_command(cmd)
        return
    print("[MQTT] buyruq:", cmd[:40])
    if cmd == "CHECK_UPDATE":
        try:
            check_for_update()
        except Exception as e:
            print("[OTA] xato:", e)
    elif cmd == "REBOOT":
        print("[MQTT] masofadan qayta yuklash")
        time.sleep(1)
        machine.reset()
    elif cmd == "STATUS":
        remote_command(cmd)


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
        self._pend = b""        # yozish paytida soketdan o'qilgan, hali ishlanmagan baytlar
        self._nb = False

    def setblocking(self, flag):
        # TLS soketiga UZATILMAYDI: ESP32'da setblocking(True) vaqt chegarasini
        # bekor qiladi. Bloklanmaydigan o'qish poll() orqali qilinadi.
        self._nb = not flag

    def settimeout(self, t):
        pass                    # TLS soketi bloklanmaydigan; muddat _wait() da

    _zw = 0

    def _wait(self, ev, t0):
        """TLS soketi BLOKLANMAYDIGAN: har o'qish/yozish (va handshake) eng
        ko'pi WS_IO_TIMEOUT_MS kutadi. Bloklanadigan TLS chaqiruvi zaif
        WiFi'da ESP32'da abadiy qotib qolardi (17.12 sinov: handshake, ping,
        PUT paytida) - soket vaqt chegarasi TLS'ga ta'sir qilmaydi."""
        if time.ticks_diff(time.ticks_ms(), t0) > WS_IO_TIMEOUT_MS:
            print("[MQTT] ws vaqt tugadi: ev", ev, "bo'sh yozish", self._zw, "|", _dg())
            raise OSError("ws: vaqt tugadi")
        p = select.poll()
        p.register(self.raw, ev)
        p.poll(50)

    def _send(self, data):
        mv = memoryview(data)
        t0 = time.ticks_ms()
        while len(mv):
            n = self.raw.write(mv)
            if n is None or n == 0:
                self._zw += 1          # hozir yozib bo'lmaydi (yoki handshake)
                # TLS yozish kiruvchi yozuvni (masalan TLS 1.3 sessiya chiptasi)
                # o'qishni kutib qolishi mumkin: kelgan baytlar o'qib olinadi
                # va keyin _rx() ga beriladi. Aks holda 15 s da "vaqt tugadi".
                try:
                    d = self.raw.read(512)
                except OSError:
                    d = None
                if d:
                    self._pend += d
                    continue
                self._wait(select.POLLOUT, t0)
                continue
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
        if self._pend:
            out = self._pend[:n]
            self._pend = self._pend[n:]
        else:
            out = b""
        t0 = time.ticks_ms()
        while len(out) < n:
            b = self.raw.read(n - len(out))
            if b is None:                    # ma'lumot hali kelmagan
                self._wait(select.POLLIN, t0)
                continue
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
            if not self._pend and not self._readable():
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
        self.raw.close()        # xayrlashuv ramkasisiz - sababi mqtt_close() da


class TLSStream(WSStream):
    """Zaxira broker (8883) uchun: o'sha vaqt chegarasi, faqat ramkasiz. Ilgari
    u yerda TLS bloklanadigan edi, shuning uchun o'lchov tasdiqsiz (QoS 0)
    yuborilardi: aloqa javobsiz qolsa, 30 daqiqagacha o'lchov yo'qolardi."""

    def _frame_out(self, op, data):
        self._send(data.encode() if isinstance(data, str) else data)

    def read(self, n):
        if self._nb and not self._pend and not self._readable():
            return None
        return self._rx(n)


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
        # Handshake BLOKLANADIGAN rejimda: bloklanmaydigan handshake sinovda
        # (17.12) xotira xatosini ~10% dan ~60% ga oshirdi. Zaif WiFi'da u
        # qotsa - WDT qutqaradi. Undan keyingi barcha o'qish/yozish esa
        # bloklanmaydigan, vaqt chegarasi bilan (WSStream._wait).
        tls = ssl.wrap_socket(raw, server_hostname=self.server, cert_reqs=ssl.CERT_NONE)
        tls.setblocking(False)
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
        print("[WS] upgrade qabul qilindi")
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


_mqtt_ok_once = False      # shu yoqilishda O'Z brokerimizga kamida bir marta ulandimi


def mqtt_connect():
    global _broker_idx, _broker_fails, _fallback_since, _mqtt_ok_once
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
    if _broker_idx == 0:        # masofaviy boshqaruv faqat O'Z brokerimiz orqali
        _mqtt_ok_once = True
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


def _idf():
    """IDF heap: (jami bo'sh, eng katta bo'sh blok). TLS handshake shu yerdan oladi."""
    try:
        h = esp32.idf_heap_info(esp32.HEAP_DATA)
        return sum(x[1] for x in h), max(x[2] for x in h)
    except Exception:
        return -1, -1


def _dg():
    return "idf {} py bo'sh {}".format(_idf(), gc.mem_free())


TLS_REBOOTS_FILE = "tls_reboots.txt"


def low_mem_reboot(e):
    """TLS handshake xotira topolmadi (ALLOC_FAILED, taxminan har 3-urinishda,
    xotira bir xil bo'lsa ham) yoki heap allaqachon bo'lingan. Muvaffaqiyatsiz
    handshake heap'ni ~23 KB ga tushiradi va bu o'zidan o'tmaydi - faqat
    qayta yuklash tiklaydi (~20 s). Ketma-ket ko'pi 5 marta darhol, keyin
    LOWMEM_REBOOT_AFTER_S dan keyin. Yangi kod sinovda bo'lsa, shu 5 tasi
    sinov urinishi deb SANALMAYDI (hisob qaytariladi): tasodifiy xotira xatosi
    yaxshi kodni orqaga qaytarmasin. 5 tadan keyingilari sanaladi - xotirasi
    umuman yetmaydigan kod baribir eskisiga qaytadi."""
    t = str(e)
    if "xotira kam" not in t and "ALLOC" not in t:
        return
    n = _read_int(TLS_REBOOTS_FILE)
    tez = n < 5
    if tez or uptime_s() >= LOWMEM_REBOOT_AFTER_S:
        print("[MQTT] TLS uchun xotira yo'q - qayta yuklanmoqda")
        try:
            _atomic_write(TLS_REBOOTS_FILE, str(n + 1))
            if tez and _exists(UPD_PENDING_FILE):
                with open(UPD_PENDING_FILE) as f:
                    lines = f.read().split("\n")
                if lines[0].strip() in ("1", "2", "3"):
                    lines[0] = str(int(lines[0]) - 1)
                    _atomic_write(UPD_PENDING_FILE, "\n".join(lines))
        except Exception as e2:
            print("[MQTT] hisob yozilmadi:", e2)
        time.sleep(1)
        machine.reset()


def _mqtt_connect_to(host, port):
    gc.collect()  # SSL handshake uchun maksimal bo'sh xotira
    try:
        _h = esp32.idf_heap_info(esp32.HEAP_DATA)
        print("[MQTT] ulanish oldidan: idf jami", sum(h[1] for h in _h), "katta", max(h[2] for h in _h),
              "| py band", gc.mem_alloc(), "bo'sh", gc.mem_free())
    except Exception:
        pass
    # ~33 KB kerak. Kam bo'lsa handshake xato beradi yoki ABADIY qotadi (WDT) -
    # urinmaymiz: o'lchash davom etadi, oflayn chegarada o'zi qayta yuklanadi.
    if 0 <= _idf()[1] < TLS_MIN_BLOCK:
        raise OSError("TLS uchun xotira kam: {}".format(_idf()[1]))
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
    if host != OWN_BROKER:
        client.sock.setblocking(False)
        client.sock = TLSStream(client.sock)
    restore_socket_timeout(client)      # o'rnatilgan ulanishga chegara qo'yiladi
    client.subscribe(MQTT_COMMAND_TOPIC)
    restore_socket_timeout(client)
    _safe_remove(TLS_REBOOTS_FILE)
    print("[MQTT] ulandi:", host, "|", _dg())
    _reply("ONLINE|{}|fw={}|up={}".format(DEVICE, FW_VERSION, uptime_s()))
    return client


def mqtt_ping(client):
    """Ulanishni tirik tutuvchi PINGREQ (javobini check_msg o'qiydi)."""
    if client is None:
        return None
    if not net_write_ready(client):
        print("[MQTT] soket yozishga tayyor emas - o'lik ulanish yopildi")
        return mqtt_close(client)
    try:
        client.ping()
        return client
    except Exception as e:
        print("[MQTT] ping xatosi:", e)
        return mqtt_close(client)


def mqtt_close(client):
    """Ulanishni DARHOL yopadi, hech narsa yozmaydi. Ilgari avval DISCONNECT
    va yopilish ramkasi yuborilardi: o'lik ulanishda ularning har biri 15 s
    kutib, o'lchashni to'xtatardi, zaxira brokerda (bloklanadigan TLS) esa
    WDT gacha qotardi (24.12 simulyatsiyada isbotlangan). Broker uzilishni
    soket yopilishidan o'zi biladi."""
    if client is not None:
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

def _navbat_tuzat():
    """Navbat faylida matn bo'lmagan bayt bor (flesh buzilgan). Ilgari shundan
    keyin birorta yangi o'lchov yozilmasdi, 3.9 ning birinchi nusxasida esa
    plata har daqiqada qayta yonardi (24.12 simulyatsiyada topilgan). Butun
    qatorlar saqlanadi, buzilganlari tashlanadi. Qatorlar sonini qaytaradi."""
    tmp = EVENTS_QUEUE_FILE + ".tmp"
    n = 0
    with open(EVENTS_QUEUE_FILE, "rb") as src, open(tmp, "wb") as dst:
        try:
            while True:
                feed_wdt()
                line = src.readline(99)      # qator oxiri yo'qolgan bo'lsa ham RAM to'lmaydi
                if not line:
                    break
                if line[:6] == b"LEVEL|" and line[-1] == 10 and min(line[:-1]) > 31 and max(line) < 127:
                    dst.write(line)
                    n += 1
        except OSError:
            pass                             # o'qilmaydigan blok: undan oldingisi saqlanadi
    _replace(tmp, EVENTS_QUEUE_FILE)
    return n


def _queue_line_count():
    n = 0
    try:
        with open(EVENTS_QUEUE_FILE) as f:
            for _ in f:
                n += 1
    except Exception as e:
        if _exists(EVENTS_QUEUE_FILE):
            print("[NAVBAT] fayl buzilgan, tuzatilmoqda:", e)
            n = _navbat_tuzat()
    return n


_up_s = 0                    # yoqilgandan beri o'tgan soniya (jamlanadi)
_up_last = time.ticks_ms()


def uptime_s():
    # ticks_ms ~12.4 kunda aylanadi va ticks_diff faqat yarim davr (~6.2 kun)
    # gacha to'g'ri. Boshlang'ich nuqtaga nisbatan hisoblansa, 6 kundan keyin
    # uptime manfiy bo'lardi (Codex #11). Shuning uchun qisqa farqlar jamlanadi:
    # funksiya har aylanishda chaqiriladi, farq hech qachon yarim davrga yetmaydi.
    global _up_s, _up_last
    d = time.ticks_diff(time.ticks_ms(), _up_last)
    if d >= 1000:
        k = d // 1000
        _up_s += k
        _up_last = time.ticks_add(_up_last, k * 1000)
    return _up_s


def _next_boot_id():
    """Har yoqilishda oshib boradigan raqam. Oflayn voqea QAYSI yoqilishda
    yozilganini bilish uchun kerak: qurilma qayta yuklangan bo'lsa, 'necha
    soniya oldin' hisobi ma'nosini yo'qotadi (uptime noldan boshlanadi)."""
    n = (_read_int(BOOT_ID_FILE) + 1) % 1000000
    try:
        _atomic_write(BOOT_ID_FILE, str(n))
    except Exception:
        pass
    return n


BOOT_ID = _next_boot_id()

def queue_reading(dist, good, total):
    """Daqiqalik o'lchovni navbatga qo'yadi: LEVEL|vaqt|masofa_sm|yaxshi/jami.
    masofa -1 = datchik bu daqiqada ishonchli javob bermadi.
    Vaqt noma'lum bo'lsa (NTP yo'q) - zavod voqealari kabi manfiy uptime +
    yoqilish raqami yoziladi, yuborishda haqiqiy sanaga aylantiriladi."""
    d = "{:.1f}".format(dist) if dist is not None else "-1"
    if time_is_valid():
        line = "LEVEL|{}|{}|{}/{}".format(int(time.time() + UNIX_EPOCH_OFFSET), d, good, total)
    else:
        line = "LEVEL|{}|{}|{}/{}|{}".format(-uptime_s(), d, good, total, BOOT_ID)
    try:
        if _queue_line_count() >= EVENTS_QUEUE_MAX_LINES:
            print("[NAVBAT] to'ldi, eng eskilari tashlab yuborildi")
            _trim_queue(EVENTS_QUEUE_MAX_LINES // 2)
        with open(EVENTS_QUEUE_FILE, "a") as f:
            f.write(line + "\n")
        if PRINT_DATA_LINES:
            print(line)
    except Exception as e:
        print("[NAVBAT] yozishda xato:", e)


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


_boot_anchor = {}      # oldingi yoqilish raqami (str) -> (oxirgi o'lchov unix vaqti, o'shandagi uptime)


def _boot_anchors():
    """Navbatdagi OLDINGI yoqilishlarga tegishli vaqtsiz o'lchovlar uchun
    tayanch nuqtalar. Qurilma o'chiq turgan vaqtni bilmaydi, shuning uchun
    yoqilishlar orasidagi tanaffus 1 s deb olinadi: sanalar biroz oldinga
    siqiladi, lekin tartib saqlanadi, takrorlanmaydi va kelajakka o'tmaydi."""
    sp = {}
    order = []
    try:
        with open(EVENTS_QUEUE_FILE) as f:
            for line in f:
                p = line.strip().split("|")
                try:
                    up = -int(p[1])
                    if up < 0:
                        # Vaqti aniq qator: undan OLDINGI vaqtsiz qatorlar
                        # undan keyingi sanaga tushib qolmasligi kerak.
                        for b in order:
                            if not sp[b][1]:
                                sp[b][1] = -up
                    if up <= 0 or len(p) < 5 or int(p[4]) == BOOT_ID:
                        continue
                except (ValueError, IndexError):
                    continue
                s = sp.get(p[4])
                if s is None:
                    sp[p[4]] = [up, 0]          # eng oxirgi o'lchov, yuqori chegara
                    order.append(p[4])
                elif up > s[0]:
                    s[0] = up
    except OSError:
        return {}
    out = {}
    end = int(time.time() + UNIX_EPOCH_OFFSET) - uptime_s() - 1
    for b in reversed(order):
        mx, keyingi = sp[b]
        if keyingi and end >= keyingi:
            end = keyingi - 1
        out[b] = (end, mx)
        end -= mx + 1            # bu yoqilish 0-soniyasidan ham oldin
    return out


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
    elif len(parts) >= 5 and _boot_anchor.get(parts[4]):
        # Oldingi yoqilish: o'sha yoqilish ichidagi tartib va oraliqlar
        # saqlanadi (Codex #03). Ilgari hammasi bitta vaqt olib, logger
        # (qurilma, vaqt) takror deb ularni tashlab yuborardi.
        end, mx = _boot_anchor[parts[4]]
        parts[1] = str(end - (mx + ts))
        return "|".join(parts[:4] + parts[5:])
    else:
        # Orada qayta yuklangan: qurilmada soat yo'q, u o'chiq turgan vaqtni
        # bilolmaydi. Lekin bitta narsa ANIQ - voqea joriy yoqilishdan OLDIN
        # bo'lgan. Shuning uchun "hozir" emas, "shu yoqilish boshlangan payt"
        # olinadi: bu xatoni kamaytiradi va hech qachon kelajakka surmaydi.
        age = uptime_s()

    parts[1] = str(int(time.time() + UNIX_EPOCH_OFFSET) - age)
    # 5-maydon (yoqilish raqami) yuborilmaydi, undan keyingilari (extra) qoladi
    return "|".join(parts[:4] + parts[5:])


def _navbat_sanala():
    """Vaqtsiz qatorlarga sanani YUBORISHDAN OLDIN faylga yozib qo'yadi.
    Yuborish o'rtasida plata o'chsa, yuborilgan qatorlar qayta yuboriladi:
    sana har safar yangidan hisoblansa, bitta o'lchov ikki xil vaqt bilan
    ikki marta yozilardi. Fayldagi sana o'zgarmas - logger takrorni tashlaydi."""
    with open(EVENTS_QUEUE_FILE) as f:
        for line in f:
            if "|-" in line[:8]:
                break
        else:
            return
    tmp = EVENTS_QUEUE_FILE + ".tmp"
    with open(EVENTS_QUEUE_FILE) as src, open(tmp, "w") as dst:
        for line in src:
            feed_wdt()
            line = line.strip()
            if line:
                dst.write((_resolve_event_time(line) or line) + "\n")
    _replace(tmp, EVENTS_QUEUE_FILE)


def flush_event_queue(client):
    """Navbatdagi o'lchovlarni yuboradi (zavod kodidagi voqealar navbati bilan
    bir xil: qatorma-qator, xato bo'lsa qolganlari saqlanadi)."""
    if not _exists(EVENTS_QUEUE_FILE) or client is None:
        return client
    global _boot_anchor, _soat_ok
    if not time_is_valid():
        # Hech bir manba 10 daqiqada javob bermasa, qayta yonishdan qolgan soat
        # ishlatiladi: aniqligi pastroq, lekin o'lchovlar sanasiz qolmaydi.
        # main() manbani so'rashda davom etadi.
        if not sync_time() and uptime_s() >= NTP_GIVEUP_S and _vaqt_mumkin(time.time()):
            _soat_ok = 1
    valid = time_is_valid()
    _boot_anchor = {}
    if valid:
        try:
            _boot_anchor = _boot_anchors()
            _navbat_sanala()
        except Exception as e:
            print("[NAVBAT] sanalashda xato:", e)
    sent = 0
    kept = 0
    failed = False
    # Bir chaqiruvda ko'pi bilan shuncha soniya yuboriladi (Codex #12): to'la
    # navbat (1500 qator) bir siklda yuborilsa, o'lchash daqiqalab to'xtardi.
    t_end = uptime_s() + FLUSH_BUDGET_S
    tmp = EVENTS_QUEUE_FILE + ".tmp"
    try:
        with open(EVENTS_QUEUE_FILE) as src, open(tmp, "w") as dst:
            for line in src:
                line = line.strip()
                if not line:
                    continue
                if failed or uptime_s() >= t_end:
                    # Vaqt aniq bo'lsa, qolgan qator haqiqiy sana bilan saqlanadi:
                    # keyingi urinishda tayanch nuqta o'zgarsa ham sanasi o'zgarmaydi.
                    feed_wdt()
                    out = _resolve_event_time(line) if valid else None
                    dst.write((out or line) + "\n")
                    kept += 1
                    continue
                feed_wdt()
                out = _resolve_event_time(line)
                if out is None:
                    dst.write(line + "\n")
                    kept += 1
                    continue
                try:
                    if not net_write_ready(client):
                        raise OSError("soket yozishga tayyor emas")
                    # QoS 1: broker tasdiqlamasa qator navbatda qoladi. Takroriy
                    # qatorni logger (qurilma, vaqt) bo'yicha tashlab yuboradi.
                    client.publish(MQTT_TOPIC, out, qos=1)
                    restore_socket_timeout(client)
                    sent += 1
                except Exception as e:
                    print("[NAVBAT] yuborishda xato:", e)
                    client = mqtt_close(client)
                    failed = True
                    dst.write((out if valid else line) + "\n")
                    kept += 1
        _replace(tmp, EVENTS_QUEUE_FILE)
        if kept == 0:
            _safe_remove(EVENTS_QUEUE_FILE)
    except Exception as e:
        print("[NAVBAT] qayta yozishda xato:", e)
    if sent:
        print("[NAVBAT] {} ta o'lchov yuborildi".format(sent))
    return client


# ---------------------------------------------------------------------------
# BOCHKA O'LCHAMLARI (telefondan o'zgartiriladi, PIN bilan)
# ---------------------------------------------------------------------------
# O'lchamlar QURILMADA saqlanadi va logger'ga "CFG|..." bilan yuboriladi -
# shunda telefon sahifasi ham, sayt ham bir xil litr ko'rsatadi. PIN faqat
# qurilmadagi faylda (GitHub'ga ketmaydi). PIN yo'q bo'lsa o'zgartirib bo'lmaydi.

SOZLAMA_FILE = "sozlama.json"
CFG_RESEND_S = 600              # logger qayta ishga tushsa ham o'lcham tez yetib borsin
LITR_QADAM = 10                 # sayt bilan bir xil yaxlitlash
LIVE_SAMPLES = 30               # telefon: oxirgi ~1 daqiqa namunalari medianasi
PIN_MAX_XATO = 5
PIN_QULF_S = 300


def load_sozlama():
    s = {"sensor_sm": 200.0, "litr_sm": 28.65, "sigim": 5730.0, "pin": ""}
    try:
        with open(SOZLAMA_FILE) as f:
            s.update(ujson.load(f))
    except Exception:
        pass
    if s.get("shakl") == "yotiq" and not (s.get("diametr_sm") and s.get("uzunlik_sm")):
        print("[SOZLAMA] yotiq bochkaga diametr_sm va uzunlik_sm kerak")
        s["shakl"] = ""         # aks holda cfg_line() har daqiqada platani qayta yondirardi
    return s


sozlama = load_sozlama()
_cfg_dirty = True               # yoqilganda bir marta yuboriladi
_live = []                      # oxirgi namunalar (sm)
_live_ts = 0                    # oxirgi yaxshi namuna vaqti (uptime_s)
_pin_xato = 0
_pin_qulf_gacha = 0


def yotiq_hajm_l(D, L, h):
    """Yotiq silindr: D diametr, L uzunlik, h suyuqlik balandligi (hammasi sm) -> litr."""
    r = D / 2.0
    if h <= 0:
        return 0.0
    if h >= D:
        h = D
    seg = r * r * math.acos((r - h) / r) - (r - h) * math.sqrt(max(0.0, 2 * r * h - h * h))
    return seg * L / 1000.0


def _sozlama_saqla(yangi):
    """Avval faylga, muvaffaqiyatli bo'lsagina ishlayotgan sozlamaga (Codex #04):
    aks holda xato qaytsa ham RAM'dagi qiymat o'zgarib, qayta yoqilganda eskisi
    qaytardi - ko'rsatkich va fayl bir-biriga mos kelmasdi."""
    cfg = dict(sozlama)
    cfg.update(yangi)
    _atomic_write(SOZLAMA_FILE, ujson.dumps(cfg))
    sozlama.update(yangi)


def litr_hisobla(masofa):
    """(sath_sm, litr, foiz). "tik" bochkada 1 sm sath doim bir xil hajm;
    "yotiq" bochkada hajm sathga nochiziqli (yotiq silindr formulasi)."""
    cap = sozlama["sigim"]
    if sozlama.get("shakl") == "yotiq":
        D = sozlama["diametr_sm"]
        sath = min(max(sozlama["sensor_sm"] - masofa, 0.0), D)
        return (sath,) + _litr_foiz(yotiq_hajm_l(D, sozlama["uzunlik_sm"], sath), cap)
    lpcm = sozlama["litr_sm"]
    sath = sozlama["sensor_sm"] - masofa
    if sath < 0:
        sath = 0.0
    if lpcm > 0 and sath > cap / lpcm:
        sath = cap / lpcm
    return (sath,) + _litr_foiz(sath * lpcm, cap)


def _litr_foiz(hajm, cap):
    """Foiz YAXLITLANMAGAN hajmdan, ikkalasi ham sig'imdan oshmaydi (Codex #16):
    16 l bochkada 16 l -> 20 l ga yaxlitlanib 125% chiqardi."""
    if cap > 0 and hajm > cap:
        hajm = cap
    litr = int(round(hajm / LITR_QADAM)) * LITR_QADAM
    if cap > 0 and litr > cap:
        litr = int(cap)
    foiz = int(round(hajm * 100 / cap)) if cap > 0 else 0
    return litr, min(foiz, 100)


def live_add(s):
    global _live_ts
    # 30 s dan ko'p tanaffus: eski namunalar tashlanadi (Codex #15), aks holda
    # bitta yangi namuna butun eski medianani "yangi" deb qaytarardi.
    if _live and uptime_s() - _live_ts >= 30:
        _live.clear()
    _live.append(s)
    if len(_live) > LIVE_SAMPLES:
        _live.pop(0)
    _live_ts = uptime_s()


def cfg_line():
    t = "CFG|{}|{}|{}".format(sozlama["sensor_sm"], sozlama["litr_sm"], sozlama["sigim"])
    if sozlama.get("shakl") == "yotiq":
        t += "|yotiq|{}|{}".format(sozlama["diametr_sm"], sozlama["uzunlik_sm"])
    return t


# ---------------------------------------------------------------------------
# TELEFON SAHIFASI (http://solyarka.local, shu WiFi ichida)
# ---------------------------------------------------------------------------
# Asosiy tsiklni TO'XTATMAYDI: server soketi bloklanmaydi, har aylanishda
# bitta so'rov qabul qilinadi va darhol yopiladi. Sahifa HTML i flesh'dagi
# sahifa.html faylida - RAM'ga faqat yuborish paytida bo'lak-bo'lak chiqadi.

HTTP_PORT = 80
HOSTNAME = "solyarka"

PAGE_FILE = "sahifa.html"   # telefon sahifasi alohida faylda - RAM'ga faqat bo'lak-bo'lak o'qiladi

_srv = None


def web_start():
    global _srv
    if _srv is not None:
        return
    try:
        s = socket.socket()
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("0.0.0.0", HTTP_PORT))
        s.listen(2)
        s.setblocking(False)
        _srv = s
        print("[WEB] sahifa: http://{}.local".format(HOSTNAME))
    except Exception as e:
        print("[WEB] server ishga tushmadi:", e)


def _qs(path):
    out = {}
    if "?" not in path:
        return out
    for part in path.split("?", 1)[1].split("&"):
        if "=" in part:
            k, v = part.split("=", 1)
            v = v.replace("+", " ")
            # %XX ni ochish (raqam va nuqta uchun yetarli)
            i = v.find("%")
            while i >= 0 and i + 2 < len(v) + 1:
                try:
                    v = v[:i] + chr(int(v[i + 1:i + 3], 16)) + v[i + 3:]
                except ValueError:
                    break
                i = v.find("%", i + 1)
            out[k] = v
    return out


def _data_json():
    d = {"sensor_sm": sozlama["sensor_sm"], "litr_sm": sozlama["litr_sm"], "sigim": sozlama["sigim"],
         "litr": None, "foiz": None, "sath": None, "masofa": None, "yosh": None}
    if _live and uptime_s() - _live_ts < 30:
        m = _median(_live)
        sath, litr, foiz = litr_hisobla(m)
        d.update(litr=litr, foiz=foiz, sath=round(sath, 1), masofa=round(m, 1), yosh=uptime_s() - _live_ts)
    return ujson.dumps(d)


def _set_sozlama(q):
    global _pin_xato, _pin_qulf_gacha, _cfg_dirty
    if not sozlama.get("pin"):
        return {"ok": False, "xato": "Qurilmada PIN o'rnatilmagan"}
    if uptime_s() < _pin_qulf_gacha:
        return {"ok": False, "xato": "Ko'p xato. 5 daqiqadan keyin urinib ko'ring"}
    if q.get("pin", "") != sozlama["pin"]:
        _pin_xato += 1
        if _pin_xato >= PIN_MAX_XATO:
            _pin_xato = 0
            _pin_qulf_gacha = uptime_s() + PIN_QULF_S
        return {"ok": False, "xato": "PIN noto'g'ri"}
    _pin_xato = 0
    try:
        yangi = {"sensor_sm": float(q["sensor"]), "litr_sm": float(q["litr"]), "sigim": float(q["sigim"])}
    except Exception:
        return {"ok": False, "xato": "Raqamlarni to'g'ri kiriting"}
    if not (30 <= yangi["sensor_sm"] <= 450 and 1 <= yangi["litr_sm"] <= 500 and 10 <= yangi["sigim"] <= 100000):
        return {"ok": False, "xato": "Qiymat chegaradan tashqarida"}
    try:
        _sozlama_saqla(yangi)
    except Exception as e:
        return {"ok": False, "xato": "Saqlab bo'lmadi: " + str(e)}
    _cfg_dirty = True
    print("[SOZLAMA] yangi o'lchamlar:", cfg_line())
    return {"ok": True}


def web_poll():
    """Bitta so'rovga xizmat qiladi (bo'lsa). Hech qachon uzoq kutmaydi."""
    if _srv is None:
        return
    try:
        cl, _ = _srv.accept()
    except OSError:
        return
    try:
        cl.settimeout(3)
        # So'rov BUTUN o'qiladi: o'qilmagan bayt qolsa close() javob o'rniga RST
        # yuboradi. 512 da uzun so'rovli brauzerda sahifa ochilmasdi (24.12 test).
        line = cl.recv(1024).split(b"\r\n", 1)[0].decode()
        path = line.split(" ")[1] if line.count(" ") >= 2 else "/"
        if path.startswith("/data"):
            body, ctype = _data_json(), "application/json"
        elif path.startswith("/set"):
            body, ctype = ujson.dumps(_set_sozlama(_qs(path))), "application/json"
        else:
            body, ctype = None, "text/html; charset=utf-8"
        cl.write(b"HTTP/1.0 200 OK\r\nContent-Type: " + ctype.encode() +
                 b"\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n")
        if body is None:
            # Sahifa fayldan 1 KB bo'lak bilan - butun HTML hech qachon RAM'da turmaydi
            with open(PAGE_FILE, "rb") as f:
                while True:
                    chunk = f.read(1024)
                    if not chunk:
                        break
                    cl.write(chunk)
                    feed_wdt()
        else:
            cl.write(body.encode())
    except Exception as e:
        print("[WEB] so'rovda xato:", e)
    finally:
        try:
            cl.close()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# MASOFADAN BOSHQARISH
# ---------------------------------------------------------------------------
# MQTT "<nom>/command" ga yuboriladi, javob "<nom>/reply" da qaytadi. Serial
# orqali ham shu buyruqlar ishlaydi (USB da sinash uchun).
# Format:  K|<PIN>|<BUYRUQ>|<argumentlar>     (PIN = sozlama.json dagi "pin")
# PIN'siz faqat STATUS va REBOOT. Xato PIN 5 martadan keyin 5 daqiqaga qulflaydi.
#
# Dastur kodi yangilanishi: PUT (har bo'lakka ACK) -> COMMIT -> qayta yuklanish.
# Yangi kod 180 s muammosiz ishlasa tasdiqlanadi; aks holda yuklovchi (app.py)
# 3 yoqilishdan keyin ESKI fayllarni o'zi tiklaydi (upd_pending.txt + *.bak).

_replies = []
_reboot_at = 0            # uptime_s; 0 = qayta yuklash kerak emas
_wifi_reapply = False     # WiFi sozlamasi o'zgardi - tsikl qayta ulanadi
_put_name = None          # hozir qabul qilinayotgan fayl
_put_next = 0             # kutilayotgan bo'lak raqami
_put_ts = 0


def _reply(text):
    print("REPLY|" + text)
    if len(_replies) < 20:
        _replies.append(text)


def _name_ok(name):
    if name in ("sahifa.html", "app.py"):
        return True
    return (len(name) == 6 and name[0] == "q" and name.endswith(".py")
            and name[1:3].isdigit())


def _pin_tekshir(pin):
    """None = to'g'ri, aks holda xato matni."""
    global _pin_xato, _pin_qulf_gacha
    if not sozlama.get("pin"):
        return "Qurilmada PIN o'rnatilmagan"
    if uptime_s() < _pin_qulf_gacha:
        return "PIN qulflangan (5 daqiqa)"
    if pin != sozlama["pin"]:
        _pin_xato += 1
        if _pin_xato >= PIN_MAX_XATO:
            _pin_xato = 0
            _pin_qulf_gacha = uptime_s() + PIN_QULF_S
        return "PIN noto'g'ri"
    _pin_xato = 0
    return None


_crc_buf = bytearray(512)


def _file_crc(path):
    # Bitta tayyor bufer: har o'qishda yangi bytes yaratilsa Python heap
    # kengayib, TLS yozishga IDF xotira qolmasdi (17.12: CRC javobi ketmadi).
    crc = 0
    mv = memoryview(_crc_buf)
    with open(path, "rb") as f:
        while True:
            n = f.readinto(_crc_buf)
            if not n:
                break
            crc = binascii.crc32(mv[:n], crc)
    gc.collect()
    return crc & 0xFFFFFFFF


def _wifi_info():
    ssid = ip = rssi = ""
    try:
        w = network.WLAN(network.STA_IF)
        if w.isconnected():
            ip = w.ifconfig()[0]
            try:
                ssid = w.config("essid")
            except Exception:
                pass
            try:
                rssi = w.status("rssi")
            except Exception:
                pass
    except Exception:
        pass
    return ssid, rssi, ip


def _cmd_status(rest):
    ssid, rssi, ip = _wifi_info()
    _reply("STATUS|{}|fw={}|up={}|mem={}|ssid={}|rssi={}|ip={}|masofa={}|navbat={}|upd={}|cfg={}/{}/{}|broker={}|ldr={}".format(
        DEVICE, FW_VERSION, uptime_s(), gc.mem_free(), ssid, rssi, ip, _last_dist,
        _queue_line_count(), "kutilmoqda" if _exists(UPD_PENDING_FILE) else "yoq",
        sozlama["sensor_sm"], sozlama["litr_sm"], sozlama["sigim"], _broker_idx,
        _loader_name()))


def fallback_loader_check():
    """Asosiy app.py xato berib, kod main.py zaxirasi (app_prev.py) orqali
    ishga tushgan bo'lsa va yangilanish tasdiqlanmagan bo'lsa - darhol orqaga
    qaytariladi (aks holda 180 s da buzuq app.py "barqaror" deb qolardi)."""
    if _loader_name() == "app_prev" and _exists(UPD_PENDING_FILE):
        print("[UPD] app.py ishlamadi (zaxira yuklovchi) - ESKI VERSIYA qaytarilmoqda")
        with open(UPD_PENDING_FILE) as f:
            lines = f.read().split("\n")
        if lines[0].strip() not in ("0", "1", "2", "3"):
            # 98 = tiklash allaqachon urinilgan, lekin fayl xatosi bilan
            # tugagan. Yana qayta yuklansa cheksiz aylanib, o'lchash to'xtardi.
            print("[UPD] tiklash tugallanmagan - zaxira yuklovchida davom etiladi")
            return
        lines[0] = "99"
        _atomic_write(UPD_PENDING_FILE, "\n".join(lines))
        time.sleep(1)
        machine.reset()


def confirm_update_stable():
    """Yangi kod yetarli vaqt ishladi: eski nusxalar (.bak) va belgi o'chiriladi."""
    if not _exists(UPD_PENDING_FILE):
        return
    if _loader_name() != "app":
        print("[UPD] zaxira yuklovchida - tasdiqlanmaydi")
        return
    try:
        with open(UPD_PENDING_FILE) as f:
            lines = f.read().split("\n")
        # Faqat sinov urinishi (1..3) tasdiqlanadi. "0" = COMMIT shu yoqilishda
        # qilingan, yangi kod hali ishga tushmagan (18.12 xato); "P" = COMMIT
        # tugallanmagan; 98/99 = tiklash kutilmoqda - bularda .bak o'chsa,
        # qaytish yo'li yo'qoladi.
        if lines[0].strip() not in ("1", "2", "3"):
            return
    except Exception as e:
        print("[UPD] jurnal o'qilmadi:", e)
        return
    # Jurnal AVVAL o'chadi, keyin .bak lar: teskari tartibda o'rtada uzilsa,
    # keyinroq tiklash yarim nusxalar bilan aralash to'plam yasardi. Qolib
    # ketgan .bak zararsiz - keyingi COMMIT ularni o'zi tozalaydi.
    try:
        os.remove(UPD_PENDING_FILE)
    except OSError as e:
        print("[UPD] jurnal o'chmadi:", e)
        return
    for ln in lines[1:]:
        if len(ln) > 2:
            _safe_remove(ln[2:] + ".bak")
    print("[UPD] yangilanish barqaror deb tasdiqlandi")


def _cmd_set_cfg(rest):
    global _cfg_dirty
    a = rest.split("|")
    yangi = {"sensor_sm": float(a[0]), "litr_sm": float(a[1]), "sigim": float(a[2])}
    if not (30 <= yangi["sensor_sm"] <= 450 and 1 <= yangi["litr_sm"] <= 500
            and 10 <= yangi["sigim"] <= 100000):
        raise ValueError("qiymat chegaradan tashqarida")
    _sozlama_saqla(yangi)
    _cfg_dirty = True
    _reply("OK|SET_CFG|" + cfg_line())


def _cmd_set_pin(rest):
    if len(rest) < 4 or "|" in rest:
        raise ValueError("PIN kamida 4 belgi, '|' bo'lmasin")
    _sozlama_saqla({"pin": rest})
    _reply("OK|SET_PIN")


def _wifi_args(rest):
    ssid, pw = rest.split("|", 1)
    ssid = ssid.strip()
    if not ssid or (pw and len(pw) < 8):
        raise ValueError("ssid bo'sh yoki parol 8 belgidan kam")
    return ssid, pw


def _cmd_wifi_set(rest):
    global _wifi_reapply
    ssid, pw = _wifi_args(rest)
    wifi_set_primary(ssid, pw)
    _wifi_reapply = True
    _reply("OK|WIFI_SET|" + ssid)


def _cmd_wifi_add(rest):
    ssid, pw = _wifi_args(rest)
    wifi_add_extra(ssid, pw)
    _reply("OK|WIFI_ADD|" + ssid)


def _cmd_wifi_del(rest):
    if not wifi_del_extra(rest):
        raise ValueError("zaxira ro'yxatda yo'q (asosiyni o'chirib bo'lmaydi)")
    _reply("OK|WIFI_DEL|" + rest)


def _cmd_wifi_list(rest):
    _reply("WIFI_LIST|" + "|".join(s for s, _ in wifi_networks()))


def _cmd_scan(rest):
    _reply("SCAN|" + ",".join(scan_wifi()))


def _cmd_name(rest):
    ok = 3 <= len(rest) <= 20
    for c in rest:
        if c not in "abcdefghijklmnopqrstuvwxyz0123456789_-":
            ok = False
    if not ok:
        raise ValueError("nom: 3-20 ta kichik lotin harf/raqam/_/-")
    _atomic_write("device_name.txt", rest)
    _reply("OK|NAME|" + rest)
    _later_reboot()


def _later_reboot():
    global _reboot_at
    _reboot_at = uptime_s() + 3


def _cmd_reboot(rest):
    _reply("OK|REBOOT")
    _later_reboot()


def _cmd_ls(rest):
    _reply("LS|" + ",".join("{}:{}".format(f, os.stat(f)[6]) for f in sorted(os.listdir())))


def _cmd_crc(rest):
    out = []
    for fn in rest.split(","):
        base = fn[:-4] if fn.endswith(".new") else fn
        if not fn or not _name_ok(base):
            raise ValueError("fayl nomi ruxsat etilmagan: " + fn)
        out.append("{}:{}".format(fn, "{:08x}".format(_file_crc(fn)) if _exists(fn) else "-"))
    _reply("CRC|" + ",".join(out))


_put_crc = 0
_put_size = 0
_put_last = None             # oxirgi tugagan fayl: (nom, bo'laklar, hajm, crc)
PUT_OK_FILE = "put_ok.txt"   # TO'LIQ qabul qilingan .new fayllar: "nom hajm" (qayta yonishdan o'tadi)


def _put_ok_read():
    d = {}
    try:
        with open(PUT_OK_FILE) as f:
            for ln in f:
                p = ln.split()
                if len(p) == 2:
                    d[p[0]] = int(p[1])
    except (OSError, ValueError):
        pass
    return d


def _put_ok_write(d):
    if d:
        _atomic_write(PUT_OK_FILE, "".join("{} {}\n".format(k, v) for k, v in d.items()))
    else:
        _safe_remove(PUT_OK_FILE)


def _new_ok(fn, ok):
    """.new fayl shu yangilanishda OXIRIGACHA qabul qilinganmi (Codex #06):
    chala qolgan yoki eski sessiyadan qolgan .new COMMIT'ga kirmasligi kerak."""
    if fn not in ok:
        return False
    try:
        return os.stat(fn + ".new")[6] == ok[fn]
    except OSError:
        return False


def _cmd_put(rest):
    # CRC/hajm bo'laklar kelayotganda RAM'da hisoblanadi: PUTDONE oldidan
    # faylni qayta o'qish MicroPython heap'ini IDF hisobidan kengaytirib,
    # keyingi TLS yozishni qotirardi (18.12 sinov).
    global _put_name, _put_next, _put_ts, _put_crc, _put_size, _put_last
    fn, idx, n, b64 = rest.split("|", 3)
    idx = int(idx)
    n = int(n)
    if not _name_ok(fn):
        raise ValueError("fayl nomi ruxsat etilmagan")
    tmp = fn + ".new"
    if idx == 0:
        st = os.statvfs("/")
        if st[1] * st[3] < 150000:
            raise ValueError("flesh xotirasi yetmaydi")
        ok = _put_ok_read()
        if fn in ok:                # fayl qaytadan yuborilmoqda: eski belgi AVVAL o'chadi
            del ok[fn]
            _put_ok_write(ok)
        with open(tmp, "wb"):
            pass
        _put_last = None
        _put_name = fn
        _put_next = 0
        _put_crc = 0
        _put_size = 0
    if fn != _put_name and _put_last and _put_last[0] == fn and _put_last[1] == n and idx == n - 1:
        # PUTDONE javobi yo'qolib, oxirgi bo'lak qayta keldi (Codex #14): fayl
        # allaqachon to'liq - natija qayta yuboriladi, NAK emas.
        _reply("PUTDONE|{}|{}|{:08x}".format(fn, _put_last[2], _put_last[3]))
        return
    if fn != _put_name or idx > _put_next:
        _reply("NAK|{}|{}".format(fn, _put_next if fn == _put_name else 0))
        return
    if idx < _put_next:             # ACK yo'qolgan, qayta yuborilgan bo'lak
        _reply("ACK|{}|{}".format(fn, idx))
        return
    data = binascii.a2b_base64(b64)
    b64 = rest = None
    with open(tmp, "ab") as f:
        f.write(data)
    _put_crc = binascii.crc32(data, _put_crc)
    _put_size += len(data)
    data = None
    gc.collect()
    _put_next += 1
    _put_ts = uptime_s()
    if idx >= n - 1:
        _put_name = None
        ok = _put_ok_read()
        ok[fn] = _put_size
        _put_ok_write(ok)
        _put_last = (fn, n, _put_size, _put_crc & 0xFFFFFFFF)
        _reply("PUTDONE|{}|{}|{:08x}".format(fn, _put_size, _put_crc & 0xFFFFFFFF))
    else:
        _reply("ACK|{}|{}".format(fn, idx))


def _commit_plan(fl):
    yangilar = 0
    ok = _put_ok_read()
    yangi = []
    for fn in fl:
        if not _name_ok(fn):
            raise ValueError("fayl nomi ruxsat etilmagan: " + fn)
        if _new_ok(fn, ok):
            yangilar += 1
            yangi.append(fn)
        else:
            _safe_remove(fn + ".new")       # chala / eski .new - qo'llanmaydi
            if not _exists(fn):
                raise ValueError("fayl yo'q: " + fn)
    if not yangilar:
        raise ValueError("yangi fayl yuborilmagan")
    plan = []
    for fn in os.listdir():
        if _name_ok(fn) and fn[0] == "q" and fn not in fl:
            plan.append("D " + fn)          # ro'yxatda yo'q eski qism
    for fn in yangi:
        plan.append(("R " if _exists(fn) else "A ") + fn)
    return plan, yangilar


APP_PREV = "app_prev.py"     # main.py app.py ishga tushmasa shuni import qiladi


def _loader_name():
    """Kod qaysi yuklovchi ichida ishlayapti: "app" (asosiy) yoki
    "app_prev" (main.py zaxirasi - asosiy app.py xato bergan)."""
    return globals().get("__name__", "?")


def _cmd_commit(rest):
    global _put_name, _put_last
    if _exists(UPD_PENDING_FILE):
        raise ValueError("oldingi yangilanish hali tasdiqlanmagan")
    plan, yangilar = _commit_plan([x for x in rest.split(",") if x])
    if "R app.py" in plan:
        if _loader_name() != "app":
            raise ValueError("zaxira yuklovchida ishlayapti - app.py yangilanmaydi")
        # Ishlayotgan yuklovchi main.py zaxirasi bo'lib qoladi: yangi app.py
        # import paytida xato bersa, main.py app_prev.py ni ishga tushiradi va
        # u (har qanday yuklovchi kabi) .bak dan app.py ni qaytaradi.
        _copy_file("app.py", APP_PREV)
    # Oldingi uzilishdan qolgan .bak lar jurnaldan OLDIN o'chiriladi: tiklashda
    # ular "asl nusxa" deb olinmasin.
    for ln in plan:
        _safe_remove(ln[2:] + ".bak")
    # Jurnal AVVAL "P" (tugallanmagan) bilan yoziladi. Shu holatda tok o'chsa
    # yoki xato chiqsa, yuklovchi keyingi yoqilishda aralash to'plamni ishga
    # tushirmaydi - darhol eski fayllarni tiklaydi (Codex #01).
    body = "\n".join(plan) + "\n"
    _atomic_write(UPD_PENDING_FILE, "P\n" + body)
    try:
        # 1) hamma zaxira nusxalar (har biri .tmp orqali - .bak doim to'liq)
        for ln in plan:
            if ln[0] == "R":
                _copy_file(ln[2:], ln[2:] + ".bak")
        # 2) almashtirish
        for ln in plan:
            fn = ln[2:]
            if ln[0] == "D":
                _replace(fn, fn + ".bak")
            else:
                _replace(fn + ".new", fn)
        # 3) hammasi joyida - endi sinov boshlanishi mumkin
        _atomic_write(UPD_PENDING_FILE, "0\n" + body)
    except Exception:
        _later_reboot()             # yuklovchi "P" ni ko'rib eski to'plamni tiklaydi
        raise
    _safe_remove(PUT_OK_FILE)
    _put_name = None
    _put_last = None
    _reply("OK|COMMIT|{}".format(yangilar))
    _later_reboot()


def _cmd_abort(rest):
    global _put_name, _put_last
    _put_name = None
    for fn in os.listdir():
        if fn.endswith(".new"):
            _safe_remove(fn)
    _safe_remove(PUT_OK_FILE)
    _put_last = None
    _reply("OK|ABORT")


def _cmd_rollback(rest):
    if not _exists(UPD_PENDING_FILE):
        raise ValueError("qaytariladigan yangilanish yo'q")
    with open(UPD_PENDING_FILE) as f:
        lines = f.read().split("\n")
    lines[0] = "99"
    _atomic_write(UPD_PENDING_FILE, "\n".join(lines))
    _reply("OK|ROLLBACK")
    _later_reboot()


def remote_command(line):
    if line == "STATUS":
        _cmd_status("")
        return
    p = line.split("|", 3)
    if len(p) < 3 or p[0] != "K":
        return
    err = _pin_tekshir(p[1])
    if err:
        _reply("ERR|" + err)
        return
    name = p[2]
    fn = globals().get("_cmd_" + name.lower())     # SET_CFG -> _cmd_set_cfg: jadval ~400 bayt RAM olardi
    if fn is None:
        _reply("ERR|noma'lum buyruq: " + name)
        return
    try:
        fn(p[3] if len(p) > 3 else "")
    except Exception as e:
        _reply("ERR|{}|{}".format(name, e))
    gc.collect()


# ---------------------------------------------------------------------------
# SERIAL BUYRUQLAR
# ---------------------------------------------------------------------------

_poller = select.poll()
_poller.register(sys.stdin, select.POLLIN)
_last_dist = None


_ser = b""


def _serial_qator():
    """USB portdan kelgan to'liq qator, bo'lmasa None. HECH QACHON kutmaydi.
    readline() qator oxirini abadiy kutadi: portdagi bitta begona bayt (kabel
    ulanganda, elektr shovqinida) yonish oynasida platani butunlay qotirardi
    (WDT hali yoqilmagan), keyinroq esa WDT qayta yondirguncha 2 daqiqa.
    Eng uzun qator - USB yangilashdagi 150 baytli bo'lak, ~220 belgi (port
    buferi 260 bayt)."""
    global _ser
    for _ in range(300):
        if not _poller.poll(0):
            return None
        c = sys.stdin.buffer.read(1)
        if c != b"\r" and c != b"\n":        # ba'zi terminalda Enter = faqat \r
            if len(_ser) < 600:
                _ser += c
            continue
        q, _ser = _ser, b""
        try:
            q = q.decode().strip()
        except UnicodeError:
            continue                         # buzuq bayt: qator tashlanadi
        if q:
            return q
    return None


def check_serial_commands():
    line = _serial_qator()
    if line is None:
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
            machine.reset()
        except Exception as e:
            print("WIFI_SET_ERROR|" + str(e))
    elif line == "CHECK_UPDATE":
        try:
            if not check_for_update():
                print("[OTA] yangilanish kerak emas")
        except Exception as e:
            print("[OTA] xato:", e)
    elif line.startswith("K|"):
        remote_command(line)
    elif line == "STATUS":
        print("STATUS|{}|masofa={}|mem={}|wifi={}|config={}|vaqt={}|navbat={}".format(
            DEVICE, _last_dist, gc.mem_free(), wifi_is_up(),
            "OK" if CONFIG_OK else "XATO", "OK" if time_is_valid() else "SOZLANMAGAN",
            _queue_line_count()))
    elif line == "REBOOT":
        print("REBOOTING")
        time.sleep(1)
        machine.reset()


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
        if (_serial_qator() or "").upper() == "SAFE":
            print("[BOOT] XAVFSIZ REJIM - dastur to'xtatildi, REPL ochiq")
            return False            # chiroq yonib qoladi = xavfsiz rejim belgisi
        time.sleep(0.1)
    led_set(False)
    return True


# ---------------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------------

_HEAP_PIN = None
HEAP_IDF_KEEP = 50000   # WiFi (~7 KB) + TLS (~34 KB) + yozish zaxirasi uchun IDF


def pin_heap_area():
    """MicroPython heap'i ikki bo'lakdan iborat: doimiy 56 KB (kod bilan deyarli
    to'la) va IDF xotirasidan olingan qo'shimcha bo'lak. Qo'shimcha bo'lak
    bo'shab qolsa GC uni IDF'ga qaytaradi, keyingi kattaroq xabarda esa
    qaytadan oladi - bu safar TLS ulanishidan keyin qolgan ENG KATTA IDF
    blokini (~55 KB) yutib, TLS yozishga ~1 KB qoldiradi: javob 15 s qotadi va
    plata qayta yonadi (21.12 sinov: har PUT ning birinchi bo'lagi). Shu
    sabab qo'shimcha bo'lakka TLS'dan OLDIN doimiy obyekt qo'yiladi - u hech
    qachon bo'shamaydi va qayta olinmaydi."""
    global _HEAP_PIN
    gc.collect()
    print("[BOOT] heap oldin |", _dg())
    # Qo'shimcha bo'lak hajmi = eng katta bo'sh IDF blok (yoki heap hajmi).
    # Uni cheklash uchun WiFi+TLS ga kerakli IDF vaqtincha sensor UART'ining
    # qabul buferi sifatida band qilinadi, bo'lak olingach bo'shatiladi.
    bal = _idf()[1] > HEAP_IDF_KEEP + 20000
    if bal:
        try:
            _uart.init(baudrate=SENSOR_BAUD, bits=8, parity=None, stop=1,
                       rx=SENSOR_RX_PIN, tx=SENSOR_UART_TX_PIN, rxbuf=HEAP_IDF_KEEP)
        except Exception as e:
            # UART drayveri o'chiq qoladi - pastda baribir 256 bayt bilan qayta
            # ochiladi (aks holda datchik keyingi yoqilishgacha javob bermasdi)
            print("[BOOT] ballast xato:", e)
    # 56 KB bo'lakdagi bo'sh joy vaqtincha to'ldiriladi, shunda navbatdagi 1 KB
    # faqat yangi bo'lakka sig'adi: oxirgisi qoziq bo'lib qoladi, qolgani
    # bo'shatiladi. Ilgari "4 KB birinchi bo'lakka sig'maydi" deb faraz qilingan
    # edi - kod kichraysa sig'adi va qo'shimcha bo'lak yo'qoladi (24.12). Bo'lak
    # kod yuklanayotganda olingan bo'lsa IDF kamaymaydi, 24 KB chegara yetadi.
    bosh = _idf()[0]
    t = []
    try:
        while len(t) < 24 and _idf()[0] > bosh - 20000:
            t.append(bytearray(1024))
    except MemoryError as e:
        print("[BOOT] qoziq xato:", e)
    _HEAP_PIN = t.pop() if t else None
    t = None
    if bal:
        _uart.init(baudrate=SENSOR_BAUD, bits=8, parity=None, stop=1,
                   rx=SENSOR_RX_PIN, tx=SENSOR_UART_TX_PIN, rxbuf=256)
    gc.collect()
    print("[BOOT] heap qoziqlandi |", _dg())


def main():
    global wdt, _last_dist, _cfg_dirty, _wifi_reapply, _put_name, _wifi_fails, _vaqt_yangi

    if not boot_safe_window():
        return

    handle_ota_rollback()
    fallback_loader_check()
    pin_heap_area()

    wdt = WDT(timeout=WDT_TIMEOUT_MS)
    print("[BOOT] WDT yoqildi ({} ms)".format(WDT_TIMEOUT_MS))

    # Telefon sahifasi http://solyarka.local - mDNS nomi WiFi yoqilishidan OLDIN qo'yiladi
    try:
        network.hostname(HOSTNAME)
    except Exception as e:
        print("[WEB] hostname qo'yilmadi:", e)
    try:
        wifi_begin()
    except Exception as e:
        print("[WIFI] ulanishni boshlab bo'lmadi:", e, "- OFLAYN davom etadi")

    try:
        print("[BOOT] reset_cause =", machine.reset_cause())
    except Exception:
        pass

    now = time.time()
    last_sample = 0
    last_report = now
    last_check_msg = now
    last_ping = uptime_s()
    last_ota_check = now
    last_wifi_check = now
    last_ntp = now - NTP_RETRY_INTERVAL_S   # WiFi allaqachon ulangan bo'lsa ham darhol so'ralsin
    boot_mono = uptime_s()
    window = []          # shu daqiqadagi namunalar (sm)
    tries = 0            # shu daqiqadagi urinishlar
    sensor_ok = True
    last_cfg = now

    client = None
    mqtt_first = False       # WiFi ulangach birinchi MQTT urinishi qilindimi

    offline_reboots = _read_int(OFFLINE_REBOOTS_FILE)
    offline_limit = min(OFFLINE_REBOOT_S * (2 ** min(offline_reboots, 8)), OFFLINE_REBOOT_MAX_S)
    last_online = uptime_s()

    while True:
        feed_wdt()
        check_serial_commands()
        now = time.time()
        if _vaqt_yangi:
            # Soat sakradi (NTP/HTTP vaqti navbat yuborishda ham o'rnatilishi
            # mumkin). Taymerlar tiklanmasa, hisobot 1 ta namuna bilan darhol
            # ketib, datchik xatosi (-1) deb yozilishi yoki o'lchash soat
            # yetib kelguncha to'xtab qolishi mumkin.
            _vaqt_yangi = False
            last_sample = last_report = last_check_msg = last_cfg = now
            last_wifi_check = last_ota_check = last_ntp = now

        # --- Broker bilan aloqa uzoq yo'q -> o'zini qayta yuklash ---
        if client is not None:
            last_online = uptime_s()
            if offline_reboots:
                offline_reboots = 0
                _safe_remove(OFFLINE_REBOOTS_FILE)
        elif uptime_s() - last_online >= offline_limit:
            print("[NET] {} daqiqa broker bilan aloqa yo'q - qayta yuklanmoqda".format(offline_limit // 60))
            try:
                _atomic_write(OFFLINE_REBOOTS_FILE, str(offline_reboots + 1))
            except Exception:
                pass
            time.sleep(1)
            machine.reset()

        if wifi_poll() and not time_is_valid():
            last_ntp = now - NTP_GIVEUP_S     # shu aylanishdayoq so'raladi
        # TLS xotirani eng ko'p shu paytda topadi: veb-server va boshqa
        # ishlar heap'ni bo'lib tashlamasidan OLDIN birinchi ulanish qilinadi.
        # WiFi ulangan ZAHOTI (NTP, veb-server heap'ni bo'lishidan oldin) -
        # 3-5 s kutish sinovda natijani yomonlashtirdi (17.12).
        if wifi_is_up() and not mqtt_first:
            mqtt_first = True
            if client is None:
                try:
                    client = mqtt_connect()
                except Exception as e:
                    print("[MQTT] birinchi ulanish xatosi:", e)
                    low_mem_reboot(e)
        if wifi_is_up() and mqtt_first:      # veb-server TLS urinishidan KEYIN
            web_start()
            web_poll()

        # --- Holat chirog'i ---
        if not wifi_is_up():
            led_update(LED_NO_WIFI)
        elif client is None:
            led_update(LED_NO_SERVER)
        elif not sensor_ok:
            led_update(LED_NO_SENSOR)
        else:
            led_update(LED_OK)

        # Masofadan yuborilgan kod faqat 180 s ishlab, MQTT'ga kamida bir marta
        # ULANGANDAN keyin tasdiqlanadi (Codex #08): aks holda boshqaruv
        # aloqasini buzadigan kod "barqaror" deb qolib, plata faqat USB bilan
        # tuzalardi. Aloqa bo'lmasa jurnal turadi - o'lchash davom etadi.
        if (boot_mono is not None and uptime_s() - boot_mono >= OTA_STABLE_AFTER_S
                and (_mqtt_ok_once or not _exists(UPD_PENDING_FILE))):
            confirm_ota_stable()
            confirm_update_stable()
            # Jurnal o'chmay qolsa (flesh xatosi) bir daqiqadan keyin yana
            # uriniladi: u qolib ketsa keyingi yoqilishlar "sinov" deb sanalib,
            # yaxshi kod orqaga qaytarilardi.
            boot_mono = None
            if _exists(UPD_PENDING_FILE):
                boot_mono = uptime_s() - OTA_STABLE_AFTER_S + 60

        # Soat tasdiqlangan bo'lsa sutkada bir marta so'raladi, bo'lmasa har daqiqada,
        # 10 daqiqadan keyin esa har 10 daqiqada: internet yo'q paytda har so'rov
        # ~15 s kutadi va namunalarning yarmi olinmay qolardi. Sozlangach
        # taymerlarni keyingi aylanish boshi tiklaydi - aks holda daqiqalik
        # hisobot "o'tkazib yuborilgan" deb hisoblanardi.
        if wifi_is_up() and now - last_ntp >= (
                NTP_RESYNC_INTERVAL_S if _soat_ok == 2 else
                NTP_RETRY_INTERVAL_S if uptime_s() < NTP_GIVEUP_S else NTP_GIVEUP_S):
            last_ntp = now
            sync_time()

        if (not _wifi_pending) and now - last_wifi_check >= wifi_retry_interval():
            last_wifi_check = now
            if not wifi_is_up():
                print("[WIFI] uzilgan - qayta ulanmoqda (o'lchash to'xtamaydi)")
                client = mqtt_close(client)
                try:
                    wifi_begin()
                except Exception as e:
                    print("[WIFI] ulanishni boshlab bo'lmadi:", e)

        # Fayl qabul qilinayotganda ping yuborilmaydi: ma'lumot baribir oqib
        # turibdi, kelayotgan katta xabar bilan bir paytda TLS write esa qotib
        # qolgan (2026-12-17, masofaviy yangilash sinovida).
        if client is not None and _put_name is None and uptime_s() - last_ping >= MQTT_PING_S:
            last_ping = uptime_s()
            client = mqtt_ping(client)

        # Fayl qabul qilinayotganda xabarlar tez-tez tekshiriladi (har aylanishda)
        if _put_name is not None and uptime_s() - _put_ts > 60:
            _put_name = None            # yuboruvchi to'xtab qoldi
        if client is not None and (now - last_check_msg >= CHECK_MSG_INTERVAL_S or _put_name is not None):
            last_check_msg = now
            try:
                client.check_msg()
                restore_socket_timeout(client)
            except Exception as e:
                print("[MQTT] xabar tekshirishda xato:", e)
                client = mqtt_close(client)

        # Masofaviy buyruqlarga javoblar
        while _replies and client is not None:
            _rt = _replies.pop(0)
            print("[REPLY] yuborilmoqda:", len(_rt), "bayt")
            client = mqtt_publish(client, DEVICE + "/reply", _rt)
            print("[REPLY] yuborildi" if client is not None else "[REPLY] yuborilmadi")
        if _wifi_reapply:
            _wifi_reapply = False
            _wifi_fails = 0
            time.sleep(1)               # "OK|WIFI_SET" javobi efirga chiqib ulgursin
            client = mqtt_close(client)
            try:
                network.WLAN(network.STA_IF).disconnect()
                wifi_begin()
            except Exception as e:
                print("[WIFI] qayta ulanib bo'lmadi:", e)
        if _reboot_at and uptime_s() >= _reboot_at:
            print("[MQTT] masofaviy buyruq: qayta yuklanmoqda")
            machine.reset()

        # --- Namuna (har 2 s) ---
        if now - last_sample >= SAMPLE_INTERVAL_S:
            last_sample = now
            tries += 1
            s = take_sample()
            if s is not None:
                window.append(s)
                live_add(s)

        # --- Daqiqalik hisobot ---
        if now - last_report >= REPORT_INTERVAL_S:
            last_report = now
            if window:
                dist = _median(window)
                _last_dist = round(dist, 1)
            else:
                dist = None
                _last_dist = None
            # Yarmidan kam namuna chiqqan bo'lsa - chiroq "datchik" ogohlantiradi
            sensor_ok = len(window) * 2 >= tries
            queue_reading(dist, len(window), tries)
            window = []
            tries = 0
            client = maybe_return_to_primary(client)
            if client is None and wifi_is_up():
                try:
                    client = mqtt_connect()
                except Exception as e:
                    print("[MQTT] qayta ulanish xatosi:", e)
                    low_mem_reboot(e)
            client = flush_event_queue(client)
            # O'lchamlar logger'ga: o'zgarganda va har 10 daqiqada
            if client is not None and (_cfg_dirty or now - last_cfg >= CFG_RESEND_S):
                client = mqtt_publish(client, MQTT_TOPIC, cfg_line())
                if client is not None:
                    _cfg_dirty = False
                    last_cfg = now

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
        print("[FATAL]", e)
        try:
            sys.print_exception(e)
        except Exception:
            pass
        time.sleep(5)
        machine.reset()


if __name__ == "__main__":
    run()

# OTA-FAYL-OXIRI  <- bu qatorsiz OTA yangilanishni qabul qilmaydi (yarim fayl himoyasi)

