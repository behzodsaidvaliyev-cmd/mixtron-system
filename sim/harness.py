"""
ESP32 firmware simulyatori.

MicroPython modullarini (machine, network, umqtt, ...) taqlid qiladi va
main.py ning HAQIQIY kodini turli falokat senariylarida ishlatadi:
svet ketishi, WiFi uzilishi, broker qotib qolishi, NTP yo'qligi va h.k.

Virtual soat ishlatiladi - soatlab davom etadigan senariy bir necha
sekundda tekshiriladi.
"""
import sys
import types
import os


# --- Simulyatsiyani to'xtatuvchi signallar (BaseException - kod ularni ushlamasin) ---
class SimEnd(BaseException):
    pass


class DeviceReset(BaseException):
    pass


class WDTFired(BaseException):
    pass


class World:
    """Simulyatsiya holati: soat, WiFi, broker, PZEM, WDT."""

    def __init__(self):
        self.clock = 840300000.0      # MicroPython epoch (2000-dan), ~2026-avgust
        self.budget = None
        self.mono = 0.0
        self.wifi_up = True
        self.wifi_can_connect = True
        self.reset_cause = 1          # 1 = elektr yoqildi, 2 = machine.reset()
        self.wifi_ssids_ok = None     # None - har qanday tarmoq; aks holda faqat shu SSID'lar
        self.wifi_tried = []          # qaysi SSID'larga urinildi
        self.ntp_works = True
        self.ntp_bad = False          # NTP 2036 aylanishi: 136 yil xato vaqt
        self.broker = "ok"            # ok | down | hang
        self.broker_hosts = {}        # manzil -> ok | down | hang (ustun turadi)
        self.broker_down_until = {}   # manzil -> uptime soniya: shu vaqtgacha "down"
        self.connect_attempts = []    # qaysi brokerga ulanishga urinildi
        self.connected_hosts = []     # qaysi brokerga ulandi
        self.pzem = "ok"              # ok | dead
        self.lamp_on = False          # GPIO27 (chiroq moduli): True -> pin 0 (faol past)
        self.lamp_noise = False       # True -> har 4-o'qishda pin teskari (shovqin)
        self.lamp_reads = 0
        self.pzem_current = 9.0
        self.pzem_voltage = 220.0

        self.log = []
        self.published = []           # (topic, payload)
        self.wdt_timeout_s = None
        self.wdt_last_feed = 0.0
        self.wdt_max_gap = 0.0
        self.mqtt_connects = 0
        self.wifi_connects = 0
        self.uart_reinits = 0
        self.pzem_reads = 0           # PZEM ga yuborilgan so'rovlar soni
        self.flash_writes = 0
        self.led_writes = 0
        self.led_state = 0

    def advance(self, sec):
        self.clock += sec
        # HAQIQIY WDT o'tgan vaqtni sanaydi, devor soatini emas - NTP soatni
        # sakratganda u ishga tushmaydi. Shu sabab alohida monoton hisoblagich.
        self.mono += sec
        if self.wdt_timeout_s is not None:
            gap = self.mono - self.wdt_last_feed
            if gap > self.wdt_max_gap:
                self.wdt_max_gap = gap
            if gap > self.wdt_timeout_s:
                raise WDTFired("WDT ishga tushdi: {:.0f}s oziqlantirilmadi".format(gap))
        # Byudjet o'tgan vaqtga qarab kamayadi. NTP soatni sakratganda
        # byudjet sarflanmasligi kerak - shu sabab absolyut vaqt bilan
        # solishtirilmaydi.
        if self.budget is not None:
            self.budget -= sec
            if self.budget <= 0:
                raise SimEnd()

    def feed(self):
        self.wdt_last_feed = self.mono


W = World()


# --------------------------------------------------------------------------
# time
# --------------------------------------------------------------------------
def _install_time():
    m = types.ModuleType("time")
    m.time = lambda: W.clock
    m.sleep = lambda s: W.advance(s)
    m.sleep_ms = lambda ms: W.advance(ms / 1000.0)
    # ticks_ms HAQIQIY qurilmada monoton (yoqilgandan beri), NTP uni sakratmaydi
    m.ticks_ms = lambda: int(W.mono * 1000)
    m.ticks_diff = lambda a, b: a - b
    m.localtime = lambda *a: (2026, 8, 11, 12, 0, 0, 0, 0)
    import time as _t
    # MicroPython epoch 2000-yildan: CPython gmtime'ga 946684800 qo'shiladi
    m.gmtime = lambda sec=None: tuple(_t.gmtime((W.clock if sec is None else sec) + 946684800))[:8]
    sys.modules["time"] = m
    return m


# --------------------------------------------------------------------------
# machine
# --------------------------------------------------------------------------
def _pzem_frame(voltage, current, power, energy, freq, pf, addr=0xF8):
    def crc16(data):
        crc = 0xFFFF
        for b in data:
            crc ^= b
            for _ in range(8):
                crc = (crc >> 1) ^ 0xA001 if crc & 1 else crc >> 1
        return crc & 0xFFFF

    def w(x):                                      # 16-bit, big-endian registr
        x &= 0xFFFF
        return bytes([(x >> 8) & 0xFF, x & 0xFF])

    v = int(voltage * 10)
    c = int(current * 1000)
    p = int(power * 10)
    e = int(energy)
    # PZEM tartibi: voltaj, tok(past,yuqori), quvvat(past,yuqori),
    # energiya(past,yuqori), chastota, cos-fi, alarm = 10 registr
    payload = (w(v) + w(c) + w(c >> 16) + w(p) + w(p >> 16)
               + w(e) + w(e >> 16) + w(int(freq * 10)) + w(int(pf * 100)) + w(0))
    frame = bytes([addr, 0x04, len(payload)]) + bytes(payload)
    c16 = crc16(frame)
    return frame + bytes([c16 & 0xFF, c16 >> 8])


class FakeUART:
    def __init__(self, *a, **kw):
        pass

    def read(self, *a):
        if W.pzem == "dead":
            return None
        return _pzem_frame(W.pzem_voltage, W.pzem_current,
                           W.pzem_voltage * W.pzem_current * 0.8, 12345, 50.0, 0.8)

    def write(self, data):
        W.pzem_reads += 1      # o'lchash to'xtamaganini sanash uchun
        return len(data)

    def deinit(self):
        W.uart_reinits += 1


class FakeRTC:
    """Soatni saqlash/tiklash. Firmware ishonchsiz NTP vaqtini rad etganda
    eski vaqtni shu orqali qaytaradi."""

    def datetime(self, dt=None):
        if dt is None:
            return ("soat", W.clock)
        if len(dt) == 8:
            # haqiqiy qurilmadagi kabi: (yil, oy, kun, hafta_kuni, soat, daq, son, sub)
            import calendar
            W.clock = calendar.timegm((dt[0], dt[1], dt[2], dt[4], dt[5], dt[6], 0, 0, 0)) - 946684800
            return
        W.clock = dt[1]


class FakeWDT:
    def __init__(self, timeout=0):
        W.wdt_timeout_s = timeout / 1000.0
        W.wdt_last_feed = W.mono

    def feed(self):
        W.feed()


class FakePin:
    OUT = 3
    IN = 1
    PULL_UP = 2

    def __init__(self, pin, mode=None, *a, **kw):
        self.pin = pin
        self._v = 0

    def value(self, v=None):
        if v is None:
            if self.pin == 27:             # chiroq moduli OUT
                W.lamp_reads += 1
                val = 0 if W.lamp_on else 1
                if W.lamp_noise and W.lamp_reads % 4 == 0:
                    val = 1 - val
                return val
            return self._v
        self._v = v
        W.led_writes += 1
        W.led_state = v
        return None


def _install_machine():
    m = types.ModuleType("machine")
    m.UART = FakeUART
    m.Pin = FakePin
    m.WDT = FakeWDT
    m.RTC = FakeRTC
    m.unique_id = lambda: b"\xaa\xbb\xcc\xdd\xee\xff"
    def _reset():
        W.reset_cause = 2                # dastur o'zi qayta yukladi
        raise DeviceReset("machine.reset()")
    m.reset = _reset
    m.reset_cause = lambda: W.reset_cause
    m.PWRON_RESET = 1
    m.WDT_RESET = 3
    sys.modules["machine"] = m
    return m


# --------------------------------------------------------------------------
# network
# --------------------------------------------------------------------------
class FakeWLAN:
    def __init__(self, *a):
        pass

    def active(self, *a):
        return True

    def isconnected(self):
        return W.wifi_up

    def connect(self, ssid, pwd):
        W.wifi_connects += 1
        W.wifi_tried.append(ssid)
        if W.wifi_can_connect and (W.wifi_ssids_ok is None or ssid in W.wifi_ssids_ok):
            W.advance(1.5)
            W.wifi_up = True
        else:
            W.advance(1.0)

    def disconnect(self):
        W.wifi_up = False

    def ifconfig(self):
        return ("192.168.1.50", "255.255.255.0", "192.168.1.1", "8.8.8.8")

    def scan(self):
        return [(b"TestWiFi", b"\x00" * 6, 6, -50, 3, False)]

    def status(self, *a):
        return -50


def _install_network():
    m = types.ModuleType("network")
    m.WLAN = FakeWLAN
    m.STA_IF = 0
    sys.modules["network"] = m
    return m


# --------------------------------------------------------------------------
# socket / ssl / select / ntptime / umqtt
# --------------------------------------------------------------------------
class FakeSock:
    def __init__(self, *a, **kw):
        self.timeout = None

    def settimeout(self, t):
        self.timeout = t

    def setblocking(self, flag):
        # MicroPython'dagi kabi: blocking rejim timeout'ni BEKOR QILADI
        self.timeout = None

    def close(self):
        pass

    def connect(self, *a):
        pass

    def read(self, *a):
        return b""

    def write(self, d):
        return len(d)


class _ReadOnlyModule(types.ModuleType):
    """ESP32'dagi C modullar kabi: yangi xossa yozib bo'lmaydi."""
    def __setattr__(self, name, value):
        if name.startswith("__") or not getattr(self, "_frozen", False):
            return object.__setattr__(self, name, value)
        raise AttributeError("'module' object has no attribute '{}'".format(name))


def _install_socket():
    m = _ReadOnlyModule("socket")
    m.socket = FakeSock
    m.getaddrinfo = lambda h, p: [(2, 1, 0, "", (h, p))]
    m.AF_INET = 2
    m.SOCK_STREAM = 1
    m.SOCK_DGRAM = 2
    object.__setattr__(m, "_frozen", True)   # endi yozishga yopiq
    sys.modules["socket"] = m
    # HAQIQIY ESP32 (MicroPython 1.28) da "usocket" ALOHIDA modul bo'lib,
    # ichida socket() YO'Q. Avval simulyator uni bir xil obyekt qilib qo'ygani
    # uchun shu holat sinalmay qolgan va qurilmada dastur qulagan edi.
    stub = types.ModuleType("usocket")
    sys.modules["usocket"] = stub
    return m


def _install_ssl():
    m = types.ModuleType("ssl")
    m.CERT_NONE = 0
    m.wrap_socket = lambda s, **kw: s
    sys.modules["ssl"] = m
    return m


class FakeSSLSock:
    """HAQIQIY ESP32'dagi TLS soketi kabi: settimeout() YO'Q, setblocking() bor.
    Aynan shu sabab eski himoya ishlamagan - simulyator buni sezmagani uchun
    xato faqat qurilmada chiqqan edi."""

    def __init__(self):
        self.blocking = True

    def setblocking(self, flag):
        self.blocking = flag

    def close(self):
        pass

    def read(self, *a):
        return b""

    def write(self, d):
        return len(d)


class FakePoll:
    """Soket tayyorligini brokerning holatiga qarab qaytaradi."""

    def __init__(self):
        self._reg = []

    def register(self, obj, mask=1):
        self._reg.append((obj, mask))

    def unregister(self, obj):
        self._reg = [(o, m) for o, m in self._reg if o is not obj]

    def poll(self, timeout=-1):
        out = []
        for obj, mask in self._reg:
            if isinstance(obj, FakeSSLSock) and (mask & 4):
                if W.broker == "ok":
                    out.append((obj, 4))          # POLLOUT - yozish mumkin
                elif W.broker == "down":
                    out.append((obj, 8))          # POLLERR - ulanish singan
                # "hang" -> hech narsa: soket hech qachon tayyor bo'lmaydi
        if not out and timeout and timeout > 0:
            W.advance(timeout / 1000.0)           # kutish ham vaqt oladi
        return out


def _install_select():
    m = types.ModuleType("select")
    m.poll = FakePoll
    m.POLLIN = 1
    m.POLLOUT = 4
    m.POLLERR = 8
    m.POLLHUP = 16
    sys.modules["select"] = m
    return m


def _install_ntptime():
    m = types.ModuleType("ntptime")

    def settime():
        if not (W.wifi_up and W.ntp_works):
            raise OSError("NTP yetib bo'lmadi")
        W.advance(0.3)
        if W.ntp_bad:
            # NTP 2036-02-07 da aylanadi: server 136 yil xato vaqt beradi
            W.clock = 1138320000.0
            return
        if W.clock < 830000000:
            W.clock = 840300000.0        # 2000 -> haqiqiy vaqtga sakrash
    m.settime = settime
    sys.modules["ntptime"] = m
    return m


class FakeMQTTClient:
    def __init__(self, **kw):
        self.sock = FakeSSLSock()
        self.cb = None
        self.server = kw.get("server")

    def _state(self):
        # Har bir broker manzili uchun alohida holat (W.broker_hosts), aks
        # holda umumiy W.broker ishlatiladi.
        until = W.broker_down_until.get(self.server)
        if until is not None and W.mono < until:
            return "down"                # shu (uptime) vaqtgacha yopiq
        return W.broker_hosts.get(self.server, W.broker)

    def set_callback(self, cb):
        self.cb = cb

    def connect(self, *a, **kw):
        if not W.wifi_up:
            W.advance(0.3)
            raise OSError("tarmoq yo'q")
        st = self._state()
        W.connect_attempts.append(self.server)
        if st == "down":
            W.advance(0.5)
            raise OSError("broker mavjud emas")
        if st == "hang":
            W.advance(15.0)              # socket timeout ishga tushdi
            raise OSError("ETIMEDOUT")
        W.advance(1.2)                   # SSL handshake
        W.mqtt_connects += 1
        W.connected_hosts.append(self.server)
        self.sock = FakeSSLSock()

    def disconnect(self):
        pass

    def subscribe(self, t, *a):
        pass

    def publish(self, topic, msg, *a, **kw):
        if not W.wifi_up:
            raise OSError("tarmoq yo'q")
        if W.broker == "down":
            raise OSError("ulanish yo'q")
        if W.broker == "hang":
            # TLS soketiga timeout QO'YIB BO'LMAYDI - bu yergacha yetib kelish
            # abadiy qotishni anglatadi. Dastur bu yerga umuman kelmasligi
            # kerak: net_write_ready() oldindan to'xtatishi shart.
            W.advance(10000.0)           # ABADIY QOTISH (WDT ishga tushadi)
            raise OSError("ETIMEDOUT")
        W.advance(0.05)
        t = topic.decode() if isinstance(topic, bytes) else topic
        p = msg.decode() if isinstance(msg, bytes) else msg
        W.published.append((t, p))

    def check_msg(self):
        self.sock.setblocking(False)
        if W.broker in ("down", "hang"):
            raise OSError("ulanish uzilgan")
        self.sock.setblocking(True)      # <-- timeout shu yerda YO'QOLADI
        return None


def _install_umqtt():
    pkg = types.ModuleType("umqtt")
    pkg.__path__ = []
    sim = types.ModuleType("umqtt.simple")
    sim.MQTTClient = FakeMQTTClient
    sys.modules["umqtt"] = pkg
    sys.modules["umqtt.simple"] = sim
    return sim


def _install_misc():
    import json
    import gc as _gc
    sys.modules["ujson"] = json                   # MicroPython'da ujson == json
    if not hasattr(_gc, "mem_free"):
        _gc.mem_free = lambda: 90000              # CPython'da yo'q

    # urequests - OTA uchun (testlarda tarmoqqa chiqmaydi)
    ur = types.ModuleType("urequests")

    class _Resp:
        status_code = 599
        raw = None

        def close(self):
            pass

    ur.get = lambda url, **kw: _Resp()
    sys.modules["urequests"] = ur


def install_all():
    _install_misc()
    _install_time()
    _install_machine()
    _install_network()
    _install_socket()
    _install_ssl()
    _install_select()
    _install_ntptime()
    _install_umqtt()
