#!/usr/bin/env python
"""
Solyarka ESP32 ni MASOFADAN boshqarish (o'z broker, wss 443) yoki USB orqali (--serial).

Misollar:
  python tools/uzoq.py -q solyarka3 holat
  python tools/uzoq.py -q solyarka3 wifi-set "TarmoqNomi" parol123
  python tools/uzoq.py -q solyarka3 wifi-add "Boshqa_tarmoq" parol123
  python tools/uzoq.py -q solyarka3 cfg 120 28.65 3438      # sensor_sm litr_sm sigim
  python tools/uzoq.py -q solyarka3 yangila                  # kodni yangilash
  python tools/uzoq.py -q solyarka3 qaytar                   # eski kodga qaytish
  python tools/uzoq.py --serial COM3 -q solyarka3 holat      # USB orqali sinash

Buyruqlar: holat, skan, wifi-royxat, wifi-set, wifi-add, wifi-del, cfg, pin, nom,
           reboot, fayllar, yangila, qaytar, bekor

PIN va broker paroli qurilma papkasidagi sozlama.json / mqtt_config.json dan olinadi
(papka: --papka yoki quyidagi QURILMALAR). Hech biri ekranga chiqarilmaydi.
"""
import argparse
import base64
import json
import os
import queue
import re
import ssl
import subprocess
import sys
import threading
import time
import uuid
import zlib

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DESKTOP = os.path.join(os.path.expanduser("~"), "Desktop", "solyarka-datchik")
QURILMALAR = {
    "solyarka1": os.path.join(DESKTOP, "qurilma"),
    "solyarka3": os.path.join(DESKTOP, "qurilma_zavod3"),
}
OWN_BROKER = "mixtron-broker-production.up.railway.app"
QISMLAR = os.path.join(ROOT, "esp32_solyarka", "qismlar")

try:
    sys.stdout.reconfigure(errors="replace")
except Exception:
    pass


class Xato(Exception):
    pass


# --------------------------------------------------------------------------- transport

class MQTTTransport:
    def __init__(self, qurilma, cfg):
        import paho.mqtt.client as mqtt
        self.cmd_topic = qurilma + "/command"
        self.rep_topic = qurilma + "/reply"
        self.online_ts = 0
        self.q = queue.Queue()
        self.ok = threading.Event()
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                        client_id="uzoq-" + uuid.uuid4().hex[:8], transport="websockets")
        c.ws_set_options(path="/mqtt")
        c.tls_set(cert_reqs=ssl.CERT_REQUIRED)
        c.username_pw_set(cfg["user"], cfg["password"])

        def on_connect(cl, ud, flags, rc, props=None):
            if getattr(rc, "value", rc) == 0:
                cl.subscribe(self.rep_topic, qos=0)
                self.ok.set()
            else:
                print("Broker ulanishni rad etdi:", rc)

        def on_message(cl, ud, msg):
            t = msg.payload.decode("utf-8", "replace")
            if t.startswith("ONLINE|"):
                self.online_ts = time.time()     # _drain() o'chirsa ham yo'qolmaydi
            self.q.put(t)

        c.on_connect = on_connect
        c.on_message = on_message
        c.connect(OWN_BROKER, 443, keepalive=30)
        c.loop_start()
        if not self.ok.wait(15):
            raise Xato("brokerga ulanib bo'lmadi (internet yoki broker parolini tekshiring)")
        time.sleep(0.5)             # obuna brokerda ro'yxatdan o'tsin
        self.c = c

    def send(self, line):
        self.c.publish(self.cmd_topic, line, qos=1)

    def close(self):
        try:
            self.c.loop_stop()
            self.c.disconnect()
        except Exception:
            pass


class SerialTransport:
    def __init__(self, port, verbose=False):
        import serial
        # DTR/RTS ochilishda tushirilgan holda: aks holda ESP32 qayta yuklanib ketadi
        self.s = serial.Serial()
        self.s.port = port
        self.s.baudrate = 115200
        self.s.timeout = 0.2
        self.s.dtr = False
        self.s.rts = False
        self.s.open()
        self.q = queue.Queue()
        self.stop = False
        self.verbose = verbose
        self.t = threading.Thread(target=self._read, daemon=True)
        self.t.start()

    def _read(self):
        buf = b""
        while not self.stop:
            try:
                d = self.s.read(256)
            except Exception:
                return
            if not d:
                continue
            buf += d
            while b"\n" in buf:
                ln, buf = buf.split(b"\n", 1)
                t = ln.decode("utf-8", "replace").strip()
                if t.startswith("REPLY|"):
                    self.q.put(t[6:])
                elif self.verbose and t:
                    print("   [qurilma]", t)

    def send(self, line):
        self.s.write(line.encode() + b"\n")

    def close(self):
        self.stop = True
        time.sleep(0.3)
        self.s.close()


# --------------------------------------------------------------------------- boshqaruv

class Boshqaruv:
    def __init__(self, tr, pin, serial_mode):
        self.tr = tr
        self.pin = pin
        self.serial = serial_mode
        self.build = True

    def _drain(self):
        try:
            while True:
                self.tr.q.get_nowait()
        except queue.Empty:
            pass

    def kut(self, prefikslar, timeout):
        """Prefikslardan biri bilan boshlanadigan javobni kutadi. ERR bo'lsa Xato."""
        t_end = time.time() + timeout
        while time.time() < t_end:
            try:
                r = self.tr.q.get(timeout=max(0.1, min(1.0, t_end - time.time())))
            except queue.Empty:
                continue
            if r.startswith("ERR|"):
                raise Xato(r[4:])
            for p in prefikslar_list(prefikslar):
                if r.startswith(p):
                    return r
        return None

    def buyruq(self, nom, rest="", ok=None, timeout=15, urinish=3):
        """K|PIN|NOM|rest yuboradi, kutilgan javobni qaytaradi."""
        ok = ok or ("OK|" + nom)
        line = "K|{}|{}|{}".format(self.pin, nom, rest) if rest != "" else "K|{}|{}".format(self.pin, nom)
        for _ in range(urinish):
            self._drain()
            self.tr.send(line)
            r = self.kut(ok, timeout)
            if r is not None:
                return r
        raise Xato("javob yo'q ({}). Qurilma oflayn bo'lishi mumkin".format(nom))

    # ---- yuqori darajadagi amallar

    def holat(self):
        r = self.buyruq("STATUS", ok="STATUS|")
        parts = r.split("|")
        print("Qurilma:", parts[1])
        for kv in parts[2:]:
            k, _, v = kv.partition("=")
            print("  {:8s} {}".format(k, v))
        return r

    def fayl_yubor(self, yol, nom, bolak):
        data = open(yol, "rb").read()
        crc = zlib.crc32(data) & 0xFFFFFFFF
        n = max(1, (len(data) + bolak - 1) // bolak)
        for i in range(n):
            b64 = base64.b64encode(data[i * bolak:(i + 1) * bolak]).decode()
            rest = "{}|{}|{}|{}".format(nom, i, n, b64)
            for urin in range(6):
                self._drain()
                self.tr.send("K|{}|PUT|{}".format(self.pin, rest))
                r = self.kut(("ACK|{}|{}".format(nom, i), "PUTDONE|{}|".format(nom), "NAK|{}|".format(nom)), 12)
                if r is None:
                    continue
                if r.startswith("NAK|"):
                    raise Xato("{}: qurilma boshqa bo'lak kutdi ({})".format(nom, r))
                break
            else:
                raise Xato("{}: {}-bo'lakka javob yo'q".format(nom, i))
            if r.startswith("PUTDONE|"):
                _, _, size, rcrc = r.split("|")[:4]
                if int(size) != len(data) or int(rcrc, 16) != crc:
                    raise Xato("{}: yuborilgan fayl buzildi (hajm/CRC mos emas)".format(nom))
        # oxirgi bo'lakning PUTDONE javobi kelmagan bo'lsa ham CRC bilan tasdiqlaymiz
        if not r.startswith("PUTDONE|"):
            r = self.buyruq("CRC", nom + ".new", ok="CRC|")
            if r.split("|")[1].split(":")[1] != "{:08x}".format(crc):
                raise Xato("{}: CRC mos emas".format(nom))
        return crc

    def yangila(self, bolak):
        if self.build:
            print("Qismlar yig'ilmoqda...")
            subprocess.run([sys.executable, os.path.join(ROOT, "tools", "qism_yasash.py")],
                           check=True, stdout=subprocess.DEVNULL)
        fayllar = sorted(f for f in os.listdir(QISMLAR) if re.fullmatch(r"q\d\d\.py", f)) + ["sahifa.html"]
        # Oldingi uzilgan yuborishdan qolgan .new fayllar o'chiriladi: aks holda
        # COMMIT ularni ham (chala bo'lsa ham) yangi fayl deb qo'llaydi (18.12).
        try:
            self.buyruq("ABORT", ok="OK|ABORT", timeout=15, urinish=2)
        except Xato:
            if self.serial:
                raise
            print("ABORT javobi kelmadi - plata qayta ulanishini kutyapman...")
            if not self.online_kut(300, time.time() - 1):
                raise
            self.buyruq("ABORT", ok="OK|ABORT", timeout=15, urinish=2)
        local = {f: zlib.crc32(open(os.path.join(QISMLAR, f), "rb").read()) & 0xFFFFFFFF for f in fayllar}
        beri = time.time()
        try:
            r = self.buyruq("CRC", ",".join(fayllar), ok="CRC|", timeout=20)
        except Xato:
            if self.serial:
                raise
            print("CRC javobi kelmadi - plata qayta ulanishini kutyapman...")
            if not self.online_kut(300, beri):
                raise
            r = self.buyruq("CRC", ",".join(fayllar), ok="CRC|", timeout=20)
        qurilmada = {}
        for item in r.split("|", 1)[1].split(","):
            k, _, v = item.partition(":")
            qurilmada[k] = v
        ozgargan = [f for f in fayllar if qurilmada.get(f) != "{:08x}".format(local[f])]
        # Yuklovchi (app.py) alohida so'raladi: 3.5 dan eski kod uni qabul
        # qilmaydi (CRC so'rovi xato beradi) - shunda u o'tkazib yuboriladi.
        app_crc = zlib.crc32(open(os.path.join(QISMLAR, "app.py"), "rb").read()) & 0xFFFFFFFF
        try:
            ra = self.buyruq("CRC", "app.py", ok="CRC|", timeout=10, urinish=1)
            if ra.split("|", 1)[1].partition(":")[2] != "{:08x}".format(app_crc):
                fayllar.append("app.py")
                local["app.py"] = app_crc
                ozgargan.append("app.py")
        except Xato:
            print("Qurilma app.py yangilashni qo'llamaydi (3.5 dan eski kod) - yuklovchi o'tkazildi.")
        yoq = [k for k in qurilmada if k not in fayllar]
        if not ozgargan:
            print("Kod bir xil - yangilanish kerak emas.")
            return
        print("O'zgargan fayllar:", ", ".join(ozgargan))
        t0 = time.time()
        for f in ozgargan:
            # Zaif WiFi'da plata TLS ichida qotib, 120 s da WDT bilan qayta
            # yonishi mumkin (17.12 sinov). Shunda qaytib ulanishini kutib,
            # faylni boshidan qayta yuboramiz. Tayyor .new fayllar saqlanadi.
            for urin in range(3):
                beri = time.time()
                try:
                    self.fayl_yubor(os.path.join(QISMLAR, f), f, bolak)
                    break
                except Xato as e:
                    if urin == 2 or self.serial:
                        raise
                    print("  {} - plata qayta ulanishini kutyapman...".format(e))
                    if not self.online_kut(300, beri):
                        raise Xato("plata 5 daqiqada qaytib ulanmadi")
                    print("  qayta urinish:", f)
            print("  yuborildi:", f)
        print("Yuborish tugadi ({:.0f} s). Qo'llanmoqda...".format(time.time() - t0))
        beri = time.time() - 5
        self.commit(fayllar)
        print("Qurilma qayta yuklanmoqda va yangi kodni sinaydi (180 s, MQTT ulanishi shart)...")
        self.tugashini_kut({f: "{:08x}".format(local[f]) for f in fayllar}, beri)

    def commit(self, fayllar):
        """COMMIT yuboradi. Javob yo'qolsa ham xato EMAS: plata uni bajargan
        bo'lishi mumkin - natijani tugashini_kut (fw, upd, CRC) aniqlaydi.
        Plata ERR qaytarsa, Xato chiqadi."""
        try:
            self.buyruq("COMMIT", ",".join(fayllar), ok="OK|COMMIT", urinish=1, timeout=25)
        except Xato as e:
            if "javob yo'q" not in str(e):
                raise
            print("COMMIT javobi kelmadi - natija holatdan aniqlanadi")

    def online_kut(self, sekund, beri=None):
        """Plata qayta ulanib ONLINE yuborishini kutadi (MQTT). beri - shu
        paytdan keyin kelgan ONLINE ham hisoblanadi (navbatdan o'chgan bo'lsa ham).
        ONLINE QoS0 va saqlanmaydi - o'tkazib yuborilishi mumkin, plata esa umuman
        qayta yonmagan ham bo'lishi mumkin (Codex #14). Shu sabab 20 s dan keyin
        har 60 s da STATUS so'raladi: javob bersa, plata aloqada."""
        t0 = time.time()
        t_end = t0 + sekund
        keyingi = t0 + 20
        while time.time() < t_end:
            if beri and getattr(self.tr, "online_ts", 0) >= beri:
                time.sleep(3)
                return True
            if time.time() >= keyingi:
                keyingi = time.time() + 60
                try:
                    self.buyruq("STATUS", ok="STATUS|", timeout=12, urinish=1)
                    return True
                except Xato:
                    pass
                continue
            try:
                r = self.tr.q.get(timeout=2)
            except queue.Empty:
                continue
            if r and r.startswith("ONLINE|"):
                time.sleep(3)
                return True
        return False

    def tugashini_kut(self, crc=None, beri=None, tasdiq_s=900):
        """COMMIT dan keyingi YAKUNIY tekshiruv (Codex #17). Plata qaytib ulanishi,
        kutilgan versiyada ishlashi, 180 s sinovdan o'tib tasdiqlanishi (upd=yoq)
        va (crc berilsa) platadagi fayllar CRC i kompyuterdagi bilan bir xilligi
        tekshiriladi. Birortasi bajarilmasa Xato - skript xato kodi bilan tugaydi."""
        kutilgan = fw_versiya()
        beri = beri or time.time() - 5
        if not self.online_kut(600, beri):
            raise Xato("plata COMMIT dan keyin 10 daqiqada qaytib ulanmadi")
        print("Qurilma qayta ulandi. Kutilgan versiya:", kutilgan)
        t_end = time.time() + tasdiq_s
        fw = upd = "?"
        while time.time() < t_end:
            try:
                r = self.buyruq("STATUS", ok="STATUS|", timeout=15, urinish=1)
                kv = dict(x.partition("=")[::2] for x in r.split("|")[2:])
                fw, upd = kv.get("fw", "?"), kv.get("upd", "?")
                print("  holat: fw={} upd={} up={}".format(fw, upd, kv.get("up", "?")))
                # Yangilanish kutilayotganda eski fw - plata hali qayta yonmagan;
                # faqat upd=yoq bilan eski fw haqiqiy muvaffaqiyatsizlik.
                if fw != kutilgan and upd == "yoq":
                    raise Xato("plata fw={} da ishlayapti, kutilgan {} (eski versiyaga qaytgan)".format(fw, kutilgan))
                if upd == "yoq":
                    break
            except Xato as e:
                if "kutilgan" in str(e):
                    raise
                print("  holat o'qilmadi:", e)
            time.sleep(30)
        else:
            raise Xato("yangi kod {} daqiqada tasdiqlanmadi (fw={} upd={})".format(tasdiq_s // 60, fw, upd))
        if crc:
            nomlar = sorted(crc)
            r = self.buyruq("CRC", ",".join(nomlar), ok="CRC|", timeout=20)
            qur = dict(x.partition(":")[::2] for x in r.split("|", 1)[1].split(","))
            mos_emas = [n for n in nomlar if qur.get(n) != crc[n]]
            if mos_emas:
                raise Xato("platadagi fayllar mos emas: " + ", ".join(mos_emas))
        print("TASDIQLANDI: fw={} upd=yoq{}".format(fw, ", {} ta fayl CRC mos".format(len(crc)) if crc else ""))
        return True


def fw_versiya():
    """Kompyuterdagi main.py dagi FW_VERSION - plata shu versiyada ishlashi kerak."""
    m = re.search(r'^FW_VERSION = "([^"]+)"', open(os.path.join(ROOT, "esp32_solyarka", "main.py"),
                                                   encoding="utf-8").read(), re.M)
    return m.group(1) if m else "?"


def prefikslar_list(p):
    return (p,) if isinstance(p, str) else tuple(p)


# --------------------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser(description="Solyarka ESP32 masofaviy boshqaruv")
    ap.add_argument("-q", "--qurilma", default="solyarka3")
    ap.add_argument("--papka", help="mqtt_config.json va sozlama.json joylashgan papka")
    ap.add_argument("--serial", metavar="COM", help="MQTT o'rniga USB (masalan COM3)")
    ap.add_argument("--bolak", type=int, help="fayl bo'lagi hajmi (bayt, standart: MQTT 1500, serial 150)")
    ap.add_argument("-v", "--batafsil", action="store_true", help="serial: qurilma chiqishini ham ko'rsat")
    ap.add_argument("--build-yoq", action="store_true", help="yangila: qismlarni qayta yig'masdan mavjudini yuborish")
    ap.add_argument("buyruq")
    ap.add_argument("args", nargs="*")
    a = ap.parse_args()

    papka = a.papka or QURILMALAR.get(a.qurilma)
    if not papka or not os.path.isdir(papka):
        sys.exit("Qurilma papkasi topilmadi: --papka bering")
    try:
        pin = json.load(open(os.path.join(papka, "sozlama.json")))["pin"]
        cfg = json.load(open(os.path.join(papka, "mqtt_config.json")))
    except Exception as e:
        sys.exit("sozlama.json / mqtt_config.json o'qilmadi: {}".format(e))

    try:
        tr = SerialTransport(a.serial, a.batafsil) if a.serial else MQTTTransport(a.qurilma, cfg)
        b = Boshqaruv(tr, pin, bool(a.serial))
        b.build = not a.build_yoq
        c, x = a.buyruq, a.args
        bolak = a.bolak or (150 if a.serial else 1500)   # 21.12: heap tuzatishidan keyin 1500 barqaror
        if c == "holat":
            b.holat()
        elif c == "skan":
            r = b.buyruq("SCAN", ok="SCAN|", timeout=25)
            print("Ko'rinadigan tarmoqlar:", r.split("|", 1)[1])
        elif c == "wifi-royxat":
            print("Saqlangan tarmoqlar (birinchisi asosiy):", b.buyruq("WIFI_LIST", ok="WIFI_LIST|").split("|", 1)[1:])
        elif c in ("wifi-set", "wifi-add"):
            if len(x) != 2:
                sys.exit("Ishlatish: {} SSID PAROL".format(c))
            nom = "WIFI_SET" if c == "wifi-set" else "WIFI_ADD"
            print(b.buyruq(nom, "{}|{}".format(x[0], x[1])))
            if c == "wifi-set":
                print("Qurilma yangi tarmoqqa ulanadi. Ulanmasa eskisiga o'zi qaytadi.")
                print("Tekshirish: 'holat' (ssid=... qaysi tarmoqda ekanini ko'rsatadi) - 1-2 daqiqadan keyin.")
        elif c == "wifi-del":
            print(b.buyruq("WIFI_DEL", x[0]))
        elif c == "cfg":
            if len(x) != 3:
                sys.exit("Ishlatish: cfg SENSOR_SM LITR_SM SIGIM")
            print(b.buyruq("SET_CFG", "|".join(x)))
        elif c == "pin":
            print(b.buyruq("SET_PIN", x[0]))
            print("DIQQAT: yangi PIN ni qurilma papkasidagi sozlama.json ga ham yozing.")
        elif c == "nom":
            print(b.buyruq("NAME", x[0]))
            print("Qurilma yangi nom bilan qayta yuklanadi; keyingi buyruqlarda -q", x[0])
        elif c == "reboot":
            print(b.buyruq("REBOOT"))
        elif c == "fayllar":
            print(b.buyruq("LS", ok="LS|").split("|", 1)[1].replace(",", "\n"))
        elif c == "yangila":
            b.yangila(bolak)
        elif c == "qaytar":
            print(b.buyruq("ROLLBACK"))
        elif c == "bekor":
            print(b.buyruq("ABORT"))
        else:
            sys.exit("Noma'lum buyruq: " + c)
        tr.close()
    except Xato as e:
        print("XATO:", e)
        sys.exit(1)


if __name__ == "__main__":
    main()
