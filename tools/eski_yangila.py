"""Eski (3.0) proshivkani MQTT orqali yangilash - sinov.

Eski kod har 20 s da MQTT ping yuboradi, fayl qabul qilayotganda ham; ping
bo'lak bilan to'qnashsa TLS yozish qotadi -> WDT 120 s. Bu skript:
  - bo'lakni faqat ping oynasidan uzoqda yuboradi (plata uptime'idan hisoblab);
  - plata qayta yonsa ONLINE ni kutib davom etadi;
  - tayyor .new fayllarni (CRC mos) qayta yubormaydi.
Ishlatish: python tools/eski_yangila.py QURILMA PAPKA 0 1500  (holat: tools/ey_holat.json)
"""
import os, re, sys, time, json, zlib, base64

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import uzoq  # noqa

QUR, PAPKA = sys.argv[1], sys.argv[2]
FAZA = float(sys.argv[3]) if len(sys.argv) > 3 else 10.0   # ping uptime % 20 da qayerda
SKIP = {"sahifa.html"}   # platadagi bilan bir xil
BOLAK = int(sys.argv[4]) if len(sys.argv) > 4 else 600
XAVF_OLDIN, XAVF_KEYIN = 0.0, 0.0      # ping atrofidagi taqiqlangan oyna (s)

pin = json.load(open(os.path.join(PAPKA, "sozlama.json")))["pin"]
cfg = json.load(open(os.path.join(PAPKA, "mqtt_config.json")))
tr = uzoq.MQTTTransport(QUR, cfg)
b = uzoq.Boshqaruv(tr, pin, False)

ref = {"up": None, "t": None}
_asl = tr.c.on_message


def on_message(cl, ud, msg):
    t = msg.payload.decode("utf-8", "replace")
    m = re.search(r"\|up=(\d+)", t)
    if m and (t.startswith("ONLINE|") or t.startswith("STATUS|")):
        ref["up"], ref["t"] = int(m.group(1)), time.time()
    _asl(cl, ud, msg)


tr.c.on_message = on_message


def uptime():
    return ref["up"] + (time.time() - ref["t"])


def faza():
    return (uptime() - FAZA) % 20.0      # 0 = ping payti


def xavfsiz_kut():
    if ref["up"] is None:
        return
    while True:
        f = faza()
        if XAVF_KEYIN <= f <= 20.0 - XAVF_OLDIN:
            return
        time.sleep(0.2)


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def onlayn_kut(beri, sekund=1500):
    t_end = time.time() + sekund
    while time.time() < t_end:
        if tr.online_ts >= beri:
            time.sleep(3)
            return True
        time.sleep(1)
    return False


def crc_sorov(nomlar):
    r = b.buyruq("CRC", ",".join(nomlar), ok="CRC|", timeout=20, urinish=2)
    out = {}
    for item in r.split("|", 1)[1].split(","):
        k, _, v = item.partition(":")
        out[k] = v
    return out


def fayl_yubor(nom, data):
    n = max(1, (len(data) + BOLAK - 1) // BOLAK)
    for i in range(n):
        b64 = base64.b64encode(data[i * BOLAK:(i + 1) * BOLAK]).decode()
        xavfsiz_kut()
        log("  {} {}/{}".format(nom, i + 1, n))
        b._drain()
        tr.send("K|{}|PUT|{}|{}|{}|{}".format(pin, nom, i, n, b64))
        r = b.kut(("ACK|{}|{}".format(nom, i), "PUTDONE|{}|".format(nom), "NAK|{}|".format(nom)), 12)
        if r is None or r.startswith("NAK|"):
            raise uzoq.Xato("{}: {}-bo'lak javobsiz/NAK ({})".format(nom, i, r))
    return r


def main():
    # Eski kodda CRC/STATUS so'rovi (fayllarni o'qish) TLS xotirasini yeydi va
    # keyingi javob qotadi -> faqat PUT yuboriladi. Tayyor fayllar PUTDONE dan
    # lokal holat fayliga yoziladi (.new platada qayta yonishda saqlanadi).
    t0 = time.time()
    holat_f = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ey_holat.json")
    fayllar = sorted(f for f in os.listdir(uzoq.QISMLAR) if re.fullmatch(r"q\d\d\.py", f)) + ["sahifa.html"]
    local = {f: open(os.path.join(uzoq.QISMLAR, f), "rb").read() for f in fayllar}
    lcrc = {f: "{:08x}".format(zlib.crc32(d) & 0xFFFFFFFF) for f, d in local.items()}
    tayyor = json.load(open(holat_f)) if os.path.exists(holat_f) else {}
    qayta_yonish = 0
    while True:
        kerak = [f for f in fayllar if tayyor.get(f) != lcrc[f] and f not in SKIP]
        log("qolgan fayllar:", ", ".join(kerak) or "yo'q")
        try:
            for f in kerak:
                r = fayl_yubor(f, local[f])
                if not r.startswith("PUTDONE|") or r.split("|")[3] != lcrc[f]:
                    raise uzoq.Xato("{}: PUTDONE mos emas ({})".format(f, r))
                tayyor[f] = lcrc[f]
                json.dump(tayyor, open(holat_f, "w"))
                log("  tayyor:", f, "({:.0f} s)".format(time.time() - t0))
            break
        except uzoq.Xato as e:
            qayta_yonish += 1
            log("XATO:", e, "- plata qayta ulanishini kutyapman")
            if not onlayn_kut(time.time() - 1):
                sys.exit("plata 10 daqiqada qaytmadi")
            log("plata qaytdi")
    log("hammasi yuborildi ({:.0f} s, {} marta uzildi). COMMIT...".format(time.time() - t0, qayta_yonish))
    b.buyruq("COMMIT", ",".join(fayllar), ok="OK|COMMIT", urinish=1, timeout=25)
    b.tugashini_kut()
    log("jami {:.0f} s".format(time.time() - t0))

main()
