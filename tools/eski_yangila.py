"""Eski (3.0) proshivkani MQTT orqali yangilash - sinov.

Eski kod har 20 s da MQTT ping yuboradi, fayl qabul qilayotganda ham; ping
bo'lak bilan to'qnashsa TLS yozish qotadi -> WDT 120 s. Bu skript:
  - bo'lakni faqat ping oynasidan uzoqda yuboradi (plata uptime'idan hisoblab);
  - plata qayta yonsa ONLINE ni kutib davom etadi;
  - tayyor .new fayllarni (CRC mos) qayta yubormaydi.

0-bosqich (ko'prik, 21.12): avval kichik esp32_solyarka/eski_kopru/q11.py
yuboriladi va COMMIT qilinadi. 3.0 yuklovchisi uni q10 dan keyin yuklaydi va
u heap'ni WiFi/TLS dan oldin qoziqlaydi (3.8 dagi tuzatish). Ko'priksiz 3.0 da
deyarli har faylda TLS qotib plata qayta yonadi (bitta o'tish 30-50+ daqiqa);
ko'prik bilan bo'laklar 7-11 s da o'tadi. Faqat 10 qismli 3.0 uchun.
q11.py da izoh yo'q (izoh ham kompilyatsiya qilinib heap'ni kengaytiradi). Heap
ko'prikdan oldin kengayib ulgursa (~4 dan 1-2), q11 platani 8 martagacha qayta
yuklaydi (RTC K1..K8) va upd_pending hisobini qaytaradi - aks holda 3.0
yuklovchisi 3 yonishdan keyin ko'prikni bekor qiladi (22.12 da shunday bo'lgan).
Ishlatish: python tools/eski_yangila.py QURILMA PAPKA 0 1500  (holat: tools/ey_holat_<QURILMA>.json)
Tugagach albatta: python tools/uzoq.py -q QURILMA --papka PAPKA yangila  (app.py yuklovchisi va sahifa.html)
"""
import os, re, sys, time, json, zlib, base64, subprocess

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import uzoq  # noqa

QUR, PAPKA = sys.argv[1], sys.argv[2]
FAZA = float(sys.argv[3]) if len(sys.argv) > 3 else 10.0   # ping uptime % 20 da qayerda
SKIP = {"sahifa.html"}   # eski sahifa yangi kod bilan ham ishlaydi, yangisini "uzoq yangila" yuboradi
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


def onlayn_kut(beri, sekund=8100):
    # 3.0 TLS ga xotira topolmay qolsa (MPI_ALLOC_FAILED) o'zi faqat 30 daqiqa,
    # yana ulanolmasa 60 daqiqa aloqasizlikdan keyin qayta yonadi (27.12 da shunday
    # bo'lgan). Shu ikkalasidan uzunroq kutiladi; kutish plataga zarar qilmaydi.
    # ONLINE xabari (QoS0, saqlanmaydi) o'tkazib yuborilishi mumkin: kompyuter
    # MQTT ulanishi o'sha payt uzilgan bo'lsa yoki plata xato aniqlanishidan
    # oldin qayta yongan bo'lsa. Shuning uchun 5 daqiqa jimlikdan keyin har
    # 2 daqiqada bitta STATUS so'rovi yuboriladi (3.0 da yakka STATUS xavfsiz).
    t0 = time.time()
    t_end = t0 + sekund
    keyingi = t0 + 300
    while time.time() < t_end:
        if tr.online_ts >= beri:
            time.sleep(3)
            return True
        if time.time() >= keyingi:
            keyingi = time.time() + 120
            try:
                b.buyruq("STATUS", ok="STATUS|", timeout=20, urinish=1)
                log("plata STATUS ga javob berdi (ONLINE xabari o'tkazib yuborilgan)")
                return True
            except uzoq.Xato:
                pass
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


KOPRU = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "esp32_solyarka", "eski_kopru", "q11.py")
ESKI_QISMLAR = 10


def upd_holat():
    r = b.buyruq("STATUS", ok="STATUS|", timeout=20, urinish=2)
    m = re.search(r"\|upd=([^|]+)", r)
    return m.group(1) if m else "?"


def kopru(tayyor, saqla, t0):
    """0-bosqich: q11.py ko'prigini o'rnatadi va tasdiqlanishini kutadi."""
    if tayyor.get("_kopru") == "ok":
        return
    data = open(KOPRU, "rb").read()
    crc = "{:08x}".format(zlib.crc32(data) & 0xFFFFFFFF)
    royxat = ",".join("q%02d.py" % i for i in range(1, ESKI_QISMLAR + 2))
    while tayyor.get("_kopru") != "commit":
        try:
            r = fayl_yubor("q11.py", data)
            if not r.startswith("PUTDONE|") or r.split("|")[3] != crc:
                raise uzoq.Xato("q11.py: PUTDONE mos emas ({})".format(r))
            log("ko'prik yuborildi ({:.0f} s). COMMIT...".format(time.time() - t0))
            try:
                b.buyruq("COMMIT", royxat, ok="OK|COMMIT", urinish=1, timeout=25)
            except uzoq.Xato:
                # javob yo'qolgan bo'lishi mumkin: plata qaytgach upd= dan bilamiz
                if not onlayn_kut(time.time() - 1):
                    sys.exit("plata 2 soatda qaytmadi - shu buyruqni qayta bering, qolgan joyidan davom etadi")
                if upd_holat() in ("yoq", "?"):
                    raise
            tayyor["_kopru"] = "commit"
            saqla()
        except uzoq.Xato as e:
            log("XATO (ko'prik):", e, "- plata qayta ulanishini kutyapman")
            if not onlayn_kut(time.time() - 1):
                sys.exit("plata 2 soatda qaytmadi - shu buyruqni qayta bering, qolgan joyidan davom etadi")
    # qayta yonish + 180 s tasdiq (eski kod upd_pending ni shunda o'chiradi)
    t_end = time.time() + 900
    time.sleep(60)
    while time.time() < t_end:
        try:
            u = upd_holat()
            log("ko'prik tasdig'i: upd =", u)
            if u == "yoq":
                tayyor["_kopru"] = "ok"
                saqla()
                log("ko'prik o'rnatildi ({:.0f} s)".format(time.time() - t0))
                return
        except uzoq.Xato as e:
            log("holat o'qilmadi:", e)
        time.sleep(30)
    sys.exit("ko'prik 15 daqiqada tasdiqlanmadi")


def oldingilar(fayllar, hajm):
    """OLDINGI ishga tushirishda yuborilgan fayllardan platada qolmaganlari.
    3.0 COMMIT yo'q .new faylni JIM o'tkazib yuboradi - aralash kod qolardi,
    shuning uchun holat fayliga ishonmay platadan so'raladi. Shu ishga
    tushirishda yuborilganlar PUTDONE CRC bilan tasdiqlangan, so'ralmaydi.
    LS javobi uzun: 3.0 da shu yozishda TLS qotib, plata qayta yonishi mumkin.
    Shu sabab ko'pi bilan 2 marta; javob bo'lmasa hammasi qayta yuboriladi
    (ilgari LS javobsiz qolsa dastur abadiy aylanardi, 24.12)."""
    for _ in range(2):
        try:
            r = b.buyruq("LS", ok="LS|", timeout=30, urinish=1)
            bor = dict(x.rpartition(":")[::2] for x in r.split("|", 1)[1].split(","))
            return [f for f in fayllar if bor.get(f + ".new") != str(hajm[f])]
        except uzoq.Xato as e:
            log("fayllar ro'yxati olinmadi:", e, "- plata qayta ulanishini kutyapman")
            if not onlayn_kut(time.time() - 1):
                sys.exit("plata 2 soatda qaytmadi - shu buyruqni qayta bering, qolgan joyidan davom etadi")
    return fayllar


def main():
    # Eski kodda CRC/STATUS so'rovi (fayllarni o'qish) TLS xotirasini yeydi va
    # keyingi javob qotadi -> faqat PUT yuboriladi. Tayyor fayllar PUTDONE dan
    # lokal holat fayliga yoziladi (.new platada qayta yonishda saqlanadi).
    t0 = time.time()
    # Qismlar DOIM hozirgi main.py dan yig'iladi ("uzoq yangila" kabi): aks holda
    # papkada qolib ketgan eski yig'ma zavod platasiga ketishi mumkin edi.
    log("qismlar yig'ilmoqda...")
    subprocess.run([sys.executable, os.path.join(uzoq.ROOT, "tools", "qism_yasash.py")],
                   check=True, stdout=subprocess.DEVNULL)
    # Holat har plata uchun ALOHIDA fayl (Codex #07): umumiy fayl bo'lsa,
    # 1-platadan keyin 2-platada ko'prik va fayllar "tayyor" deb tashlab
    # ketilardi. Ichida yuborilayotgan to'plam izi ham bor: kod o'zgargan
    # bo'lsa eski holat ishlatilmaydi.
    holat_f = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ey_holat_{}.json".format(QUR))
    fayllar = sorted(f for f in os.listdir(uzoq.QISMLAR) if re.fullmatch(r"q\d\d\.py", f)) + ["sahifa.html"]
    local = {f: open(os.path.join(uzoq.QISMLAR, f), "rb").read() for f in fayllar}
    lcrc = {f: "{:08x}".format(zlib.crc32(d) & 0xFFFFFFFF) for f, d in local.items()}
    iz = "{:08x}".format(zlib.crc32((",".join(lcrc[f] for f in fayllar) + open(KOPRU, "rb").read().hex()).encode()) & 0xFFFFFFFF)
    tayyor = json.load(open(holat_f)) if os.path.exists(holat_f) else {}
    if tayyor.get("_qur") != QUR or tayyor.get("_iz") != iz:
        if tayyor:
            log("holat fayli boshqa plata/kodga tegishli - boshidan boshlanadi")
        tayyor = {"_qur": QUR, "_iz": iz}
    kopru(tayyor, lambda: json.dump(tayyor, open(holat_f, "w")), t0)
    qayta_yonish = 0
    eski = [f for f in fayllar if tayyor.get(f) == lcrc[f]]
    if eski:
        yoq = oldingilar(eski, {f: len(local[f]) for f in eski})
        log("oldin yuborilgan {} ta fayldan qayta yuboriladi: {}".format(len(eski), ", ".join(yoq) or "yo'q"))
        for f in yoq:
            tayyor.pop(f, None)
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
                sys.exit("plata 2 soatda qaytmadi - shu buyruqni qayta bering, qolgan joyidan davom etadi")
            log("plata qaytdi")
    log("hammasi yuborildi ({:.0f} s, {} marta uzildi). COMMIT...".format(time.time() - t0, qayta_yonish))
    beri = time.time() - 5
    # COMMIT dan keyin .new lar qolmaydi: muvaffaqiyatsiz tugasa keyingi ishga
    # tushishda fayllar qayta yuborilsin, faqat ko'prik holati saqlanadi.
    json.dump({k: v for k, v in tayyor.items() if k[0] == "_"}, open(holat_f, "w"))
    try:
        b.commit(fayllar)
        # 3.0 dan keyin yuklovchi hali eski: app.py ni keyin "uzoq yangila" almashtiradi.
        # SKIP fayllar yuborilmagan - ularni ham "uzoq yangila" solishtiradi.
        b.tugashini_kut({f: c for f, c in lcrc.items() if f not in SKIP}, beri)
    except uzoq.Xato as e:
        sys.exit("YAKUNIY TEKSHIRUV O'TMADI: {}".format(e))
    os.remove(holat_f)
    log("jami {:.0f} s".format(time.time() - t0))
    log('OXIRGI QADAM (yangi yuklovchi va telefon sahifasi): python tools/uzoq.py -q {} --papka "{}" yangila'.format(QUR, PAPKA))

main()
