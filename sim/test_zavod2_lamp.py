"""
Zavod2 chiroq rejimi (GPIO27, optron moduli) sinovi.

Chiroq yonsa pin 0 bo'ladi -> ON, soat sanaladi. Haqiqiy esp32_zavod2/main.py
kodi taqlid qilingan MicroPython muhitida ishlatiladi.
"""
import os
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import test_scenarios as ts
import harness
from harness import W

ts.FIRMWARE = os.path.abspath(os.path.join(HERE, "..", "esp32_zavod2", "main.py"))


def soat(d, status):
    v = [float(x.split("|")[5]) for x in d if "|{}|".format(status) in x]
    return v


def run():
    harness.install_all()
    tmp = tempfile.mkdtemp(prefix="esp32lamp_")
    os.chdir(tmp)
    sys.path.insert(0, tmp)

    print("\n=== 1. Chiroq yonib turibdi ===")
    ts.new_device(tmp)
    W.__init__()
    W.lamp_on = True
    out = ts.boot(300)
    d = ts.data_lines()
    ts.check("DATA ketyapti", len(d) > 20, "{} ta".format(len(d)))
    ts.check("holat ON", any("|ON|" in x for x in d))
    ts.check("ON voqeasi yuborildi", any("|ON|" in x for x in ts.event_lines()))
    ms = soat(d, "ON")
    sec = (ms[-1] - ms[0]) * 3600 if len(ms) > 1 else 0
    ts.check("motosoat o'syapti (~vaqtga teng)", 200 < sec < 320, "{:.0f} s o'sdi".format(sec))
    ts.check("PZEM so'ralmadi", W.pzem_reads == 0, "{} so'rov".format(W.pzem_reads))
    ts.check("WDT ishga tushmadi", "WDT" not in out, out)
    ts.check("maydonlar logger formatida (8 ta)", all(len(x.split("|")) == 9 for x in d),
             d[-1] if d else "")

    print("\n=== 2. Chiroq o'chdi ===")
    before = len(W.published)
    W.lamp_on = False
    out = ts.boot(120)
    d2 = [p for t, p in W.published[before:] if t.endswith("/data")]
    ts.check("holat OFF", len(d2) > 5 and all("|OFF|" in x for x in d2))
    ts.check("OFF voqeasi yozildi",
             any("|OFF|" in p for t, p in W.published[before:] if t.endswith("/events")))
    ms2 = [float(x.split("|")[5]) for x in d2]
    ts.check("motosoat o'smayapti", max(ms2) - min(ms2) < 1e-9, "{}".format(set(ms2)))

    print("\n=== 3. Shovqin (har 4-o'qish teskari), chiroq yoniq ===")
    W.lamp_on = True
    W.lamp_noise = True
    before = len(W.published)
    out = ts.boot(120)
    d3 = [p for t, p in W.published[before:] if t.endswith("/data")]
    ts.check("shovqinda ham ON", len(d3) > 5 and all("|ON|" in x for x in d3), "{}".format(d3[-1] if d3 else ""))

    print("\n=== 4. Shovqin, chiroq o'chiq ===")
    W.lamp_on = False
    before = len(W.published)
    out = ts.boot(120)
    d4 = [p for t, p in W.published[before:] if t.endswith("/data")]
    ts.check("shovqinda ham OFF", len(d4) > 5 and all("|OFF|" in x for x in d4))

    bad = [r for r in ts.RESULTS if not r[1]]
    print("\nJami: {} ta tekshiruv, {} ta yiqildi".format(len(ts.RESULTS), len(bad)))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(run())
