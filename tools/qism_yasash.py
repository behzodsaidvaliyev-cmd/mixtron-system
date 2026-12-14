"""
Solyarka proshivkasini ESP32 o'zi kompilyatsiya qila oladigan kichik qismlarga bo'ladi.

NIMA UCHUN: odatda kod app.mpy qilib (mpy-cross bilan) yig'iladi. mpy-cross
ishlamaydigan kompyuterda 65 KB lik .py ni ESP32 o'zi kompilyatsiya qiladi -
bunda MicroPython uyumi bir martada juda kengayadi va WiFi/TLS uchun xotira
qolmaydi ("WiFi Out of Memory"). Bu skript kodni top-level gaplar chegarasida
~6 KB lik qismlarga ajratadi. Qurilmadagi app.py ularni birma-bir, bitta
umumiy globals ichida exec qiladi - kod o'zgarmaydi, faqat kompilyatsiya
cho'qqisi bir necha barobar kichrayadi.

Ishlatish:  python tools/qism_yasash.py
Natija:     esp32_solyarka/qismlar/  (app.py, q01.py ... qNN.py, sahifa.html)
"""
import ast
import io
import os
import shutil
import sys
import tokenize

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC_DIR = os.path.join(ROOT, "esp32_solyarka")
OUT_DIR = os.path.join(SRC_DIR, "qismlar")
MAX_BYTES = 6000

# Qismli yig'ishda OTA o'chiriladi: OTA bitta app.mpy ni almashtiradi,
# qismlar bilan ishlamaydi (yangilash faqat USB orqali).
OVERRIDES = {
    "OTA_ENABLED = True": "OTA_ENABLED = False",
}

LOADER = '''# Yuklovchi: q01.py, q02.py ... qismlarini birma-bir kompilyatsiya qiladi.
# Hammasi shu modulning globals() ichiga tushadi - main.py dagi "import app;
# app.run()" o'zgarishsiz ishlaydi. Qismlar tools/qism_yasash.py bilan yasaladi.
import gc
import os
import network


def _upd_rollback():
    # Masofadan yuborilgan yangilanish (upd_pending.txt) tasdiqlanmagan bo'lsa,
    # har yoqilishda sanaladi; 3 urinishdan keyin ham barqaror bo'lmasa ESKI
    # fayllar (*.bak) tiklanadi. Bu tekshiruv qismlar yuklanishidan OLDIN bo'ladi -
    # shuning uchun buzuq qism ham qurilmani o'ldira olmaydi.
    try:
        f = open("upd_pending.txt")
        lines = f.read().split("\\n")
        f.close()
    except OSError:
        return
    try:
        n = int(lines[0])
    except ValueError:
        n = 99
    if n < 3:
        lines[0] = str(n + 1)
        f = open("upd_pending.txt", "w")
        f.write("\\n".join(lines))
        f.close()
        print("[YUKLOVCHI] yangi kod sinovda ({}/3)".format(n + 1))
        return
    print("[YUKLOVCHI] yangi kod barqaror emas - ESKI VERSIYA tiklanmoqda")
    for ln in lines[1:]:
        if len(ln) < 3:
            continue
        kind, nm = ln[0], ln[2:]
        try:
            if kind == "A":
                os.remove(nm)
            else:
                os.stat(nm + ".bak")        # nusxa yo'q bo'lsa asl faylga tegilmaydi
                try:
                    os.remove(nm)
                except OSError:
                    pass
                os.rename(nm + ".bak", nm)
        except OSError as e:
            print("[YUKLOVCHI] tiklashda xato:", nm, e)
    try:
        os.remove("upd_pending.txt")
    except OSError:
        pass


_upd_rollback()
try:
    # WiFi drayveri o'z buferlarini kod kompilyatsiyasidan OLDIN egallab olsin
    network.WLAN(network.STA_IF).active(True)
except Exception as _e:
    print("[YUKLOVCHI] WiFi oldindan yoqilmadi:", _e)
gc.collect()
_i = 1
while True:
    try:
        _f = open("q%02d.py" % _i)
    except OSError:
        break
    _s = _f.read()
    _f.close()
    exec(_s, globals())
    _s = None
    gc.collect()
    _i += 1
print("[YUKLOVCHI] {} qism yuklandi, bo'sh RAM: {}".format(_i - 1, gc.mem_free()))
try:
    import esp32
    print("[YUKLOVCHI] eng katta bo'sh blok:",
          max(h[2] for h in esp32.idf_heap_info(esp32.HEAP_DATA)))
except Exception:
    pass
'''


def comment_lines(src):
    """Faqat izohdan iborat qatorlar raqamlari (satr ichidagilar emas)."""
    out = set()
    for tok in tokenize.generate_tokens(io.StringIO(src).readline):
        if tok.type == tokenize.COMMENT and tok.line.strip().startswith("#"):
            out.add(tok.start[0])
    return out


def build():
    src = open(os.path.join(SRC_DIR, "main.py"), encoding="utf-8").read()
    for old, new in OVERRIDES.items():
        if src.count(old) != 1:
            sys.exit("OVERRIDE topilmadi yoki bir nechta: " + old)
        src = src.replace(old, new)

    lines = src.split("\n")
    skip = comment_lines(src)
    tree = ast.parse(src)

    parts = []
    for i, node in enumerate(tree.body):
        if i == 0 and isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant):
            continue                                    # modul docstring'i
        start = node.lineno
        if getattr(node, "decorator_list", None):
            start = min(d.lineno for d in node.decorator_list)
        body = [lines[n - 1].rstrip() for n in range(start, node.end_lineno + 1)
                if n not in skip]
        parts.append("\n".join(body) + "\n")

    chunks, cur = [], ""
    for p in parts:
        if cur and len((cur + p).encode()) > MAX_BYTES:
            chunks.append(cur)
            cur = ""
        cur += p
    if cur:
        chunks.append(cur)

    for c in chunks:
        compile(c, "qism", "exec")                       # har bir qism o'zi to'liq Python

    os.makedirs(OUT_DIR, exist_ok=True)
    for name in os.listdir(OUT_DIR):            # eski qismlar (soni kamaygan bo'lsa ham)
        os.remove(os.path.join(OUT_DIR, name))
    for n, c in enumerate(chunks, 1):
        with open(os.path.join(OUT_DIR, "q%02d.py" % n), "w", encoding="utf-8", newline="\n") as f:
            f.write(c)
    with open(os.path.join(OUT_DIR, "app.py"), "w", encoding="utf-8", newline="\n") as f:
        f.write(LOADER)
    shutil.copy(os.path.join(SRC_DIR, "sahifa.html"), OUT_DIR)

    sizes = [len(c.encode()) for c in chunks]
    print("{} qism, eng kattasi {} bayt, jami {} bayt (asl main.py {} bayt)".format(
        len(chunks), max(sizes), sum(sizes), len(src.encode())))
    for n, s in enumerate(sizes, 1):
        print("  q%02d.py %5d" % (n, s))


if __name__ == "__main__":
    build()
