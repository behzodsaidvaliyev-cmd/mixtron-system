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
MAX_BYTES = 6500
SEP = "#@@\n"            # qism ichidagi gaplar chegarasi (yuklovchi shu bo'yicha bo'ladi)

# Qismli yig'ishda OTA o'chiriladi: OTA bitta app.mpy ni almashtiradi,
# qismlar bilan ishlamaydi (yangilash faqat USB orqali).
OVERRIDES = {
    "OTA_ENABLED = True": "OTA_ENABLED = False",
}

# Qismli yig'ishda GitHub OTA o'chiq (OTA_ENABLED=False): uning kodi RAM'ni
# bekorga band qilardi, shuning uchun bo'sh "tuynuk" bilan almashtiriladi.
STUBS = {
    "check_for_update": "def check_for_update():\n    return False\n",
    "handle_ota_rollback": "def handle_ota_rollback():\n    pass\n",
    "confirm_ota_stable": "def confirm_ota_stable():\n    pass\n",
}
DROP = {"_files_identical"}
# Eng katta funksiya eng birinchi kompilyatsiya qilinadi: kompilyatsiya vaqtincha
# ko'p RAM oladi, yuklangan kod hali oz bo'lganda bu cho'qqi Python heap'ni
# kengaytirmaydi (kengayish TLS uchun kerakli RAM'ni yeb qo'yadi).
FIRST = ["main"]

LOADER = '''# Yuklovchi: q01.py, q02.py ... qismlarini birma-bir kompilyatsiya qiladi.
# Hammasi shu modulning globals() ichiga tushadi - main.py dagi "import app;
# app.run()" o'zgarishsiz ishlaydi. Qismlar tools/qism_yasash.py bilan yasaladi.
import gc
import os
import network


def _ld_bor(p):
    try:
        os.stat(p)
        return True
    except OSError:
        return False


def _ld_jurnal(lines):
    # Jurnal hech qachon "w" bilan joyida qayta yozilmaydi: yozish yarmida tok
    # o'chsa fayl bo'sh qolib, tiklash ro'yxati yo'qolardi (Codex #05).
    f = open("upd_pending.tmp", "w")
    f.write("\\n".join(lines))
    f.close()
    try:
        os.rename("upd_pending.tmp", "upd_pending.txt")
    except OSError:
        # FAT'da rename mavjud faylni bosib yozmaydi - joyida yoziladi
        f = open("upd_pending.txt", "w")
        f.write("\\n".join(lines))
        f.close()
        os.remove("upd_pending.tmp")


def _upd_rollback():
    # Masofadan yuborilgan yangilanish (upd_pending.txt) tasdiqlanmagan bo'lsa,
    # har yoqilishda sanaladi; 3 urinishdan keyin ham barqaror bo'lmasa ESKI
    # fayllar (*.bak) tiklanadi. Bu tekshiruv qismlar yuklanishidan OLDIN bo'ladi -
    # shuning uchun buzuq qism ham qurilmani o'ldira olmaydi.
    # 1-qator: 0..3 = sinov urinishi; "P" = COMMIT tugallanmagan (fayllar
    # almashtirilayotganda uzilgan) - eski va yangi qismlar aralash bo'lishi
    # mumkin, shuning uchun DARHOL tiklanadi (Codex #01).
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
    if 0 <= n < 3:
        lines[0] = str(n + 1)
        try:
            _ld_jurnal(lines)
            print("[YUKLOVCHI] yangi kod sinovda ({}/3)".format(n + 1))
            return
        except OSError as e:
            # Urinish sanalmasa buzuq kod cheksiz aylanardi - darhol tiklanadi
            print("[YUKLOVCHI] jurnal yozilmadi:", e)
    print("[YUKLOVCHI] yangi kod barqaror emas - ESKI VERSIYA tiklanmoqda")
    xato = 0
    # Har qadam qayta bajarilsa ham bir xil natija beradi: tiklash yarmida tok
    # o'chsa, keyingi yoqilishda jurnal bo'yicha qolgani davom ettiriladi.
    for ln in lines[1:]:
        if len(ln) < 3:
            continue
        kind, nm = ln[0], ln[2:]
        try:
            if kind == "A":
                if _ld_bor(nm):
                    os.remove(nm)
            elif _ld_bor(nm + ".bak"):     # nusxa yo'q bo'lsa asl faylga tegilmaydi
                if _ld_bor(nm):
                    os.remove(nm)
                os.rename(nm + ".bak", nm)
        except OSError as e:
            xato += 1
            print("[YUKLOVCHI] tiklashda xato:", nm, e)
    if xato:
        # Jurnal saqlanadi: keyingi yoqilishda qayta uriniladi. "98" sinov
        # urinishi emas - yangi kod uni hech qachon "barqaror" deb tasdiqlamaydi.
        lines[0] = "98"
        try:
            _ld_jurnal(lines)
        except OSError:
            pass
        return
    try:
        os.remove("upd_pending.txt")
    except OSError:
        pass


def _ld_xotira_urinish():
    # Xotira kamligi sababli qayta yuklash kod sinovi hisoblanmaydi (Codex #10):
    # _upd_rollback bu yoqilishda qo'shgan urinish qaytarib olinadi.
    try:
        f = open("upd_pending.txt")
        lines = f.read().split("\\n")
        f.close()
        n = int(lines[0])
    except (OSError, ValueError):
        return
    if 1 <= n <= 3:
        lines[0] = str(n - 1)
        _ld_jurnal(lines)


_upd_rollback()
try:
    # WiFi drayveri o'z buferlarini kod kompilyatsiyasidan OLDIN egallab olsin
    network.WLAN(network.STA_IF).active(True)
except Exception as _e:
    print("[YUKLOVCHI] WiFi oldindan yoqilmadi:", _e)
gc.collect()
_ldi = 1
while True:
    try:
        _ldf = open("q%02d.py" % _ldi)
    except OSError:
        break
    # Qism "#@@" qatori bilan top-level gaplarga bo'lingan. Fayl QATOR-QATOR
    # o'qiladi va har bir gap alohida kompilyatsiya qilinadi: butun faylni
    # (va uning bo'laklangan nusxasini) birdaniga xotiraga olish Python heap'ni
    # kengaytirib, TLS uchun kerakli RAM'ni yeb qo'yadi.
    _ldp = ""
    while True:
        _ldl = _ldf.readline()
        if _ldl == "#@@\\n" or not _ldl:
            if _ldp:
                exec(_ldp, globals())
                _ldp = ""
                gc.collect()
            if not _ldl:
                break
        else:
            _ldp += _ldl
    _ldf.close()
    _ldl = None
    gc.collect()
    _ldi += 1
print("[YUKLOVCHI] v2 ({}): {} qism yuklandi, bo'sh RAM: {}".format(__name__, _ldi - 1, gc.mem_free()))
try:
    import esp32
    import machine
    _big = max(h[2] for h in esp32.idf_heap_info(esp32.HEAP_DATA))
    print("[YUKLOVCHI] eng katta bo'sh blok:", _big)
    # Ba'zi yuklashlarda (taxminan yarmida, tasodifiy) Python heap IDF'ning
    # katta blokini egallab oladi: ~32 KB qoladi, TLS esa ~33 KB so'raydi ->
    # serverga ulanish xato beradi yoki qotadi. Bunday holatda qayta yuklanadi,
    # eng ko'pi 6 marta (hisob RTC xotirada - soft reset'dan o'tadi). 6 dan
    # keyin baribir davom etadi: oflayn o'lchash va navbat ishlayveradi.
    _rtc = machine.RTC()
    _m = _rtc.memory()
    _n = _m[1] if len(_m) == 2 and _m[:1] == b"R" else 0
    if _big < 70000 and _n < 6:
        _rtc.memory(bytes((82, _n + 1)))
        print("[YUKLOVCHI] xotira kam - qayta yuklanmoqda ({}/6)".format(_n + 1))
        try:
            _ld_xotira_urinish()
        except Exception as _e:
            print("[YUKLOVCHI] urinish qaytarilmadi:", _e)
        machine.reset()
    _rtc.memory(b"")
except Exception as _e:
    print("[YUKLOVCHI] xotira tekshiruvi:", _e)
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

    parts, first, head = [], [], []
    for i, node in enumerate(tree.body):
        if i == 0 and isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant):
            continue                                    # modul docstring'i
        name = getattr(node, "name", None)
        if name in DROP:
            continue
        if name in STUBS:
            parts.append(STUBS[name])
            continue
        start = node.lineno
        if getattr(node, "decorator_list", None):
            start = min(d.lineno for d in node.decorator_list)
        body = [lines[n - 1].rstrip() for n in range(start, node.end_lineno + 1)
                if n not in skip]
        text = "\n".join(body) + "\n"
        # Faqat yon ta'siri yo'q "def" lar (dekorator ham, default qiymat ham yo'q)
        # oldinga olinadi: ular kattadan kichikka kompilyatsiya qilinadi.
        a = getattr(node, "args", None)
        pure = (isinstance(node, ast.FunctionDef) and not node.decorator_list
                and a is not None and not a.defaults and not any(a.kw_defaults))
        # Sinflar ham (masalan WSStream ~2.7 KB) boshida, heap toza paytda
        # kompilyatsiya qilinadi: yuklash oxirida bo'laklangan heap'da ular
        # Python heap'ni IDF hisobidan ~60 KB kengaytirib, TLS uchun joy
        # qoldirmasdi (2026-12-17 qurilmada gapma-gap o'lchab topilgan).
        klass = isinstance(node, ast.ClassDef) and not node.decorator_list
        # Sinf asosi (MQTTClient) va modullar undan OLDIN kerak: importlar
        # (try ichidagi importlar ham) eng boshiga, asl tartibda.
        imp = isinstance(node, (ast.Import, ast.ImportFrom)) or (
            isinstance(node, ast.Try)
            and all(isinstance(x, (ast.Import, ast.ImportFrom)) for x in node.body))
        if imp:
            head.append(text)
        elif pure or klass:
            first.append(text)
        else:
            parts.append(text)
    first.sort(key=lambda t: -len(t))
    parts = head + first + parts

    chunks, cur = [], ""
    for p in parts:
        if cur and len((cur + p).encode()) > MAX_BYTES:
            chunks.append(cur)
            cur = ""
        cur += (SEP if cur else "") + p
    if cur:
        chunks.append(cur)

    for c in chunks:
        for piece in c.split(SEP):
            compile(piece, "qism", "exec")               # har bir gap o'zi to'liq Python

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
