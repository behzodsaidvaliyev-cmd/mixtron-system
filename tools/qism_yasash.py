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
import builtins
import collections
import copy
import os
import shutil
import string
import symtable
import sys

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
}
DROP = {"_files_identical"}
# Bo'sh "tuynuk"ga aylangan funksiyalar: chaqirig'i ham, o'zi ham olib tashlanadi.
NOOP = {"handle_ota_rollback", "confirm_ota_stable"}
# Tashqaridan (sinov, tools) nomi bilan o'qiladigan o'zgarmaslar.
SAQLA = {"FW_VERSION"}
# Proshivkaning o'zida (ROM) tayyor turgan qisqa nomlar: lokal o'zgaruvchi shularni
# olsa RAM sarflanmaydi. ESP32_GENERIC v1.28.0 ning nomlar jadvalidan o'qilgan
# (24.12). Boshqa proshivkada kod baribir to'g'ri ishlaydi, faqat foydasi kamayadi.
ROM_NOM = ("d e f i n r s t v w y D E aw cb cd cl cp cs dt er ls mv ow pi pm py "
           "rb rm rx sd sz tb tx wb wp ws").split()
# Yuklovchining o'z o'zgaruvchilari ham shunday nomlanadi. Qismlar shu nomlarni
# global qilib ishlatmasligi yig'ishda tekshiriladi.
# Modul darajasidagi vaqtinchalik o'zgaruvchilar (qismlarda)
MODUL_NOM = {"_f": "cat", "_n": "mac", "_e": "man"}
YUKLOVCHI_NOM = {"_ldi": "idx", "_ldf": "src", "_ldp": "buf", "_ldl": "end", "_big": "msg",
                 "_rtc": "vfs", "_m": "raw", "_n": "off", "_e": "exc"}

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
        f = open("upd_pending.txt", "rb")
        lines = f.read(2000)
        f.close()
        lines = lines.decode().split("\\n")
    except OSError:
        return
    except ValueError:
        # Matn emas (flesh buzilgan). Ilgari yuklovchi shu yerda yiqilib, plata
        # butunlay ishga tushmasdi (24.12). Jurnal o'chadi, kod ishlayveradi.
        lines = [""]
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
    _big = max(w[2] for w in esp32.idf_heap_info(esp32.HEAP_DATA))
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


# --------------------------------------------------------------------------- ixchamlash
# NIMA UCHUN: MicroPython heap'ining birinchi bo'lagi 56 KB, kod shu yerga yuklanadi.
# Sig'masa heap IDF xotirasidan ~56 KB oladi va TLS uchun joy qolmaydi: plata
# serverga ulana olmaydi. 3.8 yuklangach ~5 KB bo'sh qolgan edi, 3.9 esa 3,7 KB
# katta chiqib, sig'may qolgan (24.12, simulyatorda plata o'lchovi bilan topilgan).
# Shuning uchun kod ma'nosi o'zgarmagan holda kichraytiriladi:
#   - sonli o'zgarmaslar ishlatilgan joyiga qo'yiladi (nomi va lug'at yozuvi yo'qoladi)
#   - izoh va docstring'lar tashlanadi
#   - funksiya ichidagi o'zgaruvchi nomlari 1 harfli bo'ladi: har yangi nom RAM'da
#     umrbod qoladi, 1 harflilari esa proshivkaning o'zida tayyor
# Funksiya nomlari o'zgarmaydi - xato izida (traceback) o'qiladi.


def _nomlar(tree, ctx):
    return collections.Counter(n.id for n in ast.walk(tree) if isinstance(n, ast.Name) and isinstance(n.ctx, ctx))


def _son(node, bor):
    """Butun sonli o'zgarmas ifodaning qiymati (yoki None)."""
    if isinstance(node, ast.Constant):
        return node.value if isinstance(node.value, int) else None      # bool ham
    if isinstance(node, ast.Name):
        return bor.get(node.id)
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub):
        a = _son(node.operand, bor)
        return None if a is None else -a
    if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Add, ast.Sub, ast.Mult)):
        a, b = _son(node.left, bor), _son(node.right, bor)
        if a is None or b is None:
            return None
        return a + b if isinstance(node.op, ast.Add) else a - b if isinstance(node.op, ast.Sub) else a * b
    return None


class _Almashtir(ast.NodeTransformer):
    """O'zgarmaslarni joyiga qo'yadi, docstring va bo'sh chaqiriqlarni olib tashlaydi."""

    def __init__(self, qiymat):
        self.q = qiymat

    def visit_Name(self, n):
        if isinstance(n.ctx, ast.Load) and n.id in self.q:
            v = self.q[n.id]
            k = getattr(v, "value", None)
            if isinstance(k, int) and not isinstance(k, bool) and k < 0:
                return ast.UnaryOp(ast.USub(), ast.Constant(-k))
            return copy.deepcopy(v)
        return n

    def visit_Expr(self, n):
        c = n.value
        if isinstance(c, ast.Call) and isinstance(c.func, ast.Name) and c.func.id in NOOP:
            return None
        return self.generic_visit(n)

    def _tana(self, n):
        d = n.body[0]
        if isinstance(d, ast.Expr) and isinstance(d.value, ast.Constant) and isinstance(d.value.value, str):
            n.body = n.body[1:] or [ast.Pass()]
        self.generic_visit(n)
        if not n.body:
            n.body = [ast.Pass()]
        return n

    visit_FunctionDef = visit_ClassDef = _tana


class _Nomla(ast.NodeTransformer):
    def __init__(self, xarita):
        self.x = xarita

    def visit_Name(self, n):
        n.id = self.x.get(n.id, n.id)
        return n

    def visit_arg(self, n):
        n.arg = self.x.get(n.arg, n.arg)
        return n

    def visit_ExceptHandler(self, n):
        n.name = self.x.get(n.name, n.name)
        return self.generic_visit(n)


def _qisqa_nomlar():
    yield from ROM_NOM
    for a in string.ascii_lowercase:
        for b in string.ascii_lowercase:
            yield "_" + a + b


def _lokal_nomla(f, kalit, metod):
    """Funksiya ichidagi o'zgaruvchilarga 1 harfli nom beradi."""
    # Ichma-ich funksiya ham shu yerda: nom hamma joyda bir xil almashadi.
    if any(isinstance(n, ast.ClassDef) for n in ast.walk(f)):
        return f
    band = set()
    for n in ast.walk(f):
        if isinstance(n, (ast.Global, ast.Nonlocal)):
            band.update(n.names)
        elif isinstance(n, ast.alias):
            band.add((n.asname or n.name).split(".")[0])
    args = [a.arg for a in ast.walk(f) if isinstance(a, ast.arg)]
    oz = list(dict.fromkeys(([] if metod else args) + [
        n.id for n in ast.walk(f) if isinstance(n, ast.Name) and isinstance(n.ctx, (ast.Store, ast.Del))] + [
        n.name for n in ast.walk(f) if isinstance(n, ast.ExceptHandler) and n.name]))
    oz = [x for x in oz if x not in band and x not in kalit and x != "self" and not (metod and x in args)]
    ishlatilgan = {n.id for n in ast.walk(f) if isinstance(n, ast.Name)} | set(args) | band
    tashqi = ishlatilgan - set(oz)
    g = (x for x in _qisqa_nomlar() if x not in tashqi)
    xarita = {x: next(g) for x in oz}
    asl = ast.dump(f)
    yangi = _Nomla(xarita).visit(f)
    # Tekshiruv: teskari almashtirish aynan asl kodni berishi shart, ya'ni birorta
    # nom boshqasi bilan qo'shilib ketmagan.
    teskari = {v: k for k, v in xarita.items()}
    nusxa = ast.parse(ast.unparse(yangi)).body[0]
    if len(teskari) != len(xarita) or ast.dump(_Nomla(teskari).visit(nusxa)) != asl:
        sys.exit("ixchamlash xatosi: " + f.name)
    return yangi


def _doiralar(st):
    """Har funksiya doirasi: global deb o'qiladigan nomlar, lokal va argumentlar soni."""
    out = []
    for c in st.get_children():
        if c.get_type() == "function":
            sy = c.get_symbols()
            out.append((sorted(x.get_name() for x in sy if x.is_global()),
                        sum(x.is_local() for x in sy), sum(x.is_parameter() for x in sy),
                        sum(x.is_free() for x in sy)))
        out += _doiralar(c)
    return out


def _nom_tekshir(oldin, keyin):
    """1 harfli nomlar birorta global nomni to'sib qo'ymagan va tushib qolgan
    (o'chirilgan) nomga murojaat qolmagan bo'lishi shart."""
    a, b = (symtable.symtable(x, "x", "exec") for x in (oldin, keyin))
    if _doiralar(a) != _doiralar(b):
        sys.exit("ixchamlash xatosi: nomlar doirasi o'zgargan")
    bor = {x.get_name() for x in b.get_symbols() if x.is_assigned() or x.is_imported() or x.is_namespace()}
    bor |= {n for x in ast.walk(ast.parse(keyin)) if isinstance(x, ast.Global) for n in x.names}
    kerak = {n for d in _doiralar(b) for n in d[0]} | {x.get_name() for x in b.get_symbols() if x.is_referenced()}
    yoq = sorted(kerak - bor - set(dir(builtins)) - {"__name__"})
    if yoq:
        sys.exit("aniqlanmagan nomlar: " + ", ".join(yoq))


def yuklovchi(band):
    """app.py matni: LOADER bilan bir xil mantiq, izohsiz va ROM nomlari bilan.
    band - qismlardagi global nomlar (yuklovchi ular bilan bitta lug'atda turadi)."""
    tree = ast.parse(LOADER)
    asl, oldin = ast.dump(tree), ast.unparse(tree)
    yangi = set(YUKLOVCHI_NOM.values())
    oz = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
    if len(yangi) != len(YUKLOVCHI_NOM) or yangi & (band | oz | set(dir(builtins))):
        sys.exit("yuklovchi nomlari to'qnashdi: " + ", ".join(sorted(yangi & (band | oz | set(dir(builtins))))))
    tree = _Nomla(YUKLOVCHI_NOM).visit(tree)
    teskari = {v: k for k, v in YUKLOVCHI_NOM.items()}
    if ast.dump(_Nomla(teskari).visit(ast.parse(ast.unparse(tree)))) != asl:
        sys.exit("yuklovchi ixchamlash xatosi")
    tree.body = [_lokal_nomla(n, set(), False) if isinstance(n, ast.FunctionDef) else n for n in tree.body]
    text = ast.unparse(tree) + "\n"
    _nom_tekshir(oldin, text)
    return ("# Yuklovchi. tools/qism_yasash.py yasaydi (izohli manbasi o'sha yerda: LOADER) -\n"
            "# bu faylni qo'lda o'zgartirmang.\n" + text)


def ixchamla(src):
    """Manba matnidan ixchamlangan top-level gaplar ro'yxati (ast)."""
    tree = ast.parse(src)
    if any(isinstance(n, (ast.JoinedStr, ast.Nonlocal, ast.AsyncFunctionDef, ast.NamedExpr)) for n in ast.walk(tree)):
        sys.exit("ixchamlash: kutilmagan konstruksiya")
    tree.body = [n for n in tree.body if getattr(n, "name", None) not in DROP | NOOP]
    for i, n in enumerate(tree.body):
        if getattr(n, "name", None) in STUBS:
            tree.body[i] = ast.parse(STUBS[n.name]).body[0]
    if isinstance(tree.body[0], ast.Expr):
        tree.body.pop(0)                           # modul docstring'i

    glob = {x for n in ast.walk(tree) if isinstance(n, ast.Global) for x in n.names}
    args = {n.arg for n in ast.walk(tree) if isinstance(n, ast.arg)}
    yozish, oqish = _nomlar(tree, (ast.Store, ast.Del)), _nomlar(tree, ast.Load)
    qiymat, sonlar = {}, {}
    for n in tree.body:
        if not (isinstance(n, ast.Assign) and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name)):
            continue
        k = n.targets[0].id
        if k in glob or k in args or yozish[k] != 1 or k in SAQLA:
            continue
        v = _son(n.value, sonlar)
        if v is not None:
            sonlar[k] = v
            # 30 bitdan katta son RAM'da alohida obyekt: ko'p joyda ishlatilsa nomi arzonroq
            if -2 ** 30 <= v < 2 ** 30 or oqish[k] <= 2:
                qiymat[k] = n.value if isinstance(n.value, ast.Constant) else ast.Constant(v)
        elif isinstance(n.value, ast.Constant) and (n.value.value is None or (
                isinstance(n.value.value, bytes) and oqish[k] <= 1) or (
                isinstance(n.value.value, str) and (oqish[k] <= 3 or len(n.value.value) <= 10))):
            qiymat[k] = n.value
        elif isinstance(n.value, ast.Tuple) and oqish[k] <= 1 and all(isinstance(x, ast.Constant) for x in n.value.elts):
            qiymat[k] = n.value
    tree.body = [n for n in tree.body if not (isinstance(n, ast.Assign) and isinstance(n.targets[0], ast.Name)
                                              and n.targets[0].id in qiymat)]
    tree = ast.fix_missing_locations(_Almashtir(qiymat).visit(tree))
    # Hech kim o'qimaydigan o'zgarmaslar (masalan OTA fayl nomlari)
    oqish = _nomlar(tree, ast.Load)
    tree.body = [n for n in tree.body if not (
        isinstance(n, ast.Assign) and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name)
        and isinstance(n.value, ast.Constant) and not oqish[n.targets[0].id]
        and n.targets[0].id not in glob | SAQLA)]

    hamma = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)} | args | set(dir(builtins))
    if hamma & set(MODUL_NOM.values()):
        sys.exit("MODUL_NOM band: " + ", ".join(sorted(hamma & set(MODUL_NOM.values()))))
    tree = _Nomla(MODUL_NOM).visit(tree)
    oldin = ast.unparse(tree)
    kalit = {k.arg for n in ast.walk(tree) if isinstance(n, ast.Call) for k in n.keywords if k.arg}
    for i, n in enumerate(tree.body):
        if isinstance(n, ast.FunctionDef):
            tree.body[i] = _lokal_nomla(n, kalit, False)
        elif isinstance(n, ast.ClassDef):
            # Asosi bor sinfda (MQTTClient) argument nomi kutubxona bilan kelishilgan
            n.body = [_lokal_nomla(m, kalit, bool(n.bases)) if isinstance(m, ast.FunctionDef) else m for m in n.body]
    _nom_tekshir(oldin, ast.unparse(tree))
    return tree.body


def build():
    src = open(os.path.join(SRC_DIR, "main.py"), encoding="utf-8").read()
    for old, new in OVERRIDES.items():
        if src.count(old) != 1:
            sys.exit("OVERRIDE topilmadi yoki bir nechta: " + old)
        src = src.replace(old, new)

    # Qator raqamlari jadvali ham RAM'da turadi. Kod baribir gapma-gap yuklanadi,
    # ya'ni raqamlar haqiqiy qatorga mos emas; funksiya nomi xato izida qoladi.
    parts, first, head = [], [], ["import micropython\nmicropython.opt_level(3)\n"]
    for node in ixchamla(src):
        text = ast.unparse(node) + "\n"
        if ast.dump(ast.parse(text).body[0]) != ast.dump(node):
            sys.exit("ixchamlash: matn asliga mos emas: " + text[:60])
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

    band = set()
    for c in chunks:
        for piece in c.split(SEP):
            compile(piece, "qism", "exec")               # har bir gap o'zi to'liq Python
            band |= {x.get_name() for x in symtable.symtable(piece, "x", "exec").get_symbols()}
    yuk = yuklovchi(band)

    os.makedirs(OUT_DIR, exist_ok=True)
    for name in os.listdir(OUT_DIR):            # eski qismlar (soni kamaygan bo'lsa ham)
        os.remove(os.path.join(OUT_DIR, name))
    for n, c in enumerate(chunks, 1):
        with open(os.path.join(OUT_DIR, "q%02d.py" % n), "w", encoding="utf-8", newline="\n") as f:
            f.write(c)
    with open(os.path.join(OUT_DIR, "app.py"), "w", encoding="utf-8", newline="\n") as f:
        f.write(yuk)
    shutil.copy(os.path.join(SRC_DIR, "sahifa.html"), OUT_DIR)

    sizes = [len(c.encode()) for c in chunks]
    print("{} qism, eng kattasi {} bayt, jami {} bayt (asl main.py {} bayt)".format(
        len(chunks), max(sizes), sum(sizes), len(src.encode())))
    for n, s in enumerate(sizes, 1):
        print("  q%02d.py %5d" % (n, s))


if __name__ == "__main__":
    build()
