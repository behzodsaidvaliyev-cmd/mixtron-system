"""Solyarka bochkasi hajmi (oval yotiq kesim). Ishga tushirish: python sim/test_solyarka_hajm.py"""
import os
import sqlite3
import sys
import unittest

os.environ.setdefault("MQTT_USER", "test")
os.environ.setdefault("MQTT_PASSWORD", "test")
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "railway_logger"))
import logger  # noqa: E402

# masofa sm: litr
JADVAL = {166: 0, 156: 209, 146: 580, 126: 1580, 106: 2786, 86: 4099,
          66: 5446, 46: 6756, 26: 7957, 16: 8487, 3: 9069}
CFG_ESKI = "CFG|237.0|53.72|10207.0|yotiq|190.0|360.0"
T0 = 1797800400


class SolyarkaHajm(unittest.TestCase):
    def setUp(self):
        self.c = sqlite3.connect(":memory:")
        self.c.execute("CREATE TABLE solyarka (device TEXT, ts INTEGER, masofa REAL, yaxshi INTEGER, "
                       "jami INTEGER, received_ts INTEGER)")
        self.c.execute("CREATE TABLE solyarka_sozlama (device TEXT PRIMARY KEY, sensor_sm REAL, litr_sm REAL, "
                       "sigim REAL, ts INTEGER, shakl TEXT, diametr_sm REAL, uzunlik_sm REAL)")

    def olcham(self, cfg=CFG_ESKI, device="solyarka3"):
        logger.solyarka_sozlama_saqla(self.c, device, cfg)
        return logger.solyarka_olcham(self.c, device)

    def test_jadval(self):
        o = self.olcham()
        for masofa, litr in JADVAL.items():
            self.assertAlmostEqual(logger.solyarka_litr(masofa, o, qadam=None)[1], litr, delta=2)

    def test_platada_tub_togrilangach(self):
        eski = self.olcham()
        yangi = self.olcham("CFG|166.0|53.72|9500.0|yotiq|190.0|360.0")
        self.assertEqual(eski, yangi)       # sayt hisobi o'zgarmaydi
        for m in range(50, 167):            # telefon sahifasi (dumaloq formula) saytga yaqin
            self.assertAlmostEqual(logger.yotiq_hajm_l(190, 360, 166 - m),
                                   logger.solyarka_litr(m, yangi, qadam=None)[1], delta=35)

    def test_chegaralar(self):
        o = self.olcham()
        self.assertEqual(logger.solyarka_litr(200, o), (0.0, 0))
        self.assertEqual(logger.solyarka_litr(0, o)[0], 163.0)       # o'lik zona
        self.assertAlmostEqual(logger.yotiq_hajm_l(179.33, 355, 999, 190), 9500, delta=2)

    def test_plata_boshqa_olcham_yuborsa(self):
        o = self.olcham("CFG|170.0|53.72|9500.0|yotiq|179.33|376.12")
        self.assertEqual(o[3], "qurilma")
        # dumaloq formula, uzunligi eni/balandlik marta oshirilgan = oval
        for m in range(10, 170, 10):
            self.assertAlmostEqual(logger.solyarka_litr(m, o, qadam=None)[1],
                                   logger.yotiq_hajm_l(179.33, 355, 170 - m, 190), delta=1)

    def test_boshqa_bochkalar_ozgarmagan(self):
        o = self.olcham("CFG|215.0|27.42|5895.0", "solyarka1")
        self.assertAlmostEqual(logger.solyarka_litr(207.7, o, qadam=None)[1], 7.3 * 27.42, places=6)
        o = self.olcham(CFG_ESKI, "solyarka9")
        self.assertEqual(logger.solyarka_litr(147.9, o)[1], 4700)

    def yoz(self, seriya):
        self.c.executemany("INSERT INTO solyarka VALUES ('solyarka3', ?, ?, 30, 30, ?)",
                           [(T0 + i * 60, m, T0 + i * 60) for i, m in enumerate(seriya)])
        return T0 + len(seriya) * 60

    def test_21_dekabr_quyish(self):
        self.olcham()
        oqim = [166.0 - 50.6 * i / 20 for i in range(1, 21)]
        hozir = self.yoz([160.0] * 60 + [160 + 6 * i / 60 for i in range(60)] + [166.0] * 60 + oqim + [115.4] * 60)
        v = logger.solyarka_voqealar_json(self.c, "solyarka3", hozir=hozir)
        kirim = [x for x in v["voqealar"] if x["tur"] == "kirim"]
        self.assertEqual(len(kirim), 1, v)
        self.assertAlmostEqual(kirim[0]["litr"], 2201, delta=15)
        self.assertFalse(kirim[0]["oraliq"], kirim)

    def test_tubdan_uzoq_oqish_tashlanadi(self):
        self.olcham()
        hozir = self.yoz([140.0] * 60 + [300.0] * 20 + [140.0] * 60)
        self.assertEqual(logger.solyarka_voqealar_json(self.c, "solyarka3", hozir=hozir)["voqealar"], [])

    def hodisalar(self, seriya, device="solyarka3", cfg=CFG_ESKI):
        self.olcham(cfg, device)
        hozir = self.yoz(seriya)
        self.c.execute("UPDATE solyarka SET device = ?", (device,))
        v = logger.solyarka_voqealar_json(self.c, device, hozir=hozir)["voqealar"][::-1]
        return [(x["tur"], x["litr"]) for x in v], v

    def test_pasayib_qaytish_kirim_emas(self):
        # 28.12.2026: 766 -> 680 -> 757 L
        h, _ = self.hodisalar([141.9] * 60 + [143.9] * 30 + [142.1] * 90)
        self.assertEqual([x for x in h if x[0] == "kirim"], [])
        self.assertLess(sum(x[1] for x in h), 30)

    def test_haqiqiy_chiqim_saqlanadi(self):
        h, _ = self.hodisalar([130.0] * 60 + [130 + i / 6 for i in range(60)] + [140.0] * 60)
        self.assertEqual([x[0] for x in h], ["chiqim"])
        o = logger.solyarka_olcham(self.c, "solyarka3")
        kutilgan = logger.solyarka_litr(130, o, qadam=None)[1] - logger.solyarka_litr(140, o, qadam=None)[1]
        self.assertAlmostEqual(h[0][1], kutilgan, delta=5)

    def test_bosh_bochkaga_quyish(self):
        # solyarka1 26.12.2026: 63 L dan keyin 11 soat tubdan pastni o'qigan, keyin 2300 L quyilgan
        h, v = self.hodisalar([212.7] * 60 + [216.5] * 660 + [216.5 - 85.5 * i / 20 for i in range(1, 21)]
                              + [131.0] * 60, "solyarka1", "CFG|215.0|27.42|5895.0")
        kirim = [x[1] for x in h if x[0] == "kirim"]
        self.assertEqual(len(kirim), 1, h)
        self.assertAlmostEqual(kirim[0], 84 * 27.42, delta=30)

    def test_oyna_bosh_bochkadan_boshlansa(self):
        h, _ = self.hodisalar([216.5] * 120 + [131.0] * 60, "solyarka1", "CFG|215.0|27.42|5895.0")
        self.assertEqual([x[0] for x in h], ["kirim"])

    def test_tez_boshagan_bochka(self):
        h, _ = self.hodisalar([204.0] * 60 + [204 + 11.5 * i / 8 for i in range(1, 9)] + [216.0] * 180
                              + [161.0] * 60, "solyarka1", "CFG|215.0|27.42|5895.0")
        self.assertEqual([x[0] for x in h], ["chiqim", "kirim"])
        self.assertAlmostEqual(h[0][1], 11 * 27.42, delta=10)
        self.assertAlmostEqual(h[1][1], 54 * 27.42, delta=10)

    def test_datchik_ornatilishi_kirim_emas(self):
        # solyarka3 14-15.12.2026: datchik uyda sinalgan, keyin bochkaga qo'yilgan
        h, _ = self.hodisalar([255.0] * 120 + [None] * 900 + [83.1] * 60)
        self.assertEqual(h, [])

    def test_yoqilgandagi_xato_oqish(self):
        for boshi in ([], [60.0] * 60):
            self.setUp()
            h, _ = self.hodisalar(boshi + [300.0] * 15 + [60.0] * 60, "solyarka1", "CFG|215.0|27.42|5895.0")
            self.assertEqual(h, [])

    def test_uzilish_paytida_quyish(self):
        self.olcham()
        hozir = self.yoz([150.0] * 60 + [None] * 120 + [110.0] * 60)
        v = logger.solyarka_voqealar_json(self.c, "solyarka3", hozir=hozir)["voqealar"]
        self.assertEqual([(x["tur"], x["oraliq"]) for x in v], [("kirim", True)])

    def test_mayda_siljish_royxatda_yoq_jamida_bor(self):
        # 30.12.2026 14:16: 146.7 -> 146.8 sm (4 L) saytda "chiqim 1,2 litr" bo'lib chiqqan
        self.olcham()
        hozir = self.yoz([146.7] * 60 + [146.8] * 60)
        v = logger.solyarka_voqealar_json(self.c, "solyarka3", hozir=hozir)
        self.assertEqual(v["voqealar"], [])
        self.assertAlmostEqual(v["jami_chiqim"], 4.2, delta=0.3)

    def test_bitta_kanistr_korinadi(self):
        for boshi in (146.7, 120.0, 85.0):
            self.setUp()
            self.olcham()
            o = logger.solyarka_olcham(self.c, "solyarka3")
            litr = lambda m: logger.solyarka_litr(m, o, qadam=None)[1]
            oxiri = boshi
            while litr(boshi) - litr(oxiri) < 17:      # 20 litr, 0,1 sm yaxlitlash bilan
                oxiri = round(oxiri + 0.1, 1)
            hozir = self.yoz([boshi] * 60 + [oxiri] * 60)
            v = logger.solyarka_voqealar_json(self.c, "solyarka3", hozir=hozir)["voqealar"]
            self.assertEqual([x["tur"] for x in v], ["chiqim"], boshi)

    def test_sayt_javobi(self):
        self.olcham()
        j = logger.solyarka_json(self.c, "solyarka3", hozir=self.yoz([147.9] * 30))
        self.assertEqual((j["litr"], j["foiz"], j["sensor_sm"], j["sigim"], j["shakl"]), (500, 5, 166.0, 9500.0, "yotiq"))


if __name__ == "__main__":
    unittest.main()
