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

    def test_sayt_javobi(self):
        self.olcham()
        j = logger.solyarka_json(self.c, "solyarka3", hozir=self.yoz([147.9] * 30))
        self.assertEqual((j["litr"], j["foiz"], j["sensor_sm"], j["sigim"], j["shakl"]), (500, 5, 166.0, 9500.0, "yotiq"))


if __name__ == "__main__":
    unittest.main()
