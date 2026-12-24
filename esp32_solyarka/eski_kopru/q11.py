import esp32
#@@
_kb = max(h[2] for h in esp32.idf_heap_info(esp32.HEAP_DATA))
#@@
if _kb > 70000:
    _uart.init(baudrate=SENSOR_BAUD, bits=8, parity=None, stop=1,
               rx=SENSOR_RX_PIN, tx=SENSOR_UART_TX_PIN, rxbuf=50000)
#@@
_kr = machine.RTC().memory()
#@@
_kn = int(_kr[1:]) if len(_kr) == 2 and _kr[:1] == b"K" else 0
#@@
if _kb <= 70000 and _kn < 8:
    machine.RTC().memory(("K%d" % (_kn + 1)).encode())
    try:
        _kf = open("upd_pending.txt")
        _kl = _kf.read().split("\n")
        _kf.close()
        if int(_kl[0]) > 0:
            _kl[0] = str(int(_kl[0]) - 1)
            _kf = open("upd_pending.tmp", "w")
            _kf.write("\n".join(_kl))
            _kf.close()
            try:
                os.rename("upd_pending.tmp", "upd_pending.txt")
            except OSError:
                _kf = open("upd_pending.txt", "w")
                _kf.write("\n".join(_kl))
                _kf.close()
                os.remove("upd_pending.tmp")
    except Exception:
        pass
    print("[KOPRU] heap oldin kengaygan:", _kb, "- qayta yuklash", _kn + 1)
    machine.reset()
#@@
_HEAP_PIN = bytearray(min(gc.mem_free() + 2048, 36000) if _kb > 70000 else 4096)
#@@
_uart.init(baudrate=SENSOR_BAUD, bits=8, parity=None, stop=1,
           rx=SENSOR_RX_PIN, tx=SENSOR_UART_TX_PIN, rxbuf=256)
#@@
machine.RTC().memory(b"R")
#@@
gc.collect()
#@@
print("[KOPRU] heap qoziqlandi: IDF katta blok", _kb, "->", max(h[2] for h in esp32.idf_heap_info(esp32.HEAP_DATA)), "py bo'sh", gc.mem_free(), "qoziq", len(_HEAP_PIN))
