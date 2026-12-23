"""Abre a demonstração publicada num navegador de verdade e confere que ela funciona.

Uso: python testar_demo.py PASTA_DO_SITE
Roda no CI antes de publicar, para uma demonstração quebrada nunca ir ao ar.
"""
import functools
import os
import http.server
import sys
import threading

from playwright.sync_api import sync_playwright, expect


def servir(pasta):
    class Silencioso(http.server.SimpleHTTPRequestHandler):
        def log_message(self, *a):
            pass
    handler = functools.partial(Silencioso, directory=pasta)
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{srv.server_address[1]}/"


def rodar(verificar):
    url = servir(sys.argv[1])
    erros = []
    with sync_playwright() as p:
        b = p.chromium.launch(executable_path=os.environ.get("CHROME") or None)
        pg = b.new_page(viewport={"width": 1280, "height": 860})
        pg.on("pageerror", lambda e: erros.append(str(e)))
        pg.goto(url)
        verificar(pg, expect)
        b.close()
    esperados = [e for e in erros if not getattr(verificar, "erros_esperados", None) or not any(x in e for x in verificar.erros_esperados)]
    if esperados:
        sys.exit("Erros de JavaScript na página:\n" + "\n".join(esperados))
    print("demonstração ok")


def verificar(pg, expect):
    # O cluster em WebAssembly elege um líder, e uma escrita chega aos dados confirmados.
    expect(pg.locator("#app")).to_be_visible(timeout=30000)
    expect(pg.locator("#nos")).to_contain_text("LÍDER", ignore_case=True, timeout=15000)
    pg.fill("#chave", "planeta")
    pg.fill("#valor", "Gigante Verde")
    pg.click("#form button[type=submit]")
    expect(pg.locator("#dados")).to_contain_text("Gigante Verde", timeout=15000)
    # Derrubar o líder: outro é eleito e o dado continua lá.
    pg.click("#bDerrubar")
    expect(pg.locator("#nos")).to_contain_text("FORA DO AR", ignore_case=True, timeout=10000)
    expect(pg.locator("#nos")).to_contain_text("LÍDER", ignore_case=True, timeout=15000)
    expect(pg.locator("#dados")).to_contain_text("Gigante Verde")


if __name__ == "__main__":
    rodar(verificar)
