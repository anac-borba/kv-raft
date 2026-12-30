"""Resume o que o ZAP achou e falha se houver algo de risco médio ou alto."""
import json
import sys
from pathlib import Path

RISCO = {"3": "alto", "2": "médio", "1": "baixo", "0": "informação"}
ACEITOS = {
    "CSP: style-src unsafe-inline": "a página usa atributos style; os scripts continuam presos à soma",
}
graves = 0
for caminho in sys.argv[1:]:
    if not Path(caminho).exists():
        sys.exit(f"o ZAP não terminou: falta {Path(caminho).name}")
    alertas = [a for site in json.loads(Path(caminho).read_text())["site"] for a in site["alerts"]]
    print(f"\n{Path(caminho).stem}: {len(alertas)} tipos de aviso")
    for a in sorted(alertas, key=lambda a: -int(a["riskcode"])):
        motivo = ACEITOS.get(a["name"])
        print(f"- {RISCO[a['riskcode']]}: {a['name']} ({a['count']}x)" + (f". Aceito: {motivo}" if motivo else ""))
        if int(a["riskcode"]) >= 2 and not motivo:
            graves += 1
            for i in a["instances"][:3]:
                print(f"  {i['method']} {i['uri'][:160]} {i.get('param', '')[:60]} {i.get('evidence', '')[:120]}")
sys.exit(bool(graves))
