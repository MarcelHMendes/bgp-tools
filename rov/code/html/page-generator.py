#!/usr/bin/env python3
"""Gera as páginas HTML de um ponto de observação: um índice e uma página por ASN.

Uso: page-generator.py [diretório] [--output DIR] [--asn-cache ARQ] [--no-whois]
O diretório (padrão: o atual) deve conter os pickles classification e p1..p5.
Nome, país, registro e data de alocação dos ASNs vêm do whois da Team Cymru e ficam em cache.
"""
import argparse
import html
import json
import pickle
import shutil
import socket
import sys
from itertools import groupby
from pathlib import Path
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
STYLES_FILE = HERE / "styles.css"
FAVICON_FILE = HERE / "favicon.svg"
DEFAULT_ASN_CACHE = HERE / "asn-info.json"

CYMRU_HOST = "whois.cymru.com"
CYMRU_PORT = 43
CYMRU_BATCH = 500
CYMRU_TIMEOUT = 30

DEFAULT_CLASS = "unknown"
# Em ordem de exibição: (classe CSS, título).
CLASSES = [
    ("drop-invalid", "Drop-Invalid"),
    ("ignore-roa", "Ignore-ROA"),
    ("prefer-valid", "Prefer-Valid"),
    ("prefer-ignore", "Prefer-Valid or Ignore-ROA"),
    ("prefer-peer/prefer-valid", "Prefer-neighbor or Prefer-valid"),
    ("unknown-protected", "Protected"),
    ("unknown", "Unknown"),
]
CLASS_TITLES = dict(CLASSES)

# (pickle, nome, descrição, prefixo)
PREFIXES = [
    ("p1", "P1", "Short from BadSite and Long from GoodSite, no ROA", "204.9.170.0/24"),
    ("p2", "P2", "Short from BadSite, no ROA", "138.185.228.0/24"),
    ("p3", "P3", "Long from GoodSite, no ROA", "138.185.231.0/24"),
    ("p4", "P4", "Short from BadSite, invalid", "138.185.229.0/24"),
    ("p5", "P5", "Short and invalid from BadSite, Long and valid from GoodSite", "138.185.230.0/24"),
]
PAGE_PREFIX = "p2"  # uma página por ASN presente neste pickle


def esc(value):
    return html.escape(str(value), quote=True)


def load_pickle(path):
    with open(path, "rb") as f:
        return pickle.load(f)


# ---------- whois (Team Cymru) ----------

def parse_cymru(text):
    """Linhas "AS | CC | Registry | Allocated | AS Name" -> {asn: {name, cc, registry, allocated}}."""
    info = {}
    for line in text.splitlines():
        fields = [f.strip() for f in line.split("|")]
        if len(fields) != 5 or not fields[0].isdigit():
            continue
        asn, cc, registry, allocated, name = fields
        name = "" if name == "NO_NAME" else name.removesuffix(f", {cc}" if cc else "")
        info[asn] = {"name": name, "cc": cc, "registry": registry, "allocated": allocated}
    return info


def query_cymru(asns):
    request = "begin\nverbose\n" + "".join(f"AS{asn}\n" for asn in asns) + "end\n"
    with socket.create_connection((CYMRU_HOST, CYMRU_PORT), timeout=CYMRU_TIMEOUT) as conn:
        conn.sendall(request.encode())
        chunks = []
        while chunk := conn.recv(65536):
            chunks.append(chunk)
    return parse_cymru(b"".join(chunks).decode(errors="replace"))


def load_asn_info(asns, cache_path=DEFAULT_ASN_CACHE, use_whois=True):
    """Retorna {asn: info} usando o cache; consulta apenas os ASNs que ainda não estão nele."""
    cache_path = Path(cache_path)
    cache = json.loads(cache_path.read_text()) if cache_path.exists() else {}
    missing = sorted(set(asns) - set(cache), key=int)
    if missing and use_whois:
        print(f"whois: consultando {len(missing)} ASNs em {CYMRU_HOST}", file=sys.stderr)
        for start in range(0, len(missing), CYMRU_BATCH):
            try:
                cache.update(query_cymru(missing[start:start + CYMRU_BATCH]))
            except OSError as error:
                print(f"whois indisponível ({error}); páginas seguem sem informações de registro.", file=sys.stderr)
                break
        cache_path.write_text(json.dumps(cache, indent=1, sort_keys=True))
    return cache


# ---------- HTML ----------

def asn_summary(asn, ctx):
    """Texto de tooltip: AS · nome · país · classificação."""
    info = ctx.info.get(asn, {})
    parts = [f"AS{asn}", info.get("name"), info.get("cc"), ctx.classes.get(asn, DEFAULT_CLASS)]
    return " · ".join(p for p in parts if p)


def chip(asn, ctx, count=1, current=False):
    cls = ctx.classes.get(asn, DEFAULT_CLASS)
    css = f"chip {cls}" + (" self" if current else "")
    repeat = f"<small>×{count}</small>" if count > 1 else ""
    if asn in ctx.pages:
        return f'<a href="{esc(asn)}.html" class="{css}" title="{esc(asn_summary(asn, ctx))}">{esc(asn)}{repeat}</a>'
    return f'<span class="{css}" title="{esc(asn_summary(asn, ctx))}">{esc(asn)}{repeat}</span>'


def path_html(path, asn, ctx):
    """Cadeia de chips; ASNs repetidos em sequência (prepending) viram um chip com ×N."""
    if not path:
        return '<p class="empty">Sem rota para este prefixo.</p>'
    chips = [chip(a, ctx, len(list(group)), current=a == asn) for a, group in groupby(path)]
    return '<div class="path">' + '<span class="arrow">→</span>'.join(chips) + "</div>"


def legend_html():
    items = "".join(f'<span class="chip {cls}">{esc(title)}</span>' for cls, title in CLASSES)
    return f'<footer class="legend">{items}</footer>'


def page(title, body):
    return (
        '<!DOCTYPE html>\n<html lang="pt-BR">\n<head>\n<meta charset="utf-8">\n'
        '<meta name="viewport" content="width=device-width, initial-scale=1">\n'
        f'<title>{esc(title)}</title>\n<link rel="icon" type="image/svg+xml" href="favicon.svg">\n'
        '<link rel="stylesheet" type="text/css" href="styles.css">\n'
        f"</head>\n<body>\n{body}\n</body>\n</html>\n"
    )


def info_card(asn, ctx):
    cls = ctx.classes.get(asn, DEFAULT_CLASS)
    info = ctx.info.get(asn)
    name = info["name"] if info and info["name"] else "Sem informação de registro"
    fields = [("País", info["cc"]), ("Registro", info["registry"].upper()), ("Alocado em", info["allocated"])] if info else []
    meta = "".join(f"<div><dt>{label}</dt><dd>{esc(value)}</dd></div>" for label, value in fields if value)
    return (
        '<section class="card asn-card">'
        f'<div class="asn-head"><h1>AS{esc(asn)}</h1><span class="tag {cls}">{esc(CLASS_TITLES.get(cls, cls))}</span></div>'
        f'<p class="asn-name">{esc(name)}</p>'
        f'<dl class="meta">{meta}</dl>'
        f'<a class="ext" href="https://bgp.he.net/AS{esc(asn)}" target="_blank" rel="noopener">bgp.he.net ↗</a>'
        "</section>"
    )


def asn_page(asn, ctx):
    routes = "".join(
        '<div class="route"><div class="route-info">'
        f'<div class="prefix-head"><span class="pid">{name}</span><code>{prefix}</code></div>'
        f'<p class="desc">{esc(desc)}</p></div>'
        f'<div class="route-path">{path_html(ctx.paths[key].get(asn, []), asn, ctx)}</div></div>'
        for key, name, desc, prefix in PREFIXES
    )
    body = (
        '<nav class="topbar"><a href="index.html">← Índice</a></nav>'
        f'<main>{info_card(asn, ctx)}<h2>Announcements</h2><section class="card routes">{routes}</section></main>{legend_html()}'
    )
    info = ctx.info.get(asn, {})
    return page(" · ".join(p for p in (f"AS{asn}", info.get("name")) if p), body)


def index_item(asn, ctx):
    name = ctx.info.get(asn, {}).get("name", "")
    label = f'<span class="num">{esc(asn)}</span><span class="nm">{esc(name)}</span>'
    link = f'<a href="{esc(asn)}.html" title="{esc(asn_summary(asn, ctx))}">{label}</a>' if asn in ctx.pages else f"<span>{label}</span>"
    return f'<li data-q="{esc(f"{asn} {name}".lower())}">{link}</li>'


def index_page(ctx):
    by_class = {cls: [] for cls, _ in CLASSES}
    for asn, cls in ctx.classes.items():
        by_class.setdefault(cls, []).append(asn)
    columns = []
    for cls, title in CLASSES:
        asns = sorted(by_class.get(cls, []), key=int)
        if not asns:
            continue
        items = "".join(index_item(asn, ctx) for asn in asns)
        columns.append(
            f'<section class="col"><h3 class="{cls}">{esc(title)}<small>{len(asns)}</small></h3><ul>{items}</ul></section>'
        )
    body = (
        '<main><header class="hero"><h1>Classificação dos ASNs</h1>'
        f'<p>{len(ctx.classes)} ASNs classificados</p>'
        '<input id="q" type="search" placeholder="Filtrar por ASN ou nome" autocomplete="off"></header>'
        f'<div class="columns">{"".join(columns)}</div></main>{legend_html()}'
        "<script>const q=document.getElementById('q');q.oninput=()=>{const t=q.value.toLowerCase().trim();"
        "document.querySelectorAll('li[data-q]').forEach(li=>li.hidden=!li.dataset.q.includes(t));};</script>"
    )
    return page("Classificação dos ASNs", body)


# ---------- geração ----------

def read_source(source_dir):
    source = Path(source_dir)
    return load_pickle(source / "classification"), {key: load_pickle(source / key) for key, *_ in PREFIXES}


def collect_asns(source_dir):
    """Todos os ASNs mencionados (classificação e caminhos), para consultar o whois de uma vez."""
    classes, paths = read_source(source_dir)
    asns = set(classes)
    for by_asn in paths.values():
        asns.update(by_asn)
        asns.update(a for path in by_asn.values() for a in path)
    return asns


def generate(source_dir, output_dir, asn_info):
    """Escreve index.html, uma página por ASN, styles.css e favicon.svg em output_dir. Retorna o nº de páginas de ASN."""
    classes, paths = read_source(source_dir)
    pages = set(paths[PAGE_PREFIX])
    ctx = SimpleNamespace(classes=classes, paths=paths, pages=pages, info=asn_info)
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)
    (output / "index.html").write_text(index_page(ctx))
    for asn in pages:
        (output / f"{asn}.html").write_text(asn_page(asn, ctx))
    shutil.copyfile(STYLES_FILE, output / "styles.css")
    shutil.copyfile(FAVICON_FILE, output / "favicon.svg")
    return len(pages)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("source", nargs="?", default=".", help="diretório com classification e p1..p5 (padrão: atual)")
    parser.add_argument("--output", help="onde gravar as páginas (padrão: o próprio diretório de origem)")
    parser.add_argument("--asn-cache", default=DEFAULT_ASN_CACHE, help="arquivo de cache das informações de ASN")
    parser.add_argument("--no-whois", action="store_true", help="não consulta o whois; usa apenas o cache")
    args = parser.parse_args()

    info = load_asn_info(collect_asns(args.source), args.asn_cache, use_whois=not args.no_whois)
    total = generate(args.source, args.output or args.source, info)
    print(f"{total} páginas de ASN geradas")


if __name__ == "__main__":
    main()
