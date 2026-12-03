"""Gera os dados do site estático (site/assets/data.js) a partir dos experimentos.

Uso: python3 build_site.py [--base-dir DIR] [--output DIR] [--asn-cache ARQ] [--no-whois] [nome=diretório ...]
Por padrão usa bgp_only e bgp_traceroute dentro de --base-dir (~/experientos); "nome=diretório" substitui isso.
Cada diretório tem seventh_experiment_*.json e, ao lado, as pastas seventh_experiment_*/<cidade>/ com os pickles.
Para cada cidade roda o page-generator (rov/code/html) e grava as páginas em
<output>/raw/<nome>/<experimento>/<cidade>/; os diretórios de origem não são alterados.
O resultado (site/) é totalmente estático e pode ser publicado no GitHub Pages.
"""
import argparse
import importlib.util
import json
import shutil
import sys
from datetime import datetime
from pathlib import Path

import asn_consistency as ac

SITE_DIR = Path(__file__).resolve().parent / "site"
HTML_GENERATOR = Path(__file__).resolve().parents[1] / "html" / "page-generator.py"
DEFAULT_BASE_DIR = Path.home() / "experientos"
DEFAULT_DATASET_NAMES = ("bgp_only", "bgp_traceroute")
EXPERIMENT_PREFIX = "seventh_experiment_"
ALL_SCOPE = "all"
MISSING = -1
RAW_DIR_NAME = "raw"
CLASSIFICATION_FILE = "classification"


def load_experiments(directory):
    """{experimento: {cidade: {asn: label}}} para cada seventh_experiment_*.json do diretório."""
    paths = ac.find_dumps([directory])
    if not paths:
        sys.exit(f"Nenhum seventh_experiment_*.json em {directory}")
    return {p.stem.removeprefix(EXPERIMENT_PREFIX): json.loads(p.read_text()) for p in paths}


def build_scope(columns, label_index, page_exists):
    """columns: {coluna: {asn: label}}.

    Retorna resumo e uma linha por ASN: [asn, conflitos, final, células, colunas sem página bruta].
    """
    by_asn = ac.group_by_asn(columns)
    inconsistent = ac.analyze(by_asn)
    summary = ac.summarize(by_asn, inconsistent)
    names = sorted(columns)
    rows = [
        [
            int(asn),
            [list(pair) for pair in inconsistent.get(asn, [])],
            None if asn in inconsistent else ac.final_label(by_asn[asn]),
            [label_index[columns[c][asn]] if asn in columns[c] else MISSING for c in names],
            [i for i, c in enumerate(names) if asn in columns[c] and not page_exists(c, asn)],
        ]
        for asn in sorted(by_asn, key=int)
    ]
    return {
        "columns": names,
        "summary": {
            key: summary[key]
            for key in ("total", "n_ok", "n_bad", "pairs", "label_totals", "final_totals")
        },
        "rows": rows,
    }


def build_dataset(experiments, label_index, raw_dir):
    def page_exists(exp, city, asn):
        return (raw_dir / exp / city / f"{asn}.html").exists()

    scopes = {}
    if len(experiments) > 1:
        flat = {f"{exp}/{city}": labels for exp, cities in experiments.items() for city, labels in cities.items()}
        scopes[ALL_SCOPE] = build_scope(flat, label_index, lambda column, asn: page_exists(*column.split("/"), asn))
    for exp, cities in sorted(experiments.items()):
        scopes[exp] = build_scope(cities, label_index, lambda city, asn, exp=exp: page_exists(exp, city, asn))
    return {"scopes": scopes}


def load_page_generator():
    # O nome do arquivo tem hífen, então não dá para usar import.
    spec = importlib.util.spec_from_file_location("page_generator", HTML_GENERATOR)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def find_city_dirs(source_dir):
    """[(experimento, cidade, diretório)] das pastas que contêm os pickles de classificação."""
    return [
        (exp_dir.name.removeprefix(EXPERIMENT_PREFIX), city_dir.name, city_dir)
        for exp_dir in sorted(source_dir.glob(f"{EXPERIMENT_PREFIX}*/"))
        for city_dir in sorted(p for p in exp_dir.iterdir() if p.is_dir())
        if (city_dir / CLASSIFICATION_FILE).is_file()
    ]


def generate_raw_pages(generator, cities, raw_dir, asn_info):
    """Gera as páginas de cada cidade em raw_dir/<experimento>/<cidade>. Retorna o nº de páginas de ASN."""
    shutil.rmtree(raw_dir, ignore_errors=True)
    return sum(generator.generate(path, raw_dir / exp / city, asn_info) for exp, city, path in cities)


def ordered_labels(datasets):
    found = {
        label
        for experiments in datasets.values()
        for cities in experiments.values()
        for labels in cities.values()
        for label in labels.values()
    }
    known = [l for l in ac.LABEL_PRIORITY if l in found]
    aliases = [l for l in sorted(found) if l not in known and ac.LABEL_ALIASES.get(l) in known]
    others = sorted(found - set(known) - set(aliases))
    return known + aliases + others


def parse_datasets(args, base_dir):
    if not args:
        return {name: base_dir / name for name in DEFAULT_DATASET_NAMES}
    pairs = [arg.partition("=") for arg in args]
    if any(not sep for _, sep, _ in pairs):
        sys.exit("Use o formato nome=diretório")
    return {name: Path(path).expanduser() for name, _, path in pairs}


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base-dir", type=Path, default=DEFAULT_BASE_DIR, help=f"pasta com {' e '.join(DEFAULT_DATASET_NAMES)} (padrão: {DEFAULT_BASE_DIR})")
    parser.add_argument("--output", type=Path, default=SITE_DIR, help="diretório do site (padrão: site/)")
    parser.add_argument("--asn-cache", type=Path, help="cache das informações de ASN (padrão: o do page-generator)")
    parser.add_argument("--no-whois", action="store_true", help="não consulta o whois; usa apenas o cache")
    parser.add_argument("datasets", nargs="*", help="nome=diretório")
    args = parser.parse_args()

    sources = parse_datasets(args.datasets, args.base_dir.expanduser())
    experiments = {name: load_experiments(path) for name, path in sources.items()}
    labels = ordered_labels(experiments)
    label_index = {label: i for i, label in enumerate(labels)}

    generator = load_page_generator()
    cities = {name: find_city_dirs(path) for name, path in sources.items()}
    all_asns = set().union(*(generator.collect_asns(path) for found in cities.values() for _, _, path in found))
    asn_info = generator.load_asn_info(all_asns, args.asn_cache or generator.DEFAULT_ASN_CACHE, use_whois=not args.no_whois)
    for name in sources:
        total = generate_raw_pages(generator, cities[name], args.output / RAW_DIR_NAME / name, asn_info)
        print(f"{name}: {len(cities[name])} pontos de observação, {total} páginas de ASN")

    data = {
        "generated": datetime.now().strftime("%Y-%m-%d %H:%M"),
        "labels": labels,
        "datasets": {
            name: build_dataset(exps, label_index, args.output / RAW_DIR_NAME / name)
            for name, exps in experiments.items()
        },
    }

    target = args.output / "assets" / "data.js"
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(generator.FAVICON_FILE, target.parent / "favicon.svg")
    target.write_text("window.BGP_DATA=" + json.dumps(data, separators=(",", ":")) + ";\n")
    print(f"{target} ({target.stat().st_size / 1024:.0f} KB)")


if __name__ == "__main__":
    main()
