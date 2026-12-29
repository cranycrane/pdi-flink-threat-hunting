"""Trénink klasifikátoru DGA: n-gramy znaků a logistická regrese.

Kladné příklady jsou ukázkové domény z repozitáře baderj, záporné žebříček
Tranco. Čtvrtina rodin se při tréninku vůbec nepoužije; měří, jak si model
poradí s neznámým malwarem.
"""
import argparse
import csv
import io
import json
import random
import re
import tarfile
import zipfile
from pathlib import Path

import numpy as np
from sklearn.feature_extraction import DictVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score

from scorer import SUFFIXES, Model, features, label

THRESHOLD = 0.9
PER_FAMILY = 2000  # aby několik velkých rodin nepřevážilo ostatní
MIN_FAMILY = 20
# Záchyty ZLoaderu slouží k ověření detekce, jeho domény proto nesmí do tréninku.
HELD_OUT = {"zloader"}
# Zvláštní případy pro kontrolu shody s Javou
EDGE_CASES = ["", "wpad", "wpad.", "com", "192.168.1.1", "1.0.168.192.in-addr.arpa", "WWW.Google.COM.",
              "a.b.co.uk", "co.uk", "x.city.kawasaki.jp", "a.b.kawasaki.jp", "kawasaki.jp", "hao123,com",
              "dcky6u1m8u6el.cloudfront.net", "xn--e1afmkfd.xn--p1ai", "_ldap._tcp.dc.example.org", "a..com"]
DOMAIN = re.compile(r"[a-z0-9-]+(\.[a-z0-9-]+)+")


def read_tranco(path, top):
    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path) as z:
            text = z.read(z.namelist()[0]).decode()
    else:
        text = path.read_text(encoding="utf-8")
    names = {}
    for row in csv.reader(io.StringIO(text)):
        if len(names) >= top:
            break
        if len(row) == 2 and (name := label(row[1])):
            names.setdefault(name)
    return list(names)


def read_dga(path, benign, rng):
    families = {}
    with tarfile.open(path) as tar:
        for member in tar:
            parts = member.name.split("/")
            if member.isfile() and len(parts) >= 3 and member.name.endswith(".txt"):
                lines = tar.extractfile(member).read().decode("utf-8", "ignore").lower().split()
                found = families.setdefault(parts[1], set())
                found.update(n for d in lines if DOMAIN.fullmatch(d) and (n := label(d)))
    result = {}
    for family, names in sorted(families.items()):
        names = sorted(names - benign)  # vypadnou např. poskytovatelé dynamického DNS
        if len(names) >= MIN_FAMILY:
            rng.shuffle(names)
            result[family] = names[:PER_FAMILY]
    return result


def split(items, part=0.8):
    cut = int(len(items) * part)
    return items[:cut], items[cut:]


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--tranco", type=Path, required=True)
    p.add_argument("--dga", type=Path, required=True, help="archiv tar.gz s repozitářem baderj")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--top", type=int, default=100_000, help="kolik jmen z Tranco použít")
    p.add_argument("--source", default="", help="popis verzí dat do metrics.json")
    p.add_argument("--seed", type=int, default=1)
    args = p.parse_args()
    rng = random.Random(args.seed)

    benign = read_tranco(args.tranco, args.top)
    families = read_dga(args.dga, set(benign), rng)
    rng.shuffle(benign)
    benign_train, benign_test = split(benign)
    order = sorted(families)
    rng.shuffle(order)
    unseen = HELD_OUT | set(order[:len(order) // 4])
    dga_train, tests = [], {}
    for family, names in families.items():
        if family in unseen:
            tests[family] = names
        else:
            train, tests[family] = split(names)
            dga_train += train
    print(f"Trénink: {len(benign_train)} běžných, {len(dga_train)} DGA; "
          f"rodin {len(families)}, z toho {len(unseen)} jen v testu", flush=True)

    vectorizer = DictVectorizer(dtype=np.float32)
    x = vectorizer.fit_transform([features(n) for n in benign_train + dga_train])
    y = np.r_[np.zeros(len(benign_train)), np.ones(len(dga_train))]
    frequent = np.flatnonzero(np.asarray((x > 0).sum(axis=0)).ravel() >= 3)
    model = LogisticRegression(class_weight="balanced", max_iter=2000).fit(x[:, frequent], y)
    names = vectorizer.get_feature_names_out()[frequent]
    weights = {n: round(float(w), 5) for n, w in zip(names, model.coef_[0])}
    # Měří se už exportovaný model, tedy přesně to, co poběží v proudu.
    exported = Model(weights, round(float(model.intercept_[0]), 5), THRESHOLD)

    def scores(items):
        return np.array([exported.score_label(n) for n in items])

    negative = scores(benign_test)
    positive = {f: scores(items) for f, items in tests.items()}

    def summary(chosen):
        s = np.concatenate([positive[f] for f in chosen])
        hits, false = (s > THRESHOLD).sum(), (negative > THRESHOLD).sum()
        return {
            "domains": len(s),
            "roc_auc": round(roc_auc_score(np.r_[np.zeros(len(negative)), np.ones(len(s))],
                                           np.r_[negative, s]), 4),
            "accuracy": round(float((hits + len(negative) - false) / (len(s) + len(negative))), 4),
            "precision": round(float(hits / max(hits + false, 1)), 4),
            "recall": round(float(hits / len(s)), 4),
        }

    metrics = {
        "source": args.source,
        "threshold": THRESHOLD,
        "benign_test_domains": len(negative),
        "false_positive_rate": round(float((negative > THRESHOLD).mean()), 4),
        "known_families": summary([f for f in tests if f not in unseen]),
        "unseen_families": summary(sorted(unseen)),
        "recall_by_family": {
            f: {"recall": round(float((s > THRESHOLD).mean()), 3), "domains": len(s), "unseen": f in unseen}
            for f, s in sorted(positive.items(), key=lambda i: (i[1] > THRESHOLD).mean())},
    }
    args.out.mkdir(parents=True, exist_ok=True)
    data = {"threshold": THRESHOLD, "intercept": exported.intercept, "weights": weights}
    (args.out / "model.json").write_text(json.dumps(data, ensure_ascii=False, indent=0), encoding="utf-8")
    # Pro Javu: seznam koncovek a domény, na kterých se při sestavení ověří stejné skóre.
    (args.out / "suffixes.txt").write_text("\n".join(SUFFIXES) + "\n", encoding="utf-8")
    checks = [f"{n}.{rng.choice(SUFFIXES).lstrip('*!.')}" for f in tests for n in tests[f][:5]]
    checks += [f"www.{n}.{rng.choice(SUFFIXES).lstrip('*!.')}" for n in benign_test[:250]] + EDGE_CASES
    (args.out / "examples.csv").write_text(
        "".join(f"{d}\t{exported.score(d)!r}\n" for d in checks), encoding="utf-8")
    (args.out / "metrics.json").write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Falešné poplachy na běžných doménách: {metrics['false_positive_rate']:.2%}")
    for key, text in (("known_families", "Známé rodiny"), ("unseen_families", "Neznámé rodiny")):
        m = metrics[key]
        print(f"{text}: accuracy {m['accuracy']:.1%}, precision {m['precision']:.1%}, "
              f"recall {m['recall']:.1%}, AUC {m['roc_auc']:.3f}")


if __name__ == "__main__":
    main()
