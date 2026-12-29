"""Skóre DGA pro jednu doménu. Používá ho trénink i dávka ve Sparku."""
import json
import math
from collections import Counter

import tldextract

# Přibalený seznam koncovek, bez stahování. Bere jen oficiální koncovky, takže
# z dcky6u1m8u6el.cloudfront.net zbude "cloudfront", ne náhodná subdoména.
_extract = tldextract.TLDExtract(cache_dir=None, suffix_list_urls=(), include_psl_private_domains=False)
NGRAM_SIZES = (2, 3)
SUFFIXES = sorted(_extract.tlds)


def label(domain):
    """Registrovatelná část domény bez koncovky, nebo None (wpad, 1.2.3.4, *.arpa)."""
    parts = _extract((domain or "").strip().rstrip(".").lower())
    if not parts.suffix or not parts.domain or parts.suffix.endswith("arpa"):
        return None
    return parts.domain


def features(name):
    """Četnosti znakových n-gramů normované na jednotkovou délku, a délka jména."""
    text = f"^{name}$"
    counts = Counter(text[i:i + n] for n in NGRAM_SIZES for i in range(len(text) - n + 1))
    norm = math.sqrt(sum(c * c for c in counts.values()))
    result = {gram: c / norm for gram, c in counts.items()}
    result["#length"] = min(len(name), 40) / 40
    return result


class Model:
    def __init__(self, weights, intercept, threshold):
        self.weights, self.intercept, self.threshold = weights, intercept, threshold

    @classmethod
    def load(cls, path):
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        return cls(data["weights"], data["intercept"], data["threshold"])

    def score_label(self, name):
        z = self.intercept + sum(self.weights.get(k, 0.0) * v for k, v in features(name).items())
        return 1 / (1 + math.exp(-max(-60.0, min(60.0, z))))

    def score(self, domain):
        name = label(domain)
        return 0.0 if name is None else self.score_label(name)
