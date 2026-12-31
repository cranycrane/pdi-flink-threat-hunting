"""DGA score of a single domain. Used by both the training and the Spark batch job."""
import json
import math
from collections import Counter

import tldextract

# Bundled suffix list, nothing is downloaded. It uses only the official suffixes, so
# dcky6u1m8u6el.cloudfront.net becomes "cloudfront", not the random subdomain.
_extract = tldextract.TLDExtract(cache_dir=None, suffix_list_urls=(), include_psl_private_domains=False)
NGRAM_SIZES = (2, 3)
SUFFIXES = sorted(_extract.tlds)


def label(domain):
    """The registrable part of a domain without its suffix, or None (wpad, 1.2.3.4, *.arpa)."""
    parts = _extract((domain or "").strip().rstrip(".").lower())
    if not parts.suffix or not parts.domain or parts.suffix.endswith("arpa"):
        return None
    return parts.domain


def features(name):
    """Character n-gram counts normalised to unit length, and the length of the name."""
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
