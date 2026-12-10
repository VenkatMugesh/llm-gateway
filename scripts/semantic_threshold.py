"""Measure a semantic-cache threshold on labelled pairs.

    python -m scripts.semantic_threshold              # spaCy en_core_web_md (word-vector average)
    python -m scripts.semantic_threshold fastembed    # BAAI/bge-small-en-v1.5 (sentence model)

A threshold is only safe if, at that threshold, wrong hits = 0 on pairs from your own traffic."""
import sys

from gateway.cache import cosine, numbers_of
from scripts.threshold_pairs import PAIRS


def embedder(kind: str):
    if kind == "fastembed":
        from fastembed import TextEmbedding
        model = TextEmbedding("BAAI/bge-small-en-v1.5")
        return lambda t: list(next(iter(model.embed([t]))))
    import spacy
    nlp = spacy.load("en_core_web_md")
    return lambda t: nlp(t).vector.tolist()


def main(kind: str) -> None:
    embed = embedder(kind)
    rows = [(cosine(embed(c), embed(n)), same, numbers_of(c) == numbers_of(n), n) for c, n, same in PAIRS]
    for sim, same, _, new in sorted(rows, reverse=True):
        print(f"{sim:.4f} {'SAME' if same else 'DIFF'}  {new}")
    good = sum(1 for r in rows if r[1])
    print(f"\n{'threshold':>9} {'hits':>5} {'correct':>8} {'wrong':>6} {'wrong (number guard)':>21}")
    for t in (0.85, 0.90, 0.93, 0.95, 0.97, 0.98):
        hits = [r for r in rows if r[0] >= t]
        wrong = sum(1 for r in hits if not r[1])
        guarded = sum(1 for r in hits if not r[1] and r[2])
        print(f"{t:>9.2f} {len(hits):>5} {len(hits) - wrong:>5}/{good} {wrong:>6} {guarded:>21}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "spacy")
