"""The verifier: independent checks of the numbers the site displays (AL1 #640, spec #639).

It sits **outside the product**. It reads each basket number as the reader saw it
on a built edition's rendered page, fetches the publisher of record (or a second
provider, or recomputes a derived number), converts with its own unit constants,
grades the difference against its own versioned tolerance file, and writes one
verification record per checked number to ``verification/records/``.

The independence boundary, enforced by ``tests/test_verify_boundary.py``:

* this package imports nothing from the repo — not ``config``, ``fetchers``,
  ``pipeline``, ``pricing``, ``trust``, ``analysis``, ``app``, ``main`` or
  ``mirror_mcp`` — only the standard library and third-party HTTP, parsing,
  PDF and browser libraries;
* it imports no LLM SDK. An agent may *run* it; no model decides a result.
* it imports nothing dynamically — no ``exec``, ``eval``, ``compile``,
  ``__import__``, ``importlib``, ``runpy``, ``imp``, ``pkgutil`` or ``builtins`` —
  because a string can name product code where no static check reads it (#684).

What it shares with the product is one seam, the product's ``data-verify-*``
locators on rendered numbers (``config.VERIFY_LOCATED_BLOCKS``). They find an
element and nothing more: every value, unit and date is read from visible text.

Owner decision 2026-11-25 (#479): if this package ever imports product code,
its independence is nominal, and its tolerances move to ``config.py``.

Run it::

    python -m verify fx-cny --edition docs            # live ECB document
    python -m verify fx-cny --edition docs --ecb-xml saved.xml
    python -m verify dce --edition docs               # stratum 2, live DCE, headless Chrome
    python -m verify dce --edition docs --dce-dir saved/
    python -m verify cepea --edition docs             # stratum 3, live CEPEA series XLS
    python -m verify agrural --edition docs           # stratum 3u, unverifiable
    python -m verify jse-mtm --edition docs           # stratum 10, the JSE dated MTM file
    python -m verify census --edition docs            # every registered check
    python -m verify cme-sitting --initials PB        # stratum 1, a person types the CME bulletin (AL11 #651)
    python -m verify census --edition docs --check crush --check landed   # strata 7 + 8 (AL9 #648)

Exit status: 0 when every displayed number was graded (a discrepancy is a
graded result, never a crash); 1 when any record is ``not checked`` — the
record is still written, with its reason and typed ``cause``; 2 on a usage or
setup error, before any record exists. ``census`` alone exits 0 when its only
``not checked`` records are the source's cause (``record.SOURCE_CAUSES``,
#807), and says so.
"""
