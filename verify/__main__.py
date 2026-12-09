"""``python -m verify <check> …`` — one subcommand per scripted check."""

from __future__ import annotations

import sys

from verify import (
    agrural,
    ams,
    census,
    cepea,
    cme_sitting,
    dce_closes,
    fx_band,
    fx_cny,
    fx_replay,
    jse_mtm,
    magyp,
    revisions,
)

CHECKS = {
    "fx-cny": fx_cny.main, "fx-band": fx_band.main, "dce": dce_closes.main, "cepea": cepea.main,
    "agrural": agrural.main, "magyp": magyp.main, "ams": ams.main, "jse-mtm": jse_mtm.main, "census": census.main,
    "cme-sitting": cme_sitting.main,
    "revisions": revisions.main, "fx-replay": fx_replay.main,
}


def main(argv: list[str]) -> int:
    if not argv or argv[0] not in CHECKS:
        print(f"usage: python -m verify {{{','.join(CHECKS)}}} [options]", file=sys.stderr)
        return 2
    return CHECKS[argv[0]](argv[1:])


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
