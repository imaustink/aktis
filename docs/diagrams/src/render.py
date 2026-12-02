#!/usr/bin/env python3
"""Render the isometric architecture diagrams to SVG.

Each scene module (architecture.py, crds.py, ...) has build() returning an
iso.Scene; this writes ../<scene>-dark.svg and ../<scene>-light.svg. The docs
embed both, tagged #gh-dark-mode-only / #gh-light-mode-only. Standard
library only. Usage: render.py [scene ...]   (default: all)
"""
import importlib
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SCENES = {
    "architecture": "Aktis architecture: indexing and a turn",
    "turn": "How a turn is decided",
    "invoke": "A turn that calls a tool, step by step",
    "crds": "Custom resources and how they reference each other",
    "core-controller": "core-controller: CRs, Jobs and callbacks",
    "integrations-gateway": "integration-gateway: inbound adapters, routing and replies",
    "event-triggers": "Event triggers: from source to target",
    "software-factory": "The software factory chain",
    "tool-run": "A tool run's event stream",
    "recipe-scraper": "recipe-scraper pipeline",
}
sys.path.insert(0, HERE)
sys.dont_write_bytecode = True
import iso  # noqa: E402

for name in sys.argv[1:] or SCENES:
    if not os.path.exists(os.path.join(HERE, f"{name}.py")):
        print(f"skipped {name}: no {name}.py yet", file=sys.stderr)
        continue
    mod = importlib.import_module(name)
    for mode in ("dark", "light"):
        svg = iso.render(mod.build(), mode, SCENES[name])
        with open(os.path.join(HERE, "..", f"{name}-{mode}.svg"), "w") as f:
            f.write(svg + "\n")
    print(f"rendered {name}")
