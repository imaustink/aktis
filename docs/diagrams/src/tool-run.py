from iso import Scene


def build():
    s = Scene(unit=24)
    s.legend = [("gold", "parent orchestrator"), ("teal", "event stream"), ("amber", "tool container"), ("pink", "SSRF guard"),
                ("purple", "external model"), ("red", "failed + exit code")]

    # parent
    s.plate(-13, 2, 10, 10, color="gold", label="PARENT")
    s.block(-10.4, 5.5, 0.4, 4.2, 3, 1.4, "gold", label="parent orchestrator", sub="launches, then listens", top=True)

    # failure exits, behind the stages
    fails = [(6.5, "exit 3", "failed: blocked_url", "blocked: SSRF / scheme"),
             (20.5, "exit 4", "failed: extraction", "extraction fails"),
             (28.5, "exit 5", "failed: formatting", "formatting fails")]
    for x, name, sub, _ in fails:
        s.block(x + 0.1, -8, 0, 3.4, 2.6, 0.8, "red", label=name, sub=sub, top=True)

    # the container
    s.plate(0, 0, 37, 13, color="amber", label="RECIPE-SCRAPER CONTAINER")
    z = 0.4
    stages = [(6.5, "pink", "url guard", "assertUrlAllowed"), (13.5, "silver", "classify", None),
              (20.5, "amber", "extract", "web · image · video"), (28.5, "amber", "format", "formatRecipe")]
    for x, c, name, sub in stages:
        s.block(x, 5.5, z, 3.6, 3, 1.2, c, label=name, sub=sub, top=True)
    s.cable([(10.1, 7), (12.9, 7)], z, color="pink", width=2.2)
    s.cable([(17.1, 7), (19.9, 7)], z, color="silver", width=2.2)
    s.cable([(24.1, 7), (27.9, 7)], z, color="amber", width=2.2, label_t=0.5, label="text")
    for (x, _, _, lab) in fails:
        s.cable([(x + 1.8, 5.5), (x + 1.8, -4.8)], z, color="red", width=2, label_t=0.55, label=lab)

    # external model
    s.plate(40, 2, 9, 10, color="purple", label="OPENAI")
    s.block(42.4, 5, 0.4, 4, 3, 1.2, "purple", label="format model", sub="structured output", top=True)
    s.cable([(32.1, 6.2), (41.8, 6.2)], z, color="purple", width=2.2, label_t=0.3, label="schema-constrained")
    s.cable([(42.4, 7.6), (32.1, 7.6)], z, color="purple", width=2.2, label_t=0.22, label="recipe")

    # launch
    s.cable([(-6.2, 7), (5.9, 7)], z, color="gold", width=2.4, label_t=0.5,
            label="docker run · Job\nURL · job id · transport")

    # the event stream
    s.plate(0, 16, 37, 7, color="teal", label="EVENT STREAM", sub="@aktis/messaging sink: stdout · file · callback")
    tiles = [(2.0, "① accepted"), (13.7, "② progress · classify"), (19.0, "③ progress · extract"),
             (23.4, "④ warning × 0..n"), (28.7, "⑤ progress · format"), (33.0, "⑥ succeeded")]
    for x, name in tiles:
        s.block(x, 18.2, z, 3.2, 2.2, 0.5, "green" if "succeeded" in name else "teal", label=name)
    s.cable([(7.2, 8.5), (7.2, 12), (3.6, 12), (3.6, 17.6)], z, color="teal", width=1.8)
    s.cable([(15.3, 8.5), (15.3, 17.6)], z, color="teal", width=1.8)
    s.cable([(21, 8.5), (21, 17.6)], z, color="teal", width=1.8)
    s.cable([(23.7, 8.5), (23.7, 17.6)], z, color="teal", width=1.8)
    s.cable([(29.6, 8.5), (29.6, 17.6)], z, color="teal", width=1.8)
    s.cable([(31.6, 8.5), (31.6, 13.5), (34.6, 13.5), (34.6, 17.6)], z, color="green", width=1.8)
    s.cable([(0, 19.3), (-7.6, 19.3), (-7.6, 9.1)], z, color="teal", width=2.6, glow=True,
            label_seg=0, label_t=0.5, label="events, in order")
    return s
