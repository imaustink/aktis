from iso import Scene


def build():
    s = Scene(unit=24)

    s.plate(-11, 2, 8, 13, color="purple", label="CALLER")
    s.block(-8.6, 6.4, 0.4, 3.2, 4.6, 1.3, "purple", label="User / caller")

    s.plate(8, 0, 38, 26, color="silver", label="KUBERNETES")
    z = 0.4
    s.block(11, 6.4, z, 5, 4.6, 1.6, "gold", label="Orchestrator",
            sub="identity → roles · skill fit\nplan · fold result", top=True)

    s.plate(23, 1, 10, 8, h=0.35, z=z, color="teal", label="QDRANT")
    s.cylinder(28, 5, z + 0.35, 1.4, 1.6, "teal", label="RAG index", sub="skills collection")

    s.block(23.5, 15.5, z, 4.6, 3.2, 1.1, "silver", label="Kubernetes API", top=True)

    s.plate(36, 13, 8, 10, h=0.35, z=z, color="amber", label="JOB")
    s.block(38, 15.5, z + 0.35, 3.4, 3, 1.1, "amber", label="Tool Job", sub="e.g. recipe-scraper", top=True)

    # caller <-> orchestrator
    s.cable([(-5.4, 7.2), (11, 7.2)], z, color="purple", width=2.2, label_t=0.15,
            label="① POST /invoke + Bearer")
    s.cable([(11, 8.6), (-5.4, 8.6)], z, color="gold", width=2.2, label_t=0.66,
            label="② 202 { id, pending }")
    s.cable([(-5.4, 10.2), (11, 10.2)], z, color="purple", width=2.2, label_t=0.56, dash="6 5",
            label="⑨ GET /invoke/:id (poll)\n→ status · result | error")
    # retrieval (skipped when the active skill still fits)
    s.cable([(13, 6.4), (13, 4.4), (26.6, 4.4)], z, color="teal", width=2.4, glow=True, label_seg=1, label_t=0.45,
            label="③ similarity search\nrole ∈ allowed_roles")
    s.cable([(28.6, 6.4), (28.6, 8.6), (16, 8.6)], z, color="teal", width=2.2, label_seg=1, label_t=0.62,
            label="④ ranked skills")
    # job lifecycle
    s.cable([(12.5, 11), (12.5, 16.6), (23.5, 16.6)], z, color="gold", width=2.2, label_seg=0, label_t=0.55,
            label="⑤ create Job\nonly if a tool was chosen")
    s.cable([(28.1, 17), (38, 17)], z, color="green", width=2.2, label_t=0.45, label="⑥ schedule + start")
    s.cable([(39.7, 15.5), (39.7, 11.6), (16, 11.6), (16, 10.2)], z, color="amber", width=2.4, label_seg=1,
            label_t=0.22, label="⑦ progress / result events\n@aktis/messaging callback")
    s.cable([(14.5, 11), (14.5, 18.2), (23.5, 18.2)], z, color="gold", width=1.8, dash="6 5", label_seg=1,
            label_t=0.55, label="⑧ watch Job status")
    return s
