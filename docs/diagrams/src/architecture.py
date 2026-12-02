from iso import Scene


def build():
    s = Scene(unit=24)
    s.legend = [("gold", "Aktis services"), ("blue", "Temporal engine"), ("green", "custom resources"),
                ("teal", "catalog index"), ("amber", "one-shot Jobs")]

    s.plate(-5, 1, 8, 11, color="purple", label="CLIENT")
    s.block(-2.6, 4.4, 0.4, 3.2, 3, 1.3, "purple", label="User", sub="chat client · API")

    s.plate(11, 0, 45, 32, color="silver", label="KUBERNETES")
    z = 0.4
    s.block(13.5, 4.4, z, 4.6, 3.4, 1.4, "gold", label="agent-orchestrator", sub="facade · identity · triggers", top=True)

    s.plate(20.5, 0.8, 15, 11.4, h=0.35, z=z, color="blue", label="TEMPORAL")
    z2 = z + 0.35
    s.block(23, 6.6, z2, 4, 3, 1.1, "blue", label="engine gateway", top=True)
    s.block(29, 2.4, z2, 4.6, 3.7, 1.5, "blue", label="worker", sub="ConversationWorkflow", top=True)

    s.plate(39, 0.8, 13, 9.4, h=0.35, z=z, color="teal", label="QDRANT")
    s.cylinder(42, 5.4, z2, 1.3, 1.5, "teal", label="skills")
    s.cylinder(48.2, 5.4, z2, 1.3, 1.5, "teal", label="tools · agents")
    s.block(36.5, 12.6, z, 3.8, 2.6, 1.0, "teal", label="catalog-sync", top=True)

    s.plate(20.5, 17, 15, 13.6, h=0.35, z=z, color="green", label="CUSTOM RESOURCES")
    for i, n in enumerate(("Tool", "Skill", "Agent")):
        s.block(21.7 + i * 3.8, 18.4, z2, 2.8, 2.4, 0.9, "green", label=n)
    s.block(22.4, 25.4, z2, 3.4, 2.6, 0.7, "green", label="ToolRun")
    s.block(27, 25.4, z2, 3.4, 2.6, 0.7, "green", label="AgentRun")
    s.block(38.5, 24.6, z, 4, 3, 1.2, "green", label="core-controller", top=True)

    s.plate(45, 17, 9, 13.6, h=0.35, z=z, color="amber", label="JOBS")
    s.block(47, 19, z2, 3.2, 2.6, 1.0, "amber", label="Tool Job", top=True)
    s.block(47, 25.4, z2, 3.2, 2.6, 1.0, "amber", label="Agent Job", top=True)

    # indexing, continuous (dashed)
    s.cable([(31.7, 19.6), (38.4, 19.6), (38.4, 15.2)], z, color="teal", width=1.8, dash="6 5",
            label_seg=0, label_t=0.7, label="watch")
    s.cable([(40.3, 13.9), (48.2, 13.9), (48.2, 6.7)], z, color="teal", width=1.8, dash="6 5",
            label_seg=1, label_t=0.45, label="embed + upsert")
    # a turn
    s.cable([(0.6, 5.6), (12.9, 5.6)], z, color="purple", width=2.2, label_t=0.36, label="① POST /chat · /invoke")
    s.cable([(13.5, 7.2), (0.6, 7.2)], z, color="gold", width=2.2, label_t=0.42, label="⑧ SSE reply")
    s.cable([(18.1, 7.6), (22.4, 7.6)], z, color="gold", width=2.2, label_t=0.3, label="② caller + turn")
    s.cable([(25, 6.6), (25, 3.6), (28.4, 3.6)], z2, color="blue", width=2.2, label_seg=1, label_t=0.5,
            label="③ start / update")
    s.cable([(33.6, 5.4), (40.7, 5.4)], z2, color="blue", width=2.8, glow=True, label_t=0.5,
            label="④ RAG, filtered\nto caller's roles")
    s.cable([(33.2, 6.1), (33.2, 23.4), (28.7, 23.4), (28.7, 24.8)], z2, color="blue", width=2.2,
            label_seg=0, label_t=0.38, label="⑤ create run CR")
    s.cable([(38.5, 26.4), (30.4, 26.4)], z, color="green", width=2.2, label_t=0.45, label="reconcile")
    s.cable([(42.5, 26.6), (46.4, 26.6)], z, color="green", width=2.2, label_t=0.5, label="⑥ Job + secrets")
    s.cable([(41.5, 24.6), (41.5, 20.3), (46.4, 20.3)], z, color="green", width=2.2)
    s.cable([(48.6, 19), (48.6, 16.2), (25, 16.2), (25, 9.6)], z, color="amber", width=2.4,
            label_seg=1, label_t=0.5, label="⑦ HMAC callback → signal")
    return s
