from iso import Scene


def build():
    s = Scene(unit=24)
    s.legend = [("gold", "agent-orchestrator"), ("green", "custom resources"), ("teal", "vector store"),
                ("amber", "one-shot Jobs")]

    s.plate(-6, 1, 8, 11, color="purple", label="CLIENT")
    s.block(-3.6, 4.4, 0.4, 3.2, 3, 1.3, "purple", label="User", sub="chat client")

    s.plate(11, 0, 49, 32, color="silver", label="KUBERNETES")
    z = 0.4
    s.block(13.5, 4.2, z, 4.6, 3.6, 1.4, "gold", label="agent-orchestrator", sub="Deployment", top=True)
    s.block(26, 6.4, z, 4.4, 3, 1.1, "gold", label="CallbackReceiver", sub="port 8080", top=True)

    s.plate(37, 1, 10, 8, h=0.35, z=z, color="teal", label="QDRANT")
    s.cylinder(42, 4.6, z + 0.35, 1.4, 1.6, "teal", label="vector store")

    z2 = z + 0.35
    s.plate(20.5, 16, 18.5, 14.6, h=0.35, z=z, color="green", label="CUSTOM RESOURCES", sub="core.aktis.ai/v1alpha2")
    for i, n in enumerate(("Tool", "Skill", "Agent")):
        s.block(21.7 + i * 4.4, 18.6, z2, 3, 2.4, 0.9, "green", label=n)
    s.block(22.4, 25.6, z2, 3.4, 2.6, 0.7, "green", label="ToolRun", sub="toolRef · args")
    s.block(28, 25.6, z2, 3.4, 2.6, 0.7, "green", label="AgentRun", sub="revisionRef · goal")
    s.block(33.6, 25.6, z2, 4.4, 2.6, 0.7, "green", label="AgentRevision", sub="compiled Agent")
    s.block(44, 20.5, z, 4.2, 3.2, 1.3, "green", label="core-controller", sub="Deployment", top=True)

    s.plate(50, 16, 9, 14.6, h=0.35, z=z, color="amber", label="JOBS")
    s.block(52, 20.4, z2, 3.4, 2.6, 1.0, "amber", label="Tool Job", top=True)
    s.block(52, 26.4, z2, 3.4, 2.6, 1.0, "amber", label="Agent Job", top=True)

    s.cable([(-0.4, 5.4), (13.5, 5.4)], z, color="purple", width=2.2, label_t=0.3,
            label="POST /v1/chat/completions")
    s.cable([(13.5, 7.2), (-0.4, 7.2)], z, color="gold", width=2.2, label_t=0.62, label="final SSE chunk")
    s.cable([(18.1, 4.6), (40.6, 4.6)], z, color="teal", width=2.6, glow=True, label_t=0.78,
            label="RAG skill selection")
    s.cable([(15, 7.8), (15, 19.8), (21.7, 19.8)], z, color="gold", width=1.8, dash="6 5", label_seg=0,
            label_t=0.6, label="reads catalog\n+ revisions")
    s.cable([(17, 7.8), (17, 26.9), (22.4, 26.9)], z, color="gold", width=2.2, label_seg=0, label_t=0.72,
            label="create run CRs")
    s.cable([(45, 20.5), (45, 17.2), (39, 17.2)], z, color="green", width=2.4, label_seg=1, label_t=0.8,
            label="watches + reconciles,\ncompiles revisions")
    s.cable([(48.2, 21.7), (52, 21.7)], z, color="green", width=2.2)
    s.cable([(46, 23.7), (46, 27.7), (52, 27.7)], z, color="green", width=2.2, label_seg=1, label_t=0.2,
            label="creates Jobs\nfrom the revision")
    s.cable([(53.7, 20.4), (53.7, 12.5), (28.2, 12.5), (28.2, 9.4)], z, color="amber", width=2.4,
            label_seg=1, label_t=0.4, label="HMAC POST /callback/:id")
    s.cable([(26, 7.4), (18.1, 7.4)], z, color="gold", width=2.2, label_t=0.72, label="resolves pending\npromise")
    return s
