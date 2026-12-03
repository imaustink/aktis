from iso import Scene


def build():
    s = Scene(unit=24)
    s.legend = [("green", "tools & agents"), ("blue", "knowledge base"), ("pink", "MCP"),
                ("orange", "events"), ("purple", "identity")]
    z = 0.4

    # tools & agents, the core of the catalog
    s.plate(13, 8, 20.5, 21.5, color="green", label="TOOLS & AGENTS")
    s.block(16, 10, z, 3.4, 2.6, 1.0, "green", label="Skill")
    s.block(26, 10, z, 4, 2.6, 1.2, "green", label="Agent")
    s.block(21, 18, z, 3.4, 2.6, 1.2, "green", label="Tool")
    s.block(13.8, 18.4, z, 3.4, 2.4, 0.7, "green", label="LocalTool", sub="in-pod, no Job")
    s.block(19.6, 25.6, z, 3.2, 2.4, 0.6, "green", label="ToolRun")
    s.block(27, 25.6, z, 3.4, 2.4, 0.6, "green", label="AgentRun")

    s.cable([(19.4, 11), (26, 11)], z, color="green", width=2, label_t=0.72, label="agentRefs")
    s.cable([(26, 12.1), (19.4, 12.1)], z, color="green", width=2, label_t=0.7, label="skillRefs")
    s.cable([(18.5, 12.6), (18.5, 19.3), (21, 19.3)], z, color="green", width=2, label_seg=0, label_t=0.55,
            label="toolRefs")
    s.cable([(26.8, 12.6), (26.8, 18.6), (24.4, 18.6)], z, color="green", width=2, label_seg=0, label_t=0.35,
            label="toolRefs")
    s.cable([(24.4, 20.2), (28.6, 20.2), (28.6, 12.6)], z, color="green", width=2, label_seg=0, label_t=0.5,
            label="agentRef")
    s.cable([(21.2, 25.6), (21.2, 20.6)], z, color="green", width=2, label_t=0.5, label="toolRef")
    s.cable([(29.6, 25.6), (29.6, 12.6)], z, color="green", width=2, label_t=0.22, label="agentRef")

    # knowledge base
    s.plate(0, 8, 10, 21.5, color="blue", label="KNOWLEDGE BASE")
    s.block(2.6, 9, z, 4.6, 2.6, 1.1, "blue", label="KnowledgeBase")
    s.block(3, 17.4, z, 3.8, 2.6, 0.9, "blue", label="Corpus")
    s.block(3, 25.6, z, 3.8, 2.6, 0.9, "blue", label="Connection")
    s.cable([(4.9, 11.6), (4.9, 17.4)], z, color="blue", width=2, label_t=0.35, label="corpusRefs")
    s.cable([(4.9, 20), (4.9, 25.6)], z, color="blue", width=2, label_t=0.35, label="connectionRef")
    s.cable([(7.2, 10.6), (16, 10.6)], z, color="blue", width=2, dash="6 5", label_t=0.45, label="derives a Skill")

    # MCP
    s.plate(13, -9, 22, 12, color="pink", label="MCP")
    s.block(16, -6, z, 3.4, 2.6, 0.9, "pink", label="MCPTool")
    s.block(28, -6, z, 4, 2.6, 1.1, "pink", label="MCPServer")
    s.cable([(28, -4.7), (19.4, -4.7)], z, color="pink", width=2, label_t=0.55, label="discovers & owns")
    s.cable([(17.7, -3.4), (17.7, 10)], z, color="pink", width=2, dash="6 5", label_t=0.6,
            label="joins the catalog\nreferenced by Skills")

    # events
    s.plate(13, 34, 20.5, 8, color="orange", label="EVENTS")
    s.block(15.5, 36, z, 4, 2.6, 0.9, "orange", label="EventSource")
    s.block(24.5, 36, z, 4.2, 2.6, 1.1, "orange", label="EventTrigger")
    s.cable([(24.5, 37.3), (19.5, 37.3)], z, color="orange", width=2, label="sourceRef")
    s.cable([(25.6, 36), (25.6, 23.2), (23.6, 23.2), (23.6, 20.6)], z, color="orange", width=2.2,
            label_seg=0, label_t=0.37, label="skillRef · agentRef · toolRef")

    # identity: one bus from every kind that calls out on someone's behalf
    s.block(41, 14.6, z, 4.2, 3, 1.3, "purple", label="IdentityProvider", top=True)
    bus = dict(color="purple", width=2, arrow=False)
    s.cable([(32, -4.7), (37, -4.7), (37, 15.9)], z, **bus)
    s.cable([(30, 11.3), (37, 11.3)], z, **bus)
    s.cable([(24.4, 19.2), (37, 19.2)], z, **bus)
    s.cable([(4.9, 28.2), (4.9, 32.4), (37, 32.4), (37, 15.9)], z, **bus)
    s.cable([(37, 15.9), (41, 15.9)], z, color="purple", width=2.4)
    s.text(37, 4, z, "identityProviders", size=13, color="purple", weight=700, rotate=-30)
    return s
