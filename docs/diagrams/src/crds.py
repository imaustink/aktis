from iso import Scene


def build():
    s = Scene(unit=24)
    s.legend = [("green", "agents"), ("teal", "tools & skills"), ("pink", "MCP"),
                ("blue", "knowledge base"), ("orange", "events"), ("purple", "identity")]
    z = 0.4
    r1, r2, r3 = 10, 20.5, 29    # block rows (y)

    # agents (docs/adr/0065): an Agent pairs a runtime with a template and is
    # compiled into immutable revisions that runs launch from.
    s.plate(27, 8, 32, 26, color="green", label="AGENTS", sub="core.aktis.ai/v1alpha2")
    s.block(28.5, r1, z, 4.6, 2.6, 1.1, "green", label="AgentTemplate")
    s.block(42, r1, z, 4, 2.6, 1.3, "green", label="Agent")
    s.block(53, r1, z, 4.6, 2.6, 1.1, "green", label="AgentRuntime", sub="builtin · claudeCode\nopencode · byo")
    s.block(28.5, r2, z, 4.6, 2.4, 0.8, "green", label="ModelConfig")
    s.block(42, r2, z, 4.6, 2.6, 0.8, "green", label="AgentRevision", sub="immutable")
    s.block(53, r2, z, 4.6, 2.4, 0.8, "green", label="EgressPolicy")
    s.block(42, r3, z, 4, 2.4, 0.6, "green", label="AgentRun")

    s.cable([(42, r1 + 1.0), (33.1, r1 + 1.0)], z, color="green", width=2, label_t=0.75, label="template.ref")
    s.cable([(33.1, r1 + 2.2), (42, r1 + 2.2)], z, color="green", width=2, label_t=0.78, label="subAgents[]")
    s.cable([(46, r1 + 1.3), (53, r1 + 1.3)], z, color="green", width=2, label_t=0.45, label="runtimeRef")
    s.cable([(30.8, r1 + 2.6), (30.8, r2)], z, color="green", width=2, label_t=0.3, label="modelConfigRef")
    s.cable([(43.4, r1 + 2.6), (43.4, r2)], z, color="green", width=2, dash="6 5", label_t=0.3, label="compiles to")
    s.cable([(45.2, r3), (45.2, r2 + 2.6)], z, color="green", width=2, label_t=0.3, label="revisionRef")
    s.cable([(55.3, r1 + 2.6), (55.3, r2)], z, color="green", width=2, label_t=0.3, label="egressPolicyRefs")

    # tools & skills
    s.plate(13, 8, 11.5, 26, color="teal", label="TOOLS & SKILLS")
    s.block(15.5, r1, z, 3.6, 2.6, 1.0, "teal", label="Skill")
    s.block(15.5, r2, z, 3.6, 2.6, 1.2, "teal", label="Tool", sub="job · local")
    s.block(15.5, r3, z, 3.6, 2.4, 0.6, "teal", label="ToolRun")
    s.cable([(28.5, r1 + 0.8), (19.1, r1 + 0.8)], z, color="teal", width=2, label_t=0.5, label="skills[]")
    s.cable([(28.5, r1 + 2.2), (26, r1 + 2.2), (26, r2 + 0.7), (19.1, r2 + 0.7)], z, color="teal", width=2,
            label_seg=1, label_t=0.3, label="tools[]")
    s.cable([(17.3, r1 + 2.6), (17.3, r2)], z, color="teal", width=2, label_t=0.3, label="tools[]")
    s.cable([(17.3, r3), (17.3, r2 + 2.6)], z, color="teal", width=2, label_t=0.3, label="toolRef")

    # MCP: the server carries the per-tool policy and its discovered tools
    s.plate(13, -10, 11.5, 13, color="pink", label="MCP")
    s.block(15, -6.5, z, 4.6, 2.6, 1.1, "pink", label="MCPServer", sub="tools[] policy\ndiscoveredTools")
    s.cable([(30.8, r1), (30.8, -4.4), (19.6, -4.4)], z, color="pink", width=2, label_seg=1, label_t=0.45,
            label="tools[] (MCPServer)")

    # knowledge base
    s.plate(0, 8, 10, 26, color="blue", label="KNOWLEDGE BASE")
    s.block(2.6, 9, z, 4.6, 2.6, 1.1, "blue", label="KnowledgeBase")
    s.block(3, 19, z, 3.8, 2.6, 0.9, "blue", label="Corpus")
    s.block(3, 29, z, 3.8, 2.6, 0.9, "blue", label="Connection")
    s.cable([(4.9, 11.6), (4.9, 19)], z, color="blue", width=2, label_t=0.35, label="corpusRefs")
    s.cable([(4.9, 21.6), (4.9, 29)], z, color="blue", width=2, label_t=0.35, label="connectionRef")
    s.cable([(7.2, 10.6), (15.5, 10.6)], z, color="blue", width=2, dash="6 5", label_t=0.45, label="derives a Skill")

    # events
    s.plate(13, 42, 22, 8, color="orange", label="EVENTS")
    s.block(20.5, 44, z, 4.2, 2.6, 1.1, "orange", label="EventTrigger")
    s.block(29.5, 44, z, 4, 2.6, 0.9, "orange", label="EventSource")
    s.cable([(24.7, 45.3), (29.5, 45.3)], z, color="orange", width=2, label_t=0.5, label="sourceRef")
    s.cable([(22.6, 44), (22.6, r2 + 2.1), (19.1, r2 + 2.1)], z, color="orange", width=2.2, label_seg=0,
            label_t=0.3, label="target: Agent · Skill · Tool")

    # identity: one bus from every kind that presents someone's credential
    bx = 61
    s.block(63, 15.6, z, 4.2, 3, 1.3, "purple", label="IdentityProvider", top=True)
    bus = dict(color="purple", width=2, arrow=False)
    s.cable([(19.6, -6), (bx, -6), (bx, 16.9)], z, **bus)
    s.cable([(44, r1), (44, 6), (bx, 6)], z, **bus)
    s.cable([(57.6, r1 + 1.3), (bx, r1 + 1.3)], z, **bus)
    s.cable([(33.1, r2 + 1.6), (36, r2 + 1.6), (36, 38.6)], z, **bus)
    s.cable([(15.5, r2 + 1.6), (11.5, r2 + 1.6)], z, **bus)
    s.cable([(6.8, 30.3), (11.5, 30.3)], z, **bus)
    s.cable([(11.5, r2 + 1.6), (11.5, 38.6), (bx, 38.6), (bx, 16.9)], z, **bus)
    s.cable([(bx, 16.9), (63, 16.9)], z, color="purple", width=2.4)
    s.text(bx, 0, z, "identityProviders", size=13, color="purple", weight=700, rotate=-30)
    return s
