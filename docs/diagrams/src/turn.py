from iso import Scene

PY = 16.4   # PLAN row starts here (y)
EY = 31.4   # EXECUTE row starts here (y)


def build():
    s = Scene(unit=22)
    s.legend = [("pink", "decision"), ("gold", "orchestrator step"), ("teal", "catalog retrieval"),
                ("amber", "one-shot Job"), ("blue", "in-worker / sidecar"), ("green", "reply"),
                ("red", "fallback")]
    z = 0.4

    # ---- route: who is asking, and what do they need ------------------------
    s.plate(0, 0, 42, 12.6, color="purple", label="ROUTE")
    s.block(1.5, 4.5, z, 3, 2.6, 1.2, "purple", label="Turn arrives")
    s.block(7, 4.5, z, 4.4, 2.6, 1.0, "gold", label="resolve identity", sub="subject + roles · fail closed", top=True)
    s.block(14.5, 4.5, z, 3.4, 2.6, 0.8, "pink", label="active skill?", sub="ADR 0012")
    s.block(14.5, 8.8, z, 3.4, 2.2, 0.7, "gold", label="yes: re-fetch + fit check")
    s.block(21.5, 4.5, z, 3.4, 2.6, 0.8, "pink", label="capability gate")
    s.block(27.5, 4.5, z, 4.4, 2.6, 1.0, "teal", label="retrieve",
            sub="skills · agents · tools, role-filtered\nADR 0008 / 0011 / 0037", top=True)
    s.block(35.5, 2.4, z, 3.6, 2.2, 0.8, "pink", label="select-skill", sub="only skills matched")
    s.block(35.5, 7.6, z, 3.6, 2.2, 0.8, "pink", label="SelectDelegate", sub="agents or tools matched")

    # ---- outcomes that end the turn here ------------------------------------
    s.plate(45, 0, 8, 26, color="silver", label="TURN ENDS", label_at="right")
    s.block(46.5, 0.6, z, 4.4, 2.4, 0.8, "green", label="Reply", sub="no Job launched")
    s.block(46.5, 6.6, z, 4.4, 2.6, 0.8, "red", label="noMatchFallback")
    s.block(46.5, 14, z, 4.4, 2.6, 0.8, "silver", label="delegateToAgent", sub="whole turn to the agent")
    s.block(46.5, 21, z, 4.4, 2.6, 0.8, "silver", label="runSelectedTool", sub="plan + run that one tool")

    # ---- plan --------------------------------------------------------------
    p = PY
    s.plate(0, p, 42, 11.4, color="gold", label="PLAN")
    s.block(34, p + 3.4, z, 4.6, 2.6, 1.0, "gold", label="load-skill-tools", sub="getByIds · RBAC re-checked", top=True)
    s.block(24.6, p + 3.4, z, 4.4, 2.6, 1.0, "pink", label="plan-action", sub="skill markdown = system prompt")
    s.block(25.5, p + 8.2, z, 3, 2, 0.6, "green", label="Reply", sub="respond · no Job")
    s.block(14.5, p + 3.4, z, 3.8, 2.6, 0.8, "pink", label="which kind?")

    # ---- execute -----------------------------------------------------------
    e = EY
    s.plate(0, e, 42, 15.4, color="amber", label="EXECUTE")
    execs = [("amber", "Tool Job", "container · ToolRun CR"), ("amber", "child agent", "loop · steps · AgentRun"),
             ("blue", "executor sidecar", "local Tool · ADR 0014"), ("blue", "knowledge base", "in-worker · ADR 0039"),
             ("blue", "mcp-broker", "MCP tool · ADR 0045"), ("purple", "caller tool", "turn ends · ADR 0035")]
    for i, (c, n, sub) in enumerate(execs):
        x = 1 + i * 6.8
        s.block(x, e + 3.4, z, 4.4, 2.4, 0.9, c, label=n, sub=sub)
        s.cable([(16.4, e + 1.4), (x + 2.2, e + 1.4), (x + 2.2, e + 3.4)], z, color="pink", width=1.8)
    s.block(2.4, e + 10.6, z, 7.2, 2.4, 0.9, "gold", label="await result", sub="HMAC callback → signal", top=True)
    s.block(16, e + 10.6, z, 6, 2.4, 0.9, "gold", label="fold into state", top=True)

    # ---- route edges -------------------------------------------------------
    s.cable([(4.5, 5.8), (7, 5.8)], z, color="purple", width=2)
    s.cable([(11.4, 5.8), (14.5, 5.8)], z, color="gold", width=2)
    s.cable([(16.2, 7.1), (16.2, 8.8)], z, color="pink", width=2)
    s.cable([(17.9, 5.8), (21.5, 5.8)], z, color="pink", width=2, label="no")
    s.cable([(17.9, 9.9), (23.2, 9.9), (23.2, 7.1)], z, color="gold", width=2, label="miss", label_t=0.5)
    s.cable([(16.2, 11), (16.2, 14.4), (35.8, 14.4), (35.8, p + 3.4)], z, color="gold", width=2.2,
            label="fits", label_seg=1, label_t=0.15)
    s.cable([(23.2, 4.5), (23.2, 1.4), (46.5, 1.4)], z, color="green", width=2, label="conversational",
            label_seg=1, label_t=0.8)
    s.cable([(24.9, 5.8), (27.5, 5.8)], z, color="pink", width=2)
    s.cable([(31.9, 4.9), (33.7, 4.9), (33.7, 3.5), (35.5, 3.5)], z, color="teal", width=2)
    s.cable([(31.9, 6.6), (33.7, 6.6), (33.7, 8.7), (35.5, 8.7)], z, color="teal", width=2)
    s.cable([(29.7, 7.1), (29.7, 11.6), (44.6, 11.6), (44.6, 8.6), (46.5, 8.6)], z, color="red", width=2,
            label="nothing matched", label_seg=1, label_t=0.2)
    s.cable([(39.1, 3.1), (41.6, 3.1), (41.6, 7.2), (46.5, 7.2)], z, color="red", width=2, label="none",
            label_seg=2, label_t=0.5)
    s.cable([(39.1, 8.0), (46.5, 8.0)], z, color="red", width=2)
    s.cable([(39.1, 4.0), (40.4, 4.0), (40.4, p + 4.7), (38.6, p + 4.7)], z, color="pink", width=2)
    s.cable([(37.3, 9.8), (37.3, p + 3.4)], z, color="pink", width=2, label="skill", label_t=0.75)
    s.cable([(39.1, 9.2), (43, 9.2), (43, 15.3), (46.5, 15.3)], z, color="pink", width=2, label="agent",
            label_seg=1, label_t=0.5)
    s.cable([(38.7, 9.8), (38.7, 12.6), (44, 12.6), (44, 22.3), (46.5, 22.3)], z, color="pink", width=2,
            label="tool", label_seg=2, label_t=0.5)

    # ---- plan edges --------------------------------------------------------
    s.cable([(34, p + 4.7), (29, p + 4.7)], z, color="gold", width=2.2)
    s.cable([(27, p + 6), (27, p + 8.2)], z, color="green", width=2)
    s.cable([(24.6, p + 4.7), (18.3, p + 4.7)], z, color="pink", width=2.2, label="call a tool", label_t=0.62)
    s.cable([(16.4, p + 6), (16.4, e + 1.4)], z, color="pink", width=1.8, arrow=False)

    # ---- execute edges -----------------------------------------------------
    s.cable([(3.2, e + 5.8), (3.2, e + 10.6)], z, color="amber", width=2)
    s.cable([(9, e + 5.8), (9, e + 10.6)], z, color="amber", width=2)
    s.cable([(9.6, e + 11.8), (16, e + 11.8)], z, color="gold", width=2)
    s.cable([(17.4, e + 5.8), (17.4, e + 10.6)], z, color="blue", width=2)
    s.cable([(21.4, e + 5.8), (21.4, e + 10.6)], z, color="blue", width=2)
    s.cable([(29, e + 5.8), (29, e + 11.8), (22, e + 11.8)], z, color="blue", width=2)
    s.cable([(19, e + 13), (19, e + 14.6), (40.6, e + 14.6), (40.6, p + 8.6), (30.4, p + 8.6),
             (30.4, p + 5.4), (29, p + 5.4)], z, color="gold", width=2.4, glow=True,
            label="up to 8 plan steps", label_seg=3, label_t=0.5)
    return s
