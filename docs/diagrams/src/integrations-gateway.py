from iso import Scene


def build():
    s = Scene(unit=24)
    s.legend = [("purple", "external callers"), ("gold", "Aktis services"), ("green", "run CRs"),
                ("red", "session state")]
    z = 0.4

    # where events come from, and where replies go back to
    s.plate(0, -1, 8.5, 26, color="purple", label="CALLERS")
    sources = [("Email", "SES/SNS · IMAP idle"), ("Slack", "events · slash commands"),
               ("CI / job webhook", "GitHub Actions · Argo"), ("FAAS call", "POST /fn/:id")]
    rows = []
    for i, (name, sub) in enumerate(sources):
        y = 1 + i * 6
        s.block(1.8, y, z, 4.2, 2.8, 0.9, "purple", label=name, sub=sub, top=True)
        rows.append(y)

    s.plate(11.5, 5, 25.5, 20.5, color="gold", label="INTEGRATION-GATEWAY")
    s.block(13.5, 8, z, 4, 3, 1.1, "gold", label="Verify", sub="signature / auth", top=True)
    s.block(20.5, 8, z, 4, 3, 1.1, "gold", label="Normalize", sub="→ InboundEvent", top=True)
    s.block(27.5, 8, z, 4.6, 3.4, 1.3, "gold", label="Router", sub="identity · session id", top=True)
    s.block(20.5, 18.6, z, 5.4, 3, 1.1, "gold", label="Reply", sub="format + deliver, per adapter", top=True)

    s.plate(40, -10, 14, 35, color="silver", label="AKTIS")
    s.block(42.5, 1.6, z, 5.2, 3.2, 1.4, "gold", label="agent-orchestrator", sub="/invoke · /v1/chat/completions", top=True)
    s.block(43, 9.6, z, 3.6, 2.6, 0.8, "green", label="ToolRun")
    s.block(43, 15.6, z, 3.6, 2.6, 0.8, "green", label="AgentRun")
    s.cylinder(45.1, -6.2, z, 1.3, 1.4, "red", label="Conversation", sub="Temporal workflow")

    # in: every adapter into the same pipeline
    for y in rows:
        s.cable([(6, y + 0.8), (10.5, y + 0.8)], z, color="purple", width=2, arrow=False)
    s.cable([(10.5, rows[0] + 0.8), (10.5, 9.5), (13.5, 9.5)], z, color="purple", width=2.2)
    s.cable([(10.5, rows[-1] + 0.8), (10.5, 9.5)], z, color="purple", width=2.2, arrow=False)
    s.cable([(17.5, 9.5), (20.5, 9.5)], z, color="gold", width=2.2)
    s.cable([(24.5, 9.5), (27.5, 9.5)], z, color="gold", width=2.2)

    # route
    s.cable([(30.2, 8), (30.2, 3.2), (42.5, 3.2)], z, color="gold", width=2.6, glow=True, label_seg=1,
            label_t=0.45, label="conversational")
    s.cable([(32.1, 10.9), (43, 10.9)], z, color="green", width=2.2, label_t=0.5, label="one-off, tool id known")
    s.cable([(30.2, 11.4), (30.2, 16.9), (43, 16.9)], z, color="green", width=2.2, label_seg=1, label_t=0.55,
            label="one-off, agent id known")
    s.cable([(45.1, 1.6), (45.1, -4.8)], z, color="red", width=1.8, dash="6 5", label_t=0.72, label="session_id")

    # results back
    res = dict(color="amber", width=2, arrow=False)
    s.cable([(47.7, 3.2), (51.4, 3.2)], z, **res)
    s.cable([(46.6, 10.9), (51.4, 10.9)], z, **res)
    s.cable([(46.6, 16.9), (51.4, 16.9)], z, **res)
    s.cable([(51.4, 3.2), (51.4, 23.4), (23.2, 23.4), (23.2, 21.6)], z, color="amber", width=2.4,
            label_seg=0, label_t=0.62, label="result · callback result")

    # out: reply delivered through the adapter it came in on
    s.cable([(20.5, 20.1), (8.6, 20.1)], z, color="gold", width=2.2, arrow=False)
    s.cable([(8.6, rows[0] + 2), (8.6, rows[-1] + 2)], z, color="gold", width=2.2, arrow=False)
    for y in rows:
        s.cable([(8.6, y + 2), (6, y + 2)], z, color="gold", width=2)
    s.text(8.6, 12.5, z, "reply", size=13, color="gold", weight=700, rotate=-30, dy=-6)
    return s
