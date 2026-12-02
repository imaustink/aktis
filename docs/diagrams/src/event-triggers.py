from iso import Scene


def build():
    s = Scene(unit=24)
    s.legend = [("purple", "event sources"), ("gold", "Aktis services"), ("blue", "Temporal engine"),
                ("green", "trigger target"), ("orange", "run-completion events")]
    z = 0.4

    s.plate(0, 0, 8.5, 12, color="purple", label="SOURCES")
    s.block(1.8, 1.5, z, 4.2, 2.8, 1.0, "purple", label="HTTP webhook", sub="GitHub, Slack, …", top=True)
    s.block(1.8, 7.5, z, 4.2, 2.8, 1.0, "purple", label="CronJob tick", sub="schedule", top=True)

    s.plate(12, 0, 22, 24, color="gold", label="INTEGRATION-GATEWAY")
    s.block(16, 1.5, z, 5, 2.8, 0.9, "gold", label="webhook ingress", sub="verify → parse → sender", top=True)
    s.block(16, 7.5, z, 5, 2.8, 0.9, "gold", label="tick ingress", sub="bearer token", top=True)
    s.block(16, 13.5, z, 5, 2.8, 0.9, "orange", label="run ingress", sub="sender re-verified", top=True)
    s.block(26.5, 7.2, z, 4.2, 3.4, 1.3, "gold", label="envelope", sub="one shape, any source")
    s.block(25, 19, z, 5.6, 3, 1.0, "gold", label="reply adapters", sub="ack → poll → result", top=True)

    s.plate(37, 0, 24, 24, color="silver", label="AKTIS")
    s.block(39, 7.2, z, 4.6, 3.4, 1.4, "gold", label="agent-orchestrator", top=True)
    s.plate(46, 2.5, 13.5, 18, h=0.35, z=z, color="blue", label="TEMPORAL ENGINE")
    z2 = z + 0.35
    s.block(48, 7.2, z2, 4.4, 3.4, 1.2, "blue", label="match triggers", sub="EventTriggers · CEL", top=True)
    s.block(55, 7.2, z2, 3.4, 3.4, 0.9, "blue", label="params", top=True)
    s.block(54.9, 16.4, z2, 3.6, 3, 1.1, "green", label="target", sub="skill · agent · tool")

    # in
    s.cable([(6, 2.9), (16, 2.9)], z, color="purple", width=2.2, label_t=0.5, label="POST /webhooks/:source")
    s.cable([(6, 8.9), (16, 8.9)], z, color="purple", width=2.2, label_t=0.5, label="POST /events/:source/tick")
    s.cable([(21, 2.9), (28.6, 2.9), (28.6, 7.2)], z, color="gold", width=2)
    s.cable([(21, 8.9), (26.5, 8.9)], z, color="gold", width=2)
    s.cable([(21, 14.9), (28.6, 14.9), (28.6, 10.6)], z, color="orange", width=2)

    # to the engine
    s.cable([(30.7, 8.9), (39, 8.9)], z, color="gold", width=2.8, glow=True, label_t=0.4,
            label="POST /invoke\n{ event: <envelope> }")
    s.cable([(43.6, 8.9), (48, 8.9)], z2, color="blue", width=2.2)
    s.cable([(52.4, 8.9), (55, 8.9)], z2, color="blue", width=2.2)
    s.cable([(56.7, 10.6), (56.7, 16.4)], z2, color="green", width=2.4, label_t=0.4, label="start run")

    # back
    s.cable([(41.3, 10.6), (41.3, 20.5), (30.6, 20.5)], z, color="gold", width=2.2, label_seg=1, label_t=0.45,
            label="200 ignored\n202 { id, trigger: { sessionId, reply } }")
    s.cable([(25, 20.5), (18.5, 20.5), (18.5, 16.3)], z, color="orange", width=2.2, dash="6 5",
            label_seg=1, label_t=0.5, label="onComplete.emitTo")
    return s
