from iso import Scene

W, D = 4.4, 3.0


def build():
    s = Scene(unit=22)
    s.legend = [("purple", "human"), ("teal", "read-only run"), ("amber", "writing run"),
                ("silver", "routing / held"), ("gold", "integration-gateway")]
    z = 0.4

    def node(x, y, color, label, sub=None, h=1.0, w=W):
        s.block(x, y, z, w, D, h, color, label=label, sub=sub, top=True)

    # who starts a chain
    s.plate(-11, 0, 9, 9, color="purple", label="ENTRY POINT")
    s.block(-8.6, 2.5, z, W, D, 0.6, "purple", label="ai-triage", sub="on an issue", top=True)

    # issue -> PR
    s.plate(1, -9, 39, 23, color="blue", label="ISSUE → PR", label_at="right")
    node(3, 2.5, "silver", "factory-intake")
    node(11.5, 2.5, "teal", "factory-plan", "aktis-plan K")
    node(21, 2.5, "teal", "factory-coordinate", "queued per repo")
    node(33, -3, "amber", "factory-triage", "opens PR (phase 1)")
    node(33, 2.5, "amber", "triage-stacked", "PR on #N's branch")
    node(33, 8.5, "silver", "factory-park", "held until #N closes")

    # PR entry points that skip the issue half
    s.plate(12, 16, 28, 17, color="purple", label="PR ENTRY POINTS")
    for y, lab, sub in [(17, "ai-triage", "on a PR"), (23, "ai-review", "on a PR")]:
        s.block(14, y, z, W, D, 0.6, "purple", label=lab, sub=sub, top=True)
    s.block(14, 29, z, W, D, 0.6, "gold", label="conflict sweep", sub="a factory PR now conflicts", top=True)
    node(25, 17, "amber", "github-pr-triage", "feedback · CI · sync base")
    node(25, 23, "teal", "github-pr-review")
    node(25, 29, "amber", "factory-resync", "merge base in")

    # review loop
    s.plate(42, -10, 40, 39, color="teal", label="REVIEW ⇄ FIX")
    node(45, 9.5, "teal", "factory-review", "read-only", h=1.3, w=6.2)
    s.block(53.5, 10, z, 3, 2.2, 0.6, "silver", label="aktis-verdict")
    node(64, -4, "amber", "factory-fix", "≤ 2 per phase")
    node(64, 9.5, "silver", "factory-checks", "held until checks finish")
    node(76, 9.5, "amber", "factory-phase", "phase k+1, stacked")
    node(64, 24, "purple", "factory-handoff", "PR assigned to the human", h=1.2)

    c = dict(width=2)
    # entry wiring
    s.cable([(-4.2, 4), (2.4, 4)], z, color="purple", **c)
    s.cable([(18.4, 18.5), (24.4, 18.5)], z, color="purple", **c)
    s.cable([(18.4, 24.5), (24.4, 24.5)], z, color="purple", **c)
    s.cable([(18.4, 30.5), (24.4, 30.5)], z, color="gold", **c)
    s.cable([(7.4, 4), (10.9, 4)], z, color="silver", **c)
    s.cable([(15.9, 4), (20.4, 4)], z, color="teal", label_t=0.3, label="other work\nin flight", **c)
    # nothing else in flight: straight to triage
    s.cable([(13.7, 2.5), (13.7, -7), (35.2, -7), (35.2, -4.6)], z, color="teal", dash="6 5",
            label_seg=1, label_t=0.35, label="nothing else in flight", **c)
    # coordinate verdicts
    s.cable([(25.4, 3.2), (29, 3.2), (29, -1.5), (31.6, -1.5)], z, color="teal",
            label_seg=1, label_t=0.6, label="proceed · none · failed", **c)
    s.cable([(25.4, 4), (31.6, 4)], z, color="teal", label_t=0.55, label="stack <N>", **c)
    s.cable([(25.4, 4.8), (29, 4.8), (29, 10), (31.6, 10)], z, color="teal",
            label_seg=1, label_t=0.55, label="wait <N>", **c)
    s.cable([(35.2, 11.5), (35.2, 12.8), (23.2, 12.8), (23.2, 6.1)], z, color="silver",
            label_seg=1, label_t=0.5, label="#N closed", **c)
    # PRs into review
    s.cable([(37.4, -1.5), (46.5, -1.5), (46.5, 7.8)], z, color="amber", width=2.4,
            label_seg=0, label_t=0.5, label="opens PR")
    s.cable([(37.4, 4), (46.5, 4)], z, color="amber", width=2.4, arrow=False)
    s.cable([(29.4, 18.5), (47, 18.5), (47, 13.1)], z, color="amber", width=2.4,
            label_seg=0, label_t=0.5, label="PR ready for review")
    s.cable([(29.4, 30.5), (33, 30.5), (33, 18.5)], z, color="amber", width=2.4, arrow=False)
    # verdicts
    s.cable([(51.2, 11.1), (52.9, 11.1)], z, color="teal", width=2.4, glow=True)
    s.cable([(29.4, 24.5), (54.6, 24.5), (54.6, 12.8)], z, color="teal", width=2.2,
            label_seg=0, label_t=0.4, label="its verdict")
    s.cable([(56.5, 10.4), (58.5, 10.4), (58.5, -2.5), (62.4, -2.5)], z, color="amber",
            label_seg=1, label_t=0.5, label="changes-requested", **c)
    s.cable([(64, -3.2), (50, -3.2), (50, 7.8)], z, color="amber", width=2.2,
            label_seg=0, label_t=0.5, label="pushed commits → review")
    s.cable([(56.5, 11.1), (62.4, 11.1)], z, color="green", label_t=0.5, label="ready", **c)
    s.cable([(56.5, 11.8), (58.5, 11.8), (58.5, 25.5), (62.4, 25.5)], z, color="red",
            label_seg=1, label_t=0.5, label="none · cap · failed", **c)
    # checks outcomes
    s.cable([(66.2, 9.5), (66.2, -0.4)], z, color="red", label_t=0.7, label="failing (≤ 2 fixes)", **c)
    s.cable([(68.4, 11), (75.4, 11)], z, color="green", label_t=0.45, label="passing, k < K", **c)
    s.cable([(79, 9.5), (79, -8), (48, -8), (48, 7.8)], z, color="amber", width=2.2,
            label_seg=1, label_t=0.55, label="next phase → review")
    s.cable([(66.2, 12.5), (66.2, 22.2)], z, color="silver", label_t=0.38,
            label="passing (last phase) · none\npending · unknown · closed\nout of fixes", **c)
    return s
