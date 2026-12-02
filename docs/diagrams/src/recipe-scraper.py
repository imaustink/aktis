from iso import Scene


def build():
    s = Scene(unit=24)
    s.legend = [("purple", "caller / external model"), ("pink", "SSRF guard"), ("amber", "extractors"),
                ("orange", "untrusted text"), ("green", "validated output"), ("gold", "@aktis/messaging"),
                ("red", "failure exit")]

    s.plate(-6, 5, 8, 11, color="purple", label="CALLER")
    s.block(-3.8, 8.6, 0.4, 3.2, 2.8, 0.9, "purple", label="URL", sub="CLI arg", top=True)

    s.block(8.8, -6.5, 0, 3.4, 2.6, 0.8, "red", label="exit 3", sub="failed: blocked_url", top=True)

    s.plate(5, 0, 54, 20.5, color="amber", label="RECIPE-SCRAPER CONTAINER", sub="one-shot, read-only rootfs, no capabilities")
    z = 0.4
    s.block(8.5, 8.5, z, 3.8, 3, 1.3, "pink", label="url-guard", sub="scheme + resolved IP", top=True)
    s.block(16, 8.5, z, 3.4, 3, 1.0, "silver", label="classify", top=True)
    ex = [("video", "yt-dlp + subtitles / whisper", 1.5), ("image", "vision OCR", 8.5),
          ("web", "Playwright stealth + Readability", 15.5)]
    for name, sub, y in ex:
        s.block(24, y, z, 4.4, 3, 1.1, "amber", label=name, sub=sub, top=True)
    s.cylinder(34.5, 10, z, 1.3, 1.6, "orange", label="raw text", sub="untrusted")
    s.block(39.5, 8.5, z, 4.6, 3, 1.3, "purple", label="llm/format.ts", sub="Structured Outputs → RecipeSchema", top=True)
    s.block(47, 8.5, z, 3.8, 3, 1.0, "green", label="EnvelopeSchema", sub="zod", top=True)
    s.block(53.5, 8.5, z, 3.8, 3, 1.2, "gold", label="messaging sink", sub="stdout · events · file · callback", top=True)

    s.cable([(-0.6, 10), (7.9, 10)], z, color="purple", width=2.2, label_t=0.62, label="argv")
    s.cable([(10.4, 8.5), (10.4, -3.9)], z, color="red", width=2.2, label_t=0.45, label="blocked")
    s.cable([(12.3, 10), (15.4, 10)], z, color="pink", width=2.2, label="allowed")
    s.cable([(19.4, 9.2), (21.6, 9.2), (21.6, 3), (23.4, 3)], z, color="silver", width=2)
    s.cable([(19.4, 10), (23.4, 10)], z, color="silver", width=2)
    s.cable([(19.4, 10.8), (21.6, 10.8), (21.6, 17), (23.4, 17)], z, color="silver", width=2)
    s.cable([(28.4, 3), (34.5, 3), (34.5, 8.2)], z, color="amber", width=2)
    s.cable([(28.4, 10), (32.6, 10)], z, color="amber", width=2)
    s.cable([(28.4, 17), (34.5, 17), (34.5, 11.3)], z, color="amber", width=2)
    s.cable([(35.8, 10), (38.9, 10)], z, color="orange", width=2.2)
    s.cable([(44.1, 10), (46.4, 10)], z, color="purple", width=2.2)
    s.cable([(50.8, 10), (52.9, 10)], z, color="green", width=2.6, glow=True)
    return s
