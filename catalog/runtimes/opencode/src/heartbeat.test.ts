import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { startHeartbeat } from "./heartbeat.js";

describe("startHeartbeat", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  it("beats periodically while nothing else is sent, and not after stop", () => {
    const beats: string[] = [];
    const hb = startHeartbeat((m) => beats.push(m), 1_000);
    vi.advanceTimersByTime(3_000);
    expect(beats).toEqual(["still working… (1s)", "still working… (2s)", "still working… (3s)"]);
    hb.stop();
    vi.advanceTimersByTime(5_000);
    expect(beats).toHaveLength(3);
  });

  it("skips a beat when something was sent within the interval", () => {
    const beats: string[] = [];
    const hb = startHeartbeat((m) => beats.push(m), 1_000);
    vi.advanceTimersByTime(500);
    hb.touch();
    vi.advanceTimersByTime(500); // 1s: last send was 0.5s ago
    expect(beats).toEqual([]);
    vi.advanceTimersByTime(1_000); // 2s: 1.5s of silence
    expect(beats).toEqual(["still working… (2s)"]);
    hb.stop();
  });
});
