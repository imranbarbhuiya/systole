// All sounds are made here, in the browser. Nothing plays until the visitor sets it off or turns sound on.
export function open() {
  const ac = new AudioContext(), out = ac.createDynamicsCompressor(), main = ac.createGain();
  main.gain.value = 0.5;
  main.connect(out).connect(ac.destination);
  // A browser may keep it silent until the first click or key on this page.
  const wake = () => { if (ac.state !== "running" && ac.state !== "closed") ac.resume().catch(() => {}); };
  const ready = new Promise((go) => { const look = () => ac.state === "running" && go(); ac.addEventListener("statechange", look); look(); });
  wake();
  const note = (type, freq, at, length, gain, to = freq) => {
    const o = ac.createOscillator(), g = ac.createGain();
    o.type = type;
    o.frequency.setValueAtTime(freq, at);
    if (to !== freq) o.frequency.exponentialRampToValueAtTime(to, at + length);
    g.gain.setValueAtTime(0.0001, at);
    g.gain.exponentialRampToValueAtTime(gain, at + 0.006);
    g.gain.exponentialRampToValueAtTime(0.0001, at + length);
    o.connect(g).connect(main);
    o.start(at);
    o.stop(at + length + 0.02);
  };
  const noise = ac.createBuffer(1, ac.sampleRate / 4, ac.sampleRate), data = noise.getChannelData(0);
  for (let i = 0; i < data.length; i++) data[i] = Math.random() * 2 - 1;
  const hiss = (at, length, gain, freq) => {
    const s = ac.createBufferSource(), f = ac.createBiquadFilter(), g = ac.createGain();
    s.buffer = noise; f.type = "highpass"; f.frequency.value = freq;
    g.gain.setValueAtTime(gain, at); g.gain.exponentialRampToValueAtTime(0.0001, at + length);
    s.connect(f).connect(g).connect(main);
    s.start(at); s.stop(at + length);
  };
  let line = null;
  // D minor, one chord a bar. The bass and the tune follow it.
  const chords = [[146.8, 174.6, 220], [116.5, 146.8, 174.6], [130.8, 164.8, 196], [110, 138.6, 164.8]];
  return {
    wake, ready,
    beep() { note("sine", 784, ac.currentTime, 0.07, 0.12); },
    flat(on) {
      if (on === !!line) return;
      if (!on) { const l = line; line = null; l.g.gain.setTargetAtTime(0, ac.currentTime, 0.02); l.o.stop(ac.currentTime + 0.2); return; }
      const o = ac.createOscillator(), g = ac.createGain();
      o.frequency.value = 784; g.gain.value = 0; g.gain.setTargetAtTime(0.07, ac.currentTime, 0.02);
      o.connect(g).connect(main); o.start();
      line = { o, g };
    },
    drip() { note("sine", 520, ac.currentTime + 0.01, 0.09, 0.05, 1300); },
    /** lub-dub */
    heart(gain = 0.9) { const t = ac.currentTime + 0.01; note("sine", 120, t, 0.16, gain, 42); note("sine", 96, t + 0.17, 0.13, gain * 0.6, 40); },
    /** One beat of the race: a beat is `length` seconds, and more of the band joins as `level` rises. */
    beat(n, length, level) {
      const t = ac.currentTime + 0.02, chord = chords[Math.floor(n / 4) % 4];
      note("sine", 130, t, 0.18, 0.9, 42);
      note("sine", 100, t + length * 0.27, 0.12, 0.45, 40);
      if (level > 0.15) for (const k of [0.5, ...(level > 0.6 ? [0.25, 0.75] : [])]) hiss(t + length * k, 0.05, 0.1 + 0.1 * level, 7000);
      if (level > 0.3) for (const k of [0, 0.5]) note("sawtooth", chord[0] / 2, t + length * k, length * 0.4, 0.1 + 0.05 * level);
      if (level > 0.45 && n % 2) hiss(t, 0.16, 0.32, 1800);
      if (level > 0.55) for (let k = 0; k < 4; k++) note("square", chord[(n + k) % 3] * (k === 3 ? 4 : 2), t + (length * k) / 4, length * 0.2, 0.035 + 0.03 * level);
    },
    stop() { this.flat(false); setTimeout(() => ac.close(), 250); },
  };
}
