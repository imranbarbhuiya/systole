// The small strips: each feature as a rhythm. Drawn at build time, so they need no JavaScript.
import { done, fails, path } from "./trace.js";

const W = 420, H = 96, BASE = 60, T = 2600;
const at = (t) => (t / T) * W;
const chars = 7.35;

function strip(events, label, { tags = [], tracks, extra = "" } = {}) {
  const lines = (tracks ?? [{ events, base: BASE, height: 46 }])
    .map((l) => `<path class="ln${l.soft ? " soft" : ""}" d="${path(l.events, { t0: 0, t1: T, width: W, base: l.base, height: l.height, step: 1.5 })}"/>`)
    .join("");
  const marks = tags
    .map(([t, text, red, y = BASE]) => {
      const w = text.length * chars + 10;
      return `<g class="tg${red ? " red" : ""}" transform="translate(${(at(t) - w / 2).toFixed(1)} ${y - 10})"><rect width="${w.toFixed(1)}" height="20"/><text x="5" y="14">${text}</text></g>`;
    })
    .join("");
  return `<svg class="rhythm" viewBox="0 0 ${W} ${H}" role="img" aria-label="${label}"><rect class="gr1" width="${W}" height="${H}"/><rect class="gr2" width="${W}" height="${H}"/>${lines}${extra}${marks}</svg>`;
}
const beats = (...t) => t.flatMap((x) => done(x));

export const strips = {
  queue: strip(beats(300, 760, 1220, 1680, 2140), "Five steady beats: one job after another."),
  retry: strip([...done(300), ...fails(760), ...fails(1320), ...done(2280)], "Two dips with a growing pause after each, then a full beat.", { tags: [[1000, "1 s"], [1780, "2 s"]] }),
  sleep: strip(beats(300, 760, 2280), "Two beats, a pause of three days, and the next beat.", { tags: [[1520, "3 days"]] }),
  hold: strip([...done(300), [620, "", "claim", 0], ...done(2280)], "The line stops in the middle of a job until a person answers a question.", { tags: [[1420, "did it go through?", 1]] }),
  limits: strip(null, "Two customers share a queue. The busy one doesn't crowd out the other.", {
    tracks: [{ events: beats(280, 640, 1000, 1360, 1720, 2080, 2440), base: 40, height: 24 }, { events: beats(560, 1440, 2320), base: 82, height: 24 }],
  }),
  schedule: strip(beats(300, 1160, 2020), "Beats at exactly equal distances.", { tags: [[720, "24 h"], [1580, "24 h"]] }),
  after: strip(null, "Three jobs run, and a fourth follows when all of them are done.", {
    tracks: [
      { events: beats(320), base: 28, height: 18 },
      { events: beats(620), base: 54, height: 18 },
      { events: [...done(960), ...done(1900)], base: 82, height: 24 },
    ],
    extra: `<path class="then" d="M${at(420)} 28H${at(1290)}V82M${at(720)} 54H${at(1290)}"/>`,
  }),
  push: strip(beats(420, 1240, 2060), "Beats that each send a request out.", { tags: [[830, "POST"], [1650, "POST"]] }),
  crash: strip(beats(300, 760, 2060, 2460), "Two beats, a flat line where the server was killed, and the beats go on.", { tags: [[1330, "kill -9", 1]] }),
};
