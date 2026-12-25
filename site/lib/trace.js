// One heartbeat per job. Shared by the build, which draws the still strips, and by the page, which moves them.
// events: [ms, queue, kind, id]. A small bump when a worker takes the job, a spike when it is done, a dip when it fails.
const hump = (x, s) => Math.exp((-x * x) / (2 * s * s));
const peak = (x, w) => Math.max(0, 1 - Math.abs(x) / w);

export function trace(events, t) {
  let y = 0;
  for (const [at, , kind] of events) {
    const d = t - at;
    if (d < -120) break;
    if (d > 420) continue;
    if (kind === "claim") y += 0.13 * hump(d, 26);
    else if (kind === "done") y += 1.02 * peak(d, 20) - 0.13 * peak(d + 30, 14) - 0.3 * peak(d - 30, 17) + 0.2 * hump(d - 150, 38);
    else if (kind === "fail") y += -0.62 * peak(d, 30) + 0.1 * hump(d - 120, 40);
  }
  return y;
}

export const done = (t, id = 0) => [[t - 230, "", "claim", id], [t, "", "done", id]];
export const fails = (t, id = 0) => [[t - 230, "", "claim", id], [t, "", "fail", id]];

/** A path for `events` from t0 to t1 in a box. */
export function path(events, { t0, t1, width, base, height, step = 1 }) {
  let d = "";
  for (let x = 0; x <= width; x += step) {
    const y = base - height * trace(events, t0 + ((t1 - t0) * x) / width);
    d += `${x ? "L" : "M"}${+x.toFixed(1)} ${+y.toFixed(1)}`;
  }
  // Points on a flat line say nothing: keep only its ends.
  return d.replace(/(L[\d.]+ ([\d.]+))(?:L[\d.]+ \2(?=L[\d.]+ \2))+/g, "$1");
}
