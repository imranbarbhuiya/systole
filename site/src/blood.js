import { liquid } from "./liquid.js";

// The page's scrollbar as running blood. It only draws and drags: the page still scrolls by itself, and without this file
// (no script, no WebGL, reduced motion, touch) the browser's own scrollbar in style.css is there instead.
const WIDE = 76, AXIS = WIDE - 13, TOP = 74, FLOOR = 30;
// Runs, the big drop, falling drops, beads that a run leaves on the wall, and the pool, all melted together.
const shape = `uniform float fat,pull,fill,wave,reach,stain;uniform vec4 runs[4];uniform vec3 drops[8];
float path(float y,float s){return (noise(y*.011+s)-.5)*9.+(noise(y*.037+s*2.)-.5)*3.;}
float body(vec2 p){
  p.x+=(cloud(p*.11)-.5)*1.6;
  float d=length((p-vec2(${AXIS}.,-8.))/vec2(25.,14.+4.*noise(p.x*.2)))*14.-14.;
  for(int i=0;i<4;i++){vec4 r=runs[i];float s=float(i)*17.,left=r.y-p.y;
    float x=r.x+path(p.y,s)*smoothstep(0.,70.,left);
    float w=r.z*(.34+.62*noise(p.y*.024+s-flow*.006)+.5*exp(-max(left,0.)*.045)+.35*exp(-p.y*.03));
    d=melt(d,length(vec2(p.x-x,max(-left,0.)))-w,i==0?9.:13.);
    vec2 q=p-vec2(r.x,r.y);q.y/=1.+r.w*(q.y<0.?1.6:.35);q.y/=q.y<0.?1.5:1.;d=melt(d,length(q)-r.z*1.4,9.);}
  vec2 q=p-vec2(runs[0].x,runs[0].y+2.);q.y/=q.y<0.?1.75+pull*1.8:1.+pull*.25;d=melt(d,length(q)-fat*(1.-pull*.16),13.);
  for(int i=0;i<8;i++){vec3 o=drops[i];if(o.z>0.){vec2 e=p-o.xy;e.y/=e.y<0.?1.7:1.;d=melt(d,length(e)-o.z,6.);}}
  // Beads that a run leaves on the wall as it passes.
  float cell=floor(p.y/31.),c=hash(cell+3.),at=(cell+.3+.4*hash(cell+8.))*31.;
  if(c>.35&&at<reach-26.){vec2 e=p-vec2(${AXIS}.-19.+hash(cell+5.)*29.,at);float r=.7+c*c*1.9;e.y/=e.y<0.?1.25:1.;d=melt(d,length(e)-r*smoothstep(0.,40.,reach-26.-at),3.5);}
  float up=wave*sin(p.x*.34-time*9.)*exp(-abs(p.x-${AXIS}.)*.03);
  vec2 pool=vec2(20.+fill*22.,4.5+fill*13.);
  return melt(d,(length((p-vec2(${AXIS}.,size.y+1.+up))/pool)-1.)*pool.y,11.);
}
// Where it has been it leaves a stain that dries away.
float dried(vec2 p){
  float old=abs(p.x-runs[0].x-path(p.y,0.))-1.8*(.3+cloud(vec2(p.x*.5,p.y*.06)));
  return stain*smoothstep(.8,-.8,old)*step(p.y,reach)*smoothstep(.22,.6,cloud(p*vec2(.35,.09)+4.));
}`;

/** Draws the scrollbar into the page. Throws if the browser can't. `drip` is called when a drop lands in the pool. */
export function open({ root, isNight, drip }) {
  const canvas = document.createElement("canvas"), grip = document.createElement("div");
  const wet = liquid(canvas, shape);
  canvas.className = "blood"; grip.className = "blood-grip";
  for (const e of [canvas, grip]) e.setAttribute("aria-hidden", "true"); // the page scrolls with the keyboard as ever
  document.body.append(canvas, grip);

  // Each run follows the big drop, slower and less far.
  const runs = [[0, 1, 0, 3.9], [-6, 0.58, 12, 2.9], [5.5, 0.79, 4, 2.3], [-10, 0.27, 18, 2.2]].map(([x, far, plus, r]) => ({ x, far, plus, r, y: 0, v: 0 }));
  const drops = [];
  let high = 0, room = 0, last = 0, frame = 0, flow = 0, wave = 0, swell = 0, owed = 0, wait = 0, reach = 0, stain = 0, held = null, over = false;
  const spot = () => TOP + (room ? Math.min(1, Math.max(0, scrollY / room)) : 0) * (high - TOP - FLOOR);
  function size() {
    high = innerHeight; room = root.scrollHeight - high;
    canvas.hidden = grip.hidden = room < 2;
    wet.size(WIDE, high);
    go();
  }
  function step(now) {
    const dt = Math.min(0.04, Math.max(0.001, (now - last) / 1000)), goal = spot(), before = runs[0].y;
    last = now;
    for (const [i, r] of runs.entries()) {
      const to = i ? Math.min(r.plus + goal * r.far, high - FLOOR) : goal, k = i ? 34 - i * 6 : held ? 2600 : 900, c = i ? 7.5 : held ? 95 : 48;
      for (let n = 0; n < 4; n++) { r.v += ((to - r.y) * k - r.v * c) * (dt / 4); r.y += r.v * (dt / 4); }
    }
    const lead = runs[0], moved = lead.y - before;
    flow += moved;
    if (Math.abs(moved) > 0.4) owed = 3; // a few drips after each scroll, then it rests
    wait -= dt;
    if (owed && wait < 0.5 && Math.abs(lead.v) < 60 && lead.y < high - FLOOR - 24) swell = Math.min(1, swell + dt * 2.2); else if (Math.abs(lead.v) >= 60) swell = 0;
    if (swell === 1 && drops.length < 5 && !drops.some((o) => o.side)) { drops.push({ x: AXIS + lead.x, y: lead.y + 11, v: 20, r: 3.6 }); swell = 0; owed--; wait = 1.1 + Math.random() * 0.9; }
    if (lead.y >= reach - 3) { reach = Math.max(reach, lead.y); stain = 1; } else if ((stain -= dt / 5) <= 0) { reach = lead.y; stain = 0; }
    for (const o of drops) { o.v += 1500 * dt; o.y += o.v * dt; o.x += (o.side ?? 0) * dt; }
    for (let i = drops.length; i--;) if (drops[i].v > 0 && drops[i].y > high - 6) {
      const [o] = drops.splice(i, 1);
      if (o.side) continue;
      wave = 3; drip?.();
      for (const side of [-46, -17, 21]) drops.push({ x: o.x + side / 12, y: high - 9, v: -150 - Math.random() * 110, r: 0.9 + Math.random() * 0.6, side });
    }
    wave *= Math.exp(-dt * 2.6);
    draw(now / 1000);
    const calm = !owed && !drops.length && !held && wave < 0.05 && (stain === 0 || reach - lead.y <= 3) && runs.every((r) => Math.abs(r.v) < 0.5);
    frame = calm || document.hidden ? 0 : requestAnimationFrame(step);
  }
  function draw(time) {
    const far = room ? Math.min(1, Math.max(0, scrollY / room)) : 0, lead = runs[0], pull = Math.min(1, Math.abs(lead.v) / 1500);
    wet.draw({ time: time % 1000, flow: flow % 1e4, rush: Math.min(1, Math.abs(lead.v) / 500), reach, stain: reach - lead.y > 3 ? stain : 0, fat: 7.8 + swell * 1.5 + (over || held ? 1.6 : 0), pull: Math.max(pull, swell * 0.3), fill: far, wave, night: isNight() ? 1 : 0 }, {
      runs: [4, runs.flatMap((r) => [AXIS + r.x, r.y, r.r, Math.min(1, Math.abs(r.v) / 500)])],
      drops: [3, Array.from({ length: 8 }, (_, i) => (drops[i] ? [drops[i].x, drops[i].y, drops[i].r] : [0, 0, 0])).flat()],
    });
  }
  function go() { if (!frame && !document.hidden && !canvas.hidden) { last = performance.now(); frame = requestAnimationFrame(step); } }

  const to = (y) => scrollTo({ top: ((y - TOP) / (high - TOP - FLOOR)) * room, behavior: "instant" });
  grip.addEventListener("pointerdown", (e) => {
    if (e.button) return;
    e.preventDefault(); // no text gets selected
    const off = e.clientY - spot();
    held = { off: Math.abs(off) < 26 ? off : 0 }; // beside the drop: it comes to the pointer
    grip.setPointerCapture(e.pointerId);
    grip.classList.add("held");
    to(e.clientY - held.off);
    go();
  });
  grip.addEventListener("pointermove", (e) => { if (held) to(e.clientY - held.off); });
  for (const end of ["pointerup", "pointercancel", "lostpointercapture"]) grip.addEventListener(end, () => { held = null; grip.classList.remove("held"); });
  for (const [name, on] of [["pointerenter", true], ["pointerleave", false]]) grip.addEventListener(name, () => { over = on; owed = Math.max(owed, 1); go(); });
  addEventListener("scroll", go, { passive: true });
  addEventListener("resize", size);
  document.addEventListener("visibilitychange", go);
  new ResizeObserver(size).observe(document.body);
  canvas.addEventListener("webglcontextlost", () => { canvas.remove(); grip.remove(); delete root.dataset.bleed; });
  size();
  for (const r of runs) r.y = Math.min(r.plus + spot() * r.far, high - FLOOR) * 0.35; // it runs in when the page opens
  return { redraw: go };
}
