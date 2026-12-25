// The kill button bleeds while the server is down. Everything here is a function of one number, `spilt`, from 0 to 1.
// When the server is back that number runs backwards, so the blood goes home the way it came: nothing is lost.
import { liquid } from "./liquid.js";

const SPOTS = 14, RUNS = 5;
const shape = `uniform float top;uniform vec4 spots[${SPOTS}];uniform vec4 runs[${RUNS}];
float body(vec2 p){
  float d=1e3;vec2 k=p;k.x+=(cloud(p*.11)-.5)*1.8;
  // A splash: a spiky blot that runs down the paper. In the air (w below zero) it is a drop.
  for(int i=0;i<${SPOTS};i++){vec4 o=spots[i];if(o.z<=0.)continue;
    vec2 e=k-o.xy;float far=length(e),s=float(i)*7.3;
    if(o.w<0.){d=melt(d,far-o.z*.55,5.);continue;}
    if(far<o.z*3.2+4.){float a=atan(e.y,e.x),spike=noise(a*3.2+s)*noise(a*6.+s*2.);d=melt(d,far-o.z*(.55+1.5*spike*spike+.25*noise(a*2.+s)),4.);
      for(int j=0;j<3;j++){float h=float(j)+s;vec2 b=vec2(cos(h*2.4),sin(h*2.4)*.8)*o.z*(1.7+hash(h));d=min(d,length(e-b)-o.z*(.1+.16*hash(h+4.)));}}
    if(o.w>1.){float down=e.y,w=o.z*(.13+.12*noise(p.y*.05+s)),x=(noise(p.y*.03+s)-.5)*5.*smoothstep(0.,30.,down);
      d=melt(d,length(vec2(e.x-x,down-clamp(down,0.,o.w)))-w,6.);
      vec2 q=vec2(e.x-(noise((o.y+o.w)*.03+s)-.5)*5.*smoothstep(0.,30.,o.w),down-o.w);q.y/=q.y<0.?1.8:1.;d=melt(d,length(q)-o.z*.27-.6,6.);}
  }
  // The wound itself runs over the button's edge.
  for(int i=0;i<${RUNS};i++){vec4 r=runs[i];if(r.z<=0.)continue;float s=float(i)*13.,down=p.y-top;
    float x=r.x+(noise(p.y*.02+s)-.5)*8.*smoothstep(0.,40.,down),w=r.z*(.5+.5*noise(p.y*.035+s)+.5*exp(-max(r.y-p.y,0.)*.05));
    d=melt(d,length(vec2(k.x-x,p.y-clamp(p.y,top,max(top,r.y))))-w,8.);
    vec2 q=vec2(k.x-r.x-(noise(r.y*.02+s)-.5)*8.*smoothstep(0.,40.,r.y-top),p.y-r.y);q.y/=q.y<0.?1.9:1.;d=melt(d,length(q)-r.z*1.55,8.);}
  return d;
}
float dried(vec2 p){return 0.;}`;

// Where each splash lands, from the crack: right, up the strip (0 is its lower edge, 1 its upper), size, how far it runs, when.
const splashes = [[-46, 0.32, 9, 40, 0], [-12, 0.62, 13, 96, 0.02], [28, 0.2, 7, 20, 0.05], [52, 0.86, 10, 130, 0.03], [74, 0.44, 16, 74, 0], [112, 0.7, 8, 88, 0.07], [138, 0.28, 11, 38, 0.04], [172, 0.54, 6, 60, 0.1],
  [204, 0.8, 9, 70, 0.08], [246, 0.38, 7, 34, 0.12], [296, 0.62, 5, 30, 0.14], [350, 0.3, 5, 14, 0.17]];
const streams = [[-0.32, 74, 2.7, 0.12], [-0.12, 118, 4, 0.02], [0.03, 52, 3, 0.08], [0.17, 146, 4.6, 0], [0.33, 62, 2.4, 0.18]];
const part = (s, from, long) => Math.min(1, Math.max(0, (s - from) / long)), slow = (u) => 1 - (1 - u) ** 2.4;

/** Throws if the browser can't draw it. `isDown` says whether the server is dead right now. */
export function open({ button, strip, isDown, isNight }) {
  const canvas = document.createElement("canvas"), wet = liquid(canvas, shape);
  canvas.className = "spill"; canvas.setAttribute("aria-hidden", "true");
  document.body.append(canvas);
  button.insertAdjacentHTML("beforeend", '<svg class="crack" viewBox="0 0 200 40" preserveAspectRatio="none" aria-hidden="true"><path pathLength="1" d="M118 0l-9 11 13 6-16 9 7 14M109 11L78 7 63 15 38 10M122 17l24-5 13 8 29-6M106 26l-25 4-9 10M106 26l33 5 12 9"/></svg>');
  let spilt = 0, last = 0, frame = 0, box = null, waiting = 0;
  function place() {
    const b = button.getBoundingClientRect(), s = strip.getBoundingClientRect(), page = document.documentElement.clientWidth;
    const left = Math.max(0, b.left - 40), top = s.top + 1, wide = Math.min(page - left, 640), high = b.bottom + 190 - top;
    box = { x: b.left + b.width * 0.57 - left, y: b.top + b.height * 0.55 - top, low: b.bottom - top, half: b.width, strip: s.height };
    Object.assign(canvas.style, { left: `${left + scrollX}px`, top: `${top + scrollY}px`, width: `${wide}px`, height: `${high}px` });
    wet.size(wide, high, 1.5);
  }
  function step(now) {
    const dt = Math.min(0.12, (now - last) / 1000), dead = isDown();
    last = now;
    if (dead) waiting = 0; else waiting -= dt;
    // It gushes, then slows. Going home it does the reverse.
    spilt = dead ? Math.min(1, spilt + dt / 1.75) : Math.max(0, spilt - dt / 0.95);
    button.classList.toggle("hurt", spilt > 0.012);
    draw(now / 1000);
    if (dead && spilt === 1) frame = 0; // nothing moves until heal()
    else if (spilt > 0 || waiting > 0) frame = requestAnimationFrame(step);
    else { frame = 0; canvas.hidden = true; }
  }
  const go = () => { if (!frame && !canvas.hidden) { last = performance.now(); frame = requestAnimationFrame(step); } };
  function draw(time) {
    const spots = splashes.flatMap(([right, up, r, far, at]) => {
      const fly = part(spilt, at, 0.17 + up * 0.06), x = box.x + right, y = box.strip * (1 - up);
      if (!fly) return [0, 0, 0, 0];
      if (fly < 1) return [box.x + right * fly, box.y + (y - box.y) * fly - 200 * fly * (1 - fly), r * (0.5 + fly * 0.4), -1];
      const run = part(spilt, at + 0.26 + up * 0.06, 0.62);
      return [x, y, r * (0.75 + 0.25 * part(spilt, at + 0.17 + up * 0.06, 0.05)), Math.min(far, box.strip - y - 12) * slow(run)];
    });
    // Two drops let go of the longest streams and fall out of sight.
    for (const [i, from] of [[1, 0.5], [3, 0.62]]) {
      const [side, far, r, at] = streams[i], t = Math.max(0, spilt - from) * 1.75, y = box.low + far * slow(part(from, at, 0.95)) + 520 * t * t;
      spots.push(...(t && y < box.low + 200 ? [box.x + side * box.half, y, r * 1.5, -1] : [0, 0, 0, 0]));
    }
    const runs = streams.flatMap(([side, far, r, at]) => { const u = part(spilt, at, 0.95); return u ? [box.x + side * box.half, box.low - 7 + (far + 7) * slow(u), r * Math.min(1, u * 6), 0] : [0, 0, 0, 0]; });
    wet.draw({ time: time % 1000, flow: spilt * 120, rush: 0.6 * (1 - spilt), night: isNight() ? 1 : 0, top: box.low - 7 }, { spots: [4, spots], runs: [4, runs] });
  }
  addEventListener("resize", () => { if (canvas.hidden) return; place(); draw(performance.now() / 1000); });
  canvas.addEventListener("webglcontextlost", () => { cancelAnimationFrame(frame); canvas.remove(); button.classList.remove("hurt"); });
  return {
    /** The server is about to die. */
    hit() {
      canvas.hidden = false; waiting = 1.5;
      place();
      go();
    },
    /** The server is back. */
    heal: go,
    clear() { cancelAnimationFrame(frame); frame = spilt = waiting = 0; canvas.hidden = true; button.classList.remove("hurt"); },
  };
}
