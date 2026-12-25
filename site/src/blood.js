// The page's scrollbar as running blood. It only draws and drags: the page still scrolls by itself, and without this file
// (no script, no WebGL, reduced motion, touch) the browser's own scrollbar in style.css is there instead.
const WIDE = 76, AXIS = WIDE - 13, TOP = 74, FLOOR = 30;
const vertex = `attribute vec2 a;void main(){gl_Position=vec4(a,0,1);}`;
// Everything is one liquid: distances to drops, runs and pool, melted together. The distance gives a thickness, and that
// the light: thin blood lets it through, thick blood swallows all but the deepest red, and the surface mirrors a window.
const fragment = `precision highp float;
uniform vec2 size;uniform float ratio,time,flow,rush,fat,pull,fill,wave,night,reach,stain;uniform vec4 runs[4];uniform vec3 drops[8];
float melt(float a,float b,float k){float h=max(k-abs(a-b),0.)/k;return min(a,b)-h*h*k*.25;}
float hash(float n){return fract(sin(n)*43758.5453);}
float noise(float y){float i=floor(y),f=fract(y);f=f*f*(3.-2.*f);return mix(hash(i),hash(i+1.),f);}
float cloud(vec2 p){vec2 i=floor(p),f=fract(p);f=f*f*(3.-2.*f);float n=i.x+i.y*57.;return mix(mix(hash(n),hash(n+1.),f.x),mix(hash(n+57.),hash(n+58.),f.x),f.y);}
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
void main(){
  vec2 p=vec2(gl_FragCoord.x,size.y*ratio-gl_FragCoord.y)/ratio;
  float d=body(p);vec4 under=vec4(0);
  // On paper it throws a soft shadow, and where it has been it leaves a stain that dries away.
  under.a=(1.-night)*.3*smoothstep(3.5,-3.,body(p-vec2(1.6,2.6)));
  float old=abs(p.x-runs[0].x-path(p.y,0.))-1.8*(.3+cloud(vec2(p.x*.5,p.y*.06))),dry=stain*smoothstep(.8,-.8,old)*step(p.y,reach)*smoothstep(.22,.6,cloud(p*vec2(.35,.09)+4.));
  under=mix(under,vec4(.30,.01,.02,1.),dry*.62);
  float edge=clamp(.5-d*ratio,0.,1.);if(edge<=0.){gl_FragColor=under;return;}
  vec2 g=vec2(body(p+vec2(.6,0))-body(p-vec2(.6,0)),body(p+vec2(0,.6))-body(p-vec2(0,.6)))/1.2;
  float t=clamp(-d/11.,.012,1.),dome=sqrt(t*(2.-t));
  vec2 slope=g*(1.-t)/dome;
  slope+=vec2(cloud(vec2(p.x*.16,(p.y-flow)*.05))-.5,cloud(vec2(p.x*.12+7.,(p.y-flow)*.07))-.5)*(.55+rush*.5)*min(1.,t*2.5);
  vec3 n=normalize(vec3(slope,1.05));
  vec3 c=vec3(.84,.035,.05)*exp(-dome*vec3(.62,2.3,2.0));
  c*=.72+.42*dot(n,normalize(vec3(-.4,-.55,.75)));
  // Light that went in at the window side comes out at the other, as in any drop.
  c+=vec3(.62,.02,.03)*pow(clamp(dot(n.xy,vec2(.55,.83)),0.,1.),2.2)*dome;
  vec3 m=vec3(2.*n.z*n.xy,2.*n.z*n.z-1.);
  float skin=.03+.97*pow(1.-n.z,5.);
  vec2 w=m.xy-vec2(-.50,-.62);w=vec2(w.x*.93-w.y*.36,w.x*.36+w.y*.93);
  float pane=smoothstep(.2,.13,abs(w.x))*smoothstep(.3,.2,abs(w.y));
  float torn=smoothstep(.3,.62,cloud(vec2(p.x*.1,(p.y-flow*.6)*.045)));
  float strip=smoothstep(.12,.0,abs(m.x-.74))*smoothstep(.75,.1,abs(m.y));
  float tall=smoothstep(.13,.03,abs(m.x+.52+.12*m.y))*smoothstep(.55,.15,abs(m.y))*torn;
  c+=vec3(1.,.95,.92)*((pane*(.62+.3*cloud(p*.3))+tall*.5+strip*.15)*smoothstep(.7,2.2,-d)+skin*(.10+.22*smoothstep(.3,-.9,m.y)));
  c=mix(c,c*.55,smoothstep(1.4,.0,-d)*(1.-night)*.5);
  vec4 wet=vec4(clamp(c,0.,1.),1.)*mix(.86,1.,smoothstep(0.,2.5,-d));
  gl_FragColor=mix(under,wet+under*(1.-wet.a),edge);
}`;

/** Draws the scrollbar into the page. Throws if the browser can't. `drip` is called when a drop lands in the pool. */
export function open({ root, isNight, drip }) {
  const canvas = document.createElement("canvas"), grip = document.createElement("div");
  const gl = canvas.getContext("webgl", { premultipliedAlpha: true, antialias: false });
  if (!gl) throw new Error("no WebGL");
  const program = gl.createProgram();
  for (const [kind, text] of [[gl.VERTEX_SHADER, vertex], [gl.FRAGMENT_SHADER, fragment]]) {
    const s = gl.createShader(kind);
    gl.shaderSource(s, text); gl.compileShader(s); gl.attachShader(program, s);
  }
  gl.linkProgram(program);
  if (!gl.getProgramParameter(program, gl.LINK_STATUS)) throw new Error("the shader didn't link");
  gl.useProgram(program);
  gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
  gl.bufferData(gl.ARRAY_BUFFER, new Float32Array([-1, -1, 3, -1, -1, 3]), gl.STATIC_DRAW);
  const corner = gl.getAttribLocation(program, "a");
  gl.enableVertexAttribArray(corner);
  gl.vertexAttribPointer(corner, 2, gl.FLOAT, false, 0, 0);
  const at = new Map(), u = (name) => at.get(name) ?? (at.set(name, gl.getUniformLocation(program, name)), at.get(name));
  canvas.className = "blood"; grip.className = "blood-grip";
  for (const e of [canvas, grip]) e.setAttribute("aria-hidden", "true"); // the page scrolls with the keyboard as ever
  document.body.append(canvas, grip);

  // Each run follows the big drop, slower and less far.
  const runs = [[0, 1, 0, 3.9], [-6, 0.58, 12, 2.9], [5.5, 0.79, 4, 2.3], [-10, 0.27, 18, 2.2]].map(([x, far, plus, r]) => ({ x, far, plus, r, y: 0, v: 0 }));
  const drops = [];
  let high = 0, room = 0, ratio = 1, last = 0, frame = 0, flow = 0, wave = 0, swell = 0, owed = 0, wait = 0, reach = 0, stain = 0, held = null, over = false;
  const spot = () => TOP + (room ? Math.min(1, Math.max(0, scrollY / room)) : 0) * (high - TOP - FLOOR);
  function size() {
    high = innerHeight; room = root.scrollHeight - high; ratio = Math.min(2, devicePixelRatio || 1);
    canvas.hidden = grip.hidden = room < 2;
    const w = Math.round(WIDE * ratio), h = Math.round(high * ratio);
    if (canvas.width !== w || canvas.height !== h) { canvas.width = w; canvas.height = h; gl.viewport(0, 0, w, h); }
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
    gl.uniform2f(u("size"), WIDE, high);
    for (const [name, v] of Object.entries({ ratio, time: time % 1000, flow: flow % 1e4, rush: Math.min(1, Math.abs(lead.v) / 500), reach, stain: reach - lead.y > 3 ? stain : 0, fat: 7.8 + swell * 1.5 + (over || held ? 1.6 : 0), pull: Math.max(pull, swell * 0.3), fill: far, wave, night: isNight() ? 1 : 0 })) gl.uniform1f(u(name), v);
    gl.uniform4fv(u("runs"), runs.flatMap((r) => [AXIS + r.x, r.y, r.r, Math.min(1, Math.abs(r.v) / 500)]));
    gl.uniform3fv(u("drops"), Array.from({ length: 8 }, (_, i) => (drops[i] ? [drops[i].x, drops[i].y, drops[i].r] : [0, 0, 0])).flat());
    gl.drawArrays(gl.TRIANGLES, 0, 3);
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
