// Dia, short for diastole: the rest between two beats. Our own drawing. `data-mood` picks the face.
export const dia = (mood, label) => `<svg class="dia" data-mood="${mood}" viewBox="0 0 170 176" ${label ? `role="img" aria-label="${label}"` : 'aria-hidden="true"'}>
<g class="bd"><path d="M52 58V34h17v18M80 52V30q0-13 13-13h9q13 0 13 13v26M97 17V6M112 21l5-10"/><ellipse cx="64" cy="164" rx="13" ry="7"/><ellipse cx="104" cy="164" rx="13" ry="7"/>
<path d="M82 162C44 148 16 116 18 82c1-25 24-39 44-30 13-11 34-10 42 2 23-9 48 6 46 34-3 36-33 62-68 74Z"/></g>
<path class="sh" d="M31 78c1-10 8-17 17-17"/>
<g class="ck"><ellipse cx="50" cy="107" rx="9" ry="5"/><ellipse cx="117" cy="107" rx="9" ry="5"/></g>
<g class="fc sleep"><path d="M54 92q8 8 16 0M97 92q8 8 16 0M78 108q5 4 10 0"/></g>
<g class="fc awake"><circle cx="62" cy="92" r="6"/><circle cx="105" cy="92" r="6"/><path d="M76 106q7 6 14 0"/><circle class="gl" cx="64" cy="90" r="2"/><circle class="gl" cx="107" cy="90" r="2"/></g>
<g class="fc happy"><path d="M54 94q8-10 16 0M97 94q8-10 16 0M75 104q8 11 16 0Z"/></g>
<g class="zz"><text x="136" y="48">z</text><text x="148" y="32">z</text></g></svg>`;

// Dia with a payment nobody can account for: sewn shut, wide awake and watching. `data-mood` is wait, yes or no.
// Teeth stand along a curve, from a to b with the control point c, and point down (or up, with a negative length).
function teeth([ax, ay], [cx, cy], [bx, by], n, length) {
  const at = (t) => [(1 - t) ** 2 * ax + 2 * t * (1 - t) * cx + t * t * bx, (1 - t) ** 2 * ay + 2 * t * (1 - t) * cy + t * t * by];
  let d = "";
  for (let i = 0; i < n; i++) {
    const [x0, y0] = at(i / n), [x1, y1] = at((i + 1) / n), [mx, my] = at((i + 0.5) / n);
    const long = length * (1 - 0.55 * Math.abs((2 * i + 1) / n - 1)) * (i === 1 || i === n - 2 ? 1.5 : 1);
    d += `M${x0.toFixed(1)} ${y0.toFixed(1)}L${mx.toFixed(1)} ${(my + long).toFixed(1)}L${x1.toFixed(1)} ${y1.toFixed(1)}Z`;
  }
  return `<path class="th" d="${d}"/>`;
}

export const dread = (label) => `<svg class="dia dread" data-mood="wait" viewBox="0 0 170 176" role="img" aria-label="${label}">
<g class="mv"><g class="bt">
<g class="bd"><path d="M52 58V34h17v18M80 52V30q0-13 13-13h9q13 0 13 13v26"/><ellipse cx="64" cy="164" rx="13" ry="7"/><ellipse cx="104" cy="164" rx="13" ry="7"/>
<path d="M82 162C44 148 16 116 18 82c1-25 24-39 44-30 13-11 34-10 42 2 23-9 48 6 46 34-3 36-33 62-68 74Z"/></g>
<g class="cut"><ellipse cx="60.5" cy="34" rx="8.5" ry="3.5"/><ellipse cx="97.5" cy="17.5" rx="12" ry="4"/></g>
<path class="vn" d="M21 98q9 0 12 9t10 9M31 107q-1 8 4 13M147 100q-9 2-11 10t-9 10M137 110q3 6 0 12"/>
<path class="scar" d="M86 50q-5 14-1 29M78 55l13 2M77 62l13 1M77 69l13 0M78 76l12-2"/>
<path class="sh" d="M31 78c1-10 8-17 17-17"/><path class="dr" d="M57 40q0 8 3 8t3-8Z"/>
<g class="fc wait"><ellipse class="pit" cx="58" cy="91" rx="16" ry="17"/><ellipse class="pit" cx="109" cy="93" rx="12.5" ry="13.5"/><g class="lid"><circle class="wh" cx="58" cy="92" r="12"/><circle class="wh" cx="109" cy="94" r="9"/><g class="pu"><circle cx="58" cy="92" r="3.4"/><circle cx="109" cy="94" r="2.7"/></g></g><path d="M41 75q13-7 30 1M97 80q12-5 25 2M56 121q14 7 27 1t28-4M63 118l-1 11M73 119l0 11M84 116l1 11M95 113l2 11M105 112l2 11"/></g>
<g class="fc yes"><path class="pit" d="M37 99Q53 65 77 96Q58 86 37 99ZM92 97Q111 68 128 100Q111 88 92 97Z"/><path class="wh" d="M43 91Q55 74 71 89Q57 81 43 91ZM98 90Q111 76 123 92Q111 83 98 90Z"/></g>
<g class="fc no"><path class="pit" d="M36 74L77 92Q75 111 57 110Q38 106 36 74ZM131 74L91 92Q92 111 110 110Q128 106 131 74Z"/><g class="em"><circle cx="60" cy="96" r="7"/><circle cx="107" cy="96" r="7"/></g><g class="pu"><circle cx="60" cy="96" r="3"/><circle cx="107" cy="96" r="3"/></g><path d="M33 66l46 20M134 66L89 86"/></g>
<g class="mo maw"><path class="pit" d="M54 114Q83 98 114 114Q116 146 84 149Q53 146 54 114Z"/><path class="tg-e" d="M66 140q17-14 35 0q-8 7-17 7t-18-7Z"/>${teeth([56, 113], [84, 99], [112, 113], 7, 10)}${teeth([60, 139], [84, 156], [109, 139], 6, -7)}</g>
<g class="mo grin"><path class="pit" d="M44 104Q84 124 124 104Q118 143 84 145Q50 143 44 104Z"/>${teeth([47, 106], [84, 124], [121, 106], 8, 14)}${teeth([55, 131], [84, 156], [113, 131], 7, -11)}</g>
<g class="mo grit"><path class="pit" d="M53 136Q55 116 84 115Q113 116 115 136Q84 126 53 136Z"/>${teeth([56, 121], [84, 109], [112, 121], 8, 9)}${teeth([57, 134], [84, 126], [111, 134], 7, -8)}</g>
</g></g>
<g class="coin"><circle cx="84" cy="126" r="11"/><path d="M84 119v14M88 122q-8-3-8 1t8 4-8 4"/></g></svg>`;

// Dia on the page that failed for good: flat on its back with a tag on its toe. One eye isn't quite dead.
export const corpse = () => `<svg class="dia corpse" viewBox="0 0 236 172" aria-hidden="true"><ellipse class="puddle" cx="116" cy="152" rx="104" ry="13"/>
<g class="jolt"><g transform="translate(26 158) rotate(-86)"><g class="bd"><path d="M52 58V34h17v18M80 52V30q0-13 13-13h9q13 0 13 13v26"/><ellipse cx="64" cy="166" rx="13" ry="8"/><ellipse cx="104" cy="166" rx="13" ry="8"/>
<path d="M82 162C44 148 16 116 18 82c1-25 24-39 44-30 13-11 34-10 42 2 23-9 48 6 46 34-3 36-33 62-68 74Z"/></g>
<g class="cut"><ellipse cx="60.5" cy="34" rx="8.5" ry="3.5"/><ellipse cx="97.5" cy="17.5" rx="12" ry="4"/></g>
<path class="vn" d="M21 98q9 0 12 9t10 9M31 107q-1 8 4 13M147 100q-9 2-11 10t-9 10M137 110q3 6 0 12"/><path class="scar" d="M86 50q-5 14-1 29M78 55l13 2M77 62l13 1M77 69l13 0M78 76l12-2"/>
<path class="ln2" d="M100 84l18 18M118 84l-18 18"/><path class="ln2 shut" d="M45 93q13 6 26 0M49 97l-3 5M58 99v6M67 97l3 5"/>
<g class="peek"><ellipse class="pit" cx="58" cy="93" rx="16" ry="15"/><circle class="wh" cx="58" cy="94" r="11.5"/><g class="pu"><circle cx="58" cy="94" r="3.4"/></g></g>
<path class="tongue" d="M92 122q-2 17 8 17t7-19Z"/><path class="ln2" d="M60 126q12-9 24-4t26-3"/>
<g class="gasp"><path class="pit" d="M58 118Q83 106 110 117Q112 143 84 145Q57 143 58 118Z"/>${teeth([60, 117], [84, 108], [108, 116], 7, 8)}${teeth([63, 137], [84, 151], [105, 137], 6, -6)}</g></g>
<g class="tag"><path d="M196 104q14 2 13 16"/><rect x="190" y="119" width="40" height="22" rx="2"/><text x="210" y="135.5">404</text></g></g></svg>`;
