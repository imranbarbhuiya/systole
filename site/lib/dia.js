// Dia, short for diastole: the rest between two beats. Our own drawing. `data-mood` picks the face.
export const dia = (mood, label) => `<svg class="dia" data-mood="${mood}" viewBox="0 0 170 176" ${label ? `role="img" aria-label="${label}"` : 'aria-hidden="true"'}>
<g class="bd"><path d="M52 58V34h17v18M80 52V30q0-13 13-13h9q13 0 13 13v26M97 17V6M112 21l5-10"/><ellipse cx="64" cy="164" rx="13" ry="7"/><ellipse cx="104" cy="164" rx="13" ry="7"/>
<path d="M82 162C44 148 16 116 18 82c1-25 24-39 44-30 13-11 34-10 42 2 23-9 48 6 46 34-3 36-33 62-68 74Z"/></g>
<path class="sh" d="M31 78c1-10 8-17 17-17"/>
<g class="ck"><ellipse cx="50" cy="107" rx="9" ry="5"/><ellipse cx="117" cy="107" rx="9" ry="5"/></g>
<g class="fc sleep"><path d="M54 92q8 8 16 0M97 92q8 8 16 0M78 108q5 4 10 0"/></g>
<g class="fc awake"><circle cx="62" cy="92" r="6"/><circle cx="105" cy="92" r="6"/><path d="M76 106q7 6 14 0"/><circle class="gl" cx="64" cy="90" r="2"/><circle class="gl" cx="107" cy="90" r="2"/></g>
<g class="fc worry"><path d="M52 80l14-5M115 80l-14-5M76 110q4-5 8 0t8 0"/><circle cx="62" cy="93" r="6"/><circle cx="105" cy="93" r="6"/><circle class="gl" cx="64" cy="91" r="2"/><circle class="gl" cx="107" cy="91" r="2"/></g>
<g class="fc happy"><path d="M54 94q8-10 16 0M97 94q8-10 16 0M75 104q8 11 16 0Z"/></g>
<g class="zz"><text x="136" y="48">z</text><text x="148" y="32">z</text></g></svg>`;
