// Zero-dependency QR Code generator (Byte mode, ECC Level M, Versions 1-6)
// Produces crisp SVG for browser and compact Unicode half-block art for terminal.

const GF_EXP = new Uint8Array(512);
const GF_LOG = new Uint8Array(256);
(() => {
  let x = 1;
  for (let i = 0; i < 255; i++) {
    GF_EXP[i] = x;
    GF_LOG[x] = i;
    x <<= 1;
    if (x & 0x100) x ^= 0x11d;
  }
  for (let i = 255; i < 512; i++) GF_EXP[i] = GF_EXP[i - 255];
})();

function gfMul(a, b) {
  if (a === 0 || b === 0) return 0;
  return GF_EXP[GF_LOG[a] + GF_LOG[b]];
}

function rsGeneratorPoly(ecLen) {
  let poly = [1];
  for (let i = 0; i < ecLen; i++) {
    const next = new Array(poly.length + 1).fill(0);
    const factor = GF_EXP[i];
    for (let j = 0; j < poly.length; j++) {
      next[j] ^= poly[j];
      next[j + 1] ^= gfMul(poly[j], factor);
    }
    poly = next;
  }
  return poly;
}

function rsCompute(data, ecLen) {
  const gen = rsGeneratorPoly(ecLen);
  const res = new Uint8Array(data.length + ecLen);
  res.set(data);
  for (let i = 0; i < data.length; i++) {
    const coef = res[i];
    if (coef !== 0) {
      for (let j = 1; j < gen.length; j++) {
        res[i + j] ^= gfMul(gen[j], coef);
      }
    }
  }
  return res.slice(data.length);
}

// Version specs for ECC Level M (versions 1..6)
// [version, size, dataCodewords, ecPerBlock, numBlocks, alignmentCoords]
const VERSIONS_M = [
  null,
  { v: 1, size: 21, dataBytes: 16, ecPerBlock: 10, blocks: 1, align: [] },
  { v: 2, size: 25, dataBytes: 28, ecPerBlock: 16, blocks: 1, align: [6, 18] },
  { v: 3, size: 29, dataBytes: 44, ecPerBlock: 26, blocks: 1, align: [6, 22] },
  { v: 4, size: 33, dataBytes: 64, ecPerBlock: 18, blocks: 2, align: [6, 26] },
  { v: 5, size: 37, dataBytes: 86, ecPerBlock: 24, blocks: 2, align: [6, 30] },
  { v: 6, size: 41, dataBytes: 108, ecPerBlock: 16, blocks: 4, align: [6, 34] },
];

// Format info strings for ECC Level M (00) + mask 0..7 (pre-masked with 0x5412)
const FORMAT_INFO_M = [
  0x5412, // mask 0
  0x5125, // mask 1
  0x5e7c, // mask 2
  0x5b4b, // mask 3
  0x45f9, // mask 4
  0x40ce, // mask 5
  0x4f97, // mask 6
  0x4aa0, // mask 7
];

function encodeData(text) {
  const bytes = Buffer.from(text, 'utf8');
  // Byte mode needs 4-bit mode + 8-bit length + bytes + 4-bit terminator
  const neededDataBytes = bytes.length + 2;
  let spec = null;
  for (let v = 1; v < VERSIONS_M.length; v++) {
    if (VERSIONS_M[v].dataBytes >= neededDataBytes) {
      spec = VERSIONS_M[v];
      break;
    }
  }
  if (!spec) throw new Error('QR payload too long');

  const bits = [];
  const pushBits = (val, len) => {
    for (let i = len - 1; i >= 0; i--) bits.push((val >> i) & 1);
  };

  pushBits(0b0100, 4); // Byte mode
  pushBits(bytes.length, 8);
  for (const b of bytes) pushBits(b, 8);

  const maxBits = spec.dataBytes * 8;
  const termLen = Math.min(4, maxBits - bits.length);
  pushBits(0, termLen);
  while (bits.length % 8 !== 0) bits.push(0);

  const codewords = [];
  for (let i = 0; i < bits.length; i += 8) {
    let b = 0;
    for (let j = 0; j < 8; j++) b = (b << 1) | bits[i + j];
    codewords.push(b);
  }
  const pads = [0xec, 0x11];
  let p = 0;
  while (codewords.length < spec.dataBytes) {
    codewords.push(pads[p % 2]);
    p++;
  }

  // Split into blocks & interleave
  const blockSize = Math.floor(spec.dataBytes / spec.blocks);
  const dataBlocks = [];
  const ecBlocks = [];
  for (let b = 0; b < spec.blocks; b++) {
    const slice = codewords.slice(b * blockSize, (b + 1) * blockSize);
    dataBlocks.push(slice);
    ecBlocks.push(rsCompute(slice, spec.ecPerBlock));
  }

  const finalBytes = [];
  for (let i = 0; i < blockSize; i++) {
    for (let b = 0; b < spec.blocks; b++) finalBytes.push(dataBlocks[b][i]);
  }
  for (let i = 0; i < spec.ecPerBlock; i++) {
    for (let b = 0; b < spec.blocks; b++) finalBytes.push(ecBlocks[b][i]);
  }

  return { spec, finalBytes };
}

function buildMatrix(text) {
  const { spec, finalBytes } = encodeData(text);
  const n = spec.size;
  const modules = Array.from({ length: n }, () => new Uint8Array(n));
  const isFunc = Array.from({ length: n }, () => new Uint8Array(n));

  const setFunc = (r, c, val) => {
    if (r < 0 || r >= n || c < 0 || c >= n) return;
    modules[r][c] = val ? 1 : 0;
    isFunc[r][c] = 1;
  };

  // Finder patterns + separators
  const drawFinder = (tr, tc) => {
    for (let dr = -1; dr <= 7; dr++) {
      for (let dc = -1; dc <= 7; dc++) {
        const r = tr + dr;
        const c = tc + dc;
        if (r < 0 || r >= n || c < 0 || c >= n) continue;
        const inOuter = dr >= 0 && dr <= 6 && dc >= 0 && dc <= 6;
        const isBorder = dr === 0 || dr === 6 || dc === 0 || dc === 6;
        const isCenter = dr >= 2 && dr <= 4 && dc >= 2 && dc <= 4;
        setFunc(r, c, inOuter && (isBorder || isCenter));
      }
    }
  };
  drawFinder(0, 0);
  drawFinder(0, n - 7);
  drawFinder(n - 7, 0);

  // Timing patterns
  for (let i = 8; i < n - 8; i++) {
    setFunc(6, i, i % 2 === 0);
    setFunc(i, 6, i % 2 === 0);
  }

  // Alignment patterns
  const coords = spec.align;
  for (let i = 0; i < coords.length; i++) {
    for (let j = 0; j < coords.length; j++) {
      if ((i === 0 && j === 0) || (i === 0 && j === coords.length - 1) || (i === coords.length - 1 && j === 0)) {
        continue;
      }
      const cr = coords[i];
      const cc = coords[j];
      for (let dr = -2; dr <= 2; dr++) {
        for (let dc = -2; dc <= 2; dc++) {
          const dist = Math.max(Math.abs(dr), Math.abs(dc));
          setFunc(cr + dr, cc + dc, dist !== 1);
        }
      }
    }
  }

  // Reserve format info areas + dark module
  for (let i = 0; i <= 8; i++) {
    if (i !== 6) {
      setFunc(8, i, 0);
      setFunc(i, 8, 0);
    }
  }
  for (let i = n - 8; i < n; i++) {
    setFunc(8, i, 0);
    setFunc(i, 8, 0);
  }
  setFunc(n - 8, 8, 1); // Dark module

  // Place data bits in zig-zag order
  const bitStream = [];
  for (const byte of finalBytes) {
    for (let i = 7; i >= 0; i--) bitStream.push((byte >> i) & 1);
  }

  let bitIdx = 0;
  let upward = true;
  for (let col = n - 1; col >= 1; col -= 2) {
    if (col === 6) col--;
    for (let step = 0; step < n; step++) {
      const r = upward ? n - 1 - step : step;
      for (let dx = 0; dx < 2; dx++) {
        const c = col - dx;
        if (!isFunc[r][c]) {
          modules[r][c] = bitIdx < bitStream.length ? bitStream[bitIdx++] : 0;
        }
      }
    }
    upward = !upward;
  }

  // Mask functions
  const maskFns = [
    (r, c) => (r + c) % 2 === 0,
    (r, c) => r % 2 === 0,
    (r, c) => c % 3 === 0,
    (r, c) => (r + c) % 3 === 0,
    (r, c) => (Math.floor(r / 2) + Math.floor(c / 3)) % 2 === 0,
    (r, c) => ((r * c) % 2) + ((r * c) % 3) === 0,
    (r, c) => (((r * c) % 2) + ((r * c) % 3)) % 2 === 0,
    (r, c) => (((r + c) % 2) + ((r * c) % 3)) % 2 === 0,
  ];

  function applyFormat(mat, maskId) {
    const bits = FORMAT_INFO_M[maskId];
    // Bit 14 is MSB, Bit 0 is LSB
    const getBit = (i) => (bits >> i) & 1;
    // Top-left horizontal & vertical
    const tlH = [0, 1, 2, 3, 4, 5, 7, 8];
    const tlV = [8, 7, 5, 4, 3, 2, 1, 0];
    for (let i = 0; i < 8; i++) {
      mat[8][tlH[i]] = getBit(14 - i);
      mat[tlV[i]][8] = getBit(7 - i);
    }
    // Bottom-left vertical (bits 14..8) & top-right horizontal (bits 7..0)
    for (let i = 0; i < 7; i++) {
      mat[n - 1 - i][8] = getBit(14 - i);
    }
    for (let i = 0; i < 8; i++) {
      mat[8][n - 8 + i] = getBit(7 - i);
    }
  }

  function scoreMatrix(mat) {
    let score = 0;
    // Rule 1: runs of 5+
    for (let r = 0; r < n; r++) {
      let run = 1;
      for (let c = 1; c < n; c++) {
        if (mat[r][c] === mat[r][c - 1]) {
          run++;
          if (run === 5) score += 3;
          else if (run > 5) score += 1;
        } else run = 1;
      }
    }
    for (let c = 0; c < n; c++) {
      let run = 1;
      for (let r = 1; r < n; r++) {
        if (mat[r][c] === mat[r - 1][c]) {
          run++;
          if (run === 5) score += 3;
          else if (run > 5) score += 1;
        } else run = 1;
      }
    }
    // Rule 2: 2x2 blocks
    for (let r = 0; r < n - 1; r++) {
      for (let c = 0; c < n - 1; c++) {
        const v = mat[r][c];
        if (v === mat[r][c + 1] && v === mat[r + 1][c] && v === mat[r + 1][c + 1]) {
          score += 3;
        }
      }
    }
    // Rule 4: dark ratio
    let dark = 0;
    for (let r = 0; r < n; r++) for (let c = 0; c < n; c++) if (mat[r][c]) dark++;
    const pct = Math.abs((dark * 100) / (n * n) - 50);
    score += Math.floor(pct / 5) * 10;
    return score;
  }

  let bestMat = null;
  let bestScore = Infinity;

  for (let m = 0; m < 8; m++) {
    const cand = modules.map((row) => Uint8Array.from(row));
    const fn = maskFns[m];
    for (let r = 0; r < n; r++) {
      for (let c = 0; c < n; c++) {
        if (!isFunc[r][c] && fn(r, c)) cand[r][c] ^= 1;
      }
    }
    applyFormat(cand, m);
    const sc = scoreMatrix(cand);
    if (sc < bestScore) {
      bestScore = sc;
      bestMat = cand;
    }
  }

  return bestMat;
}

function toSvg(text, quiet = 4) {
  const mat = buildMatrix(text);
  const n = mat.length;
  const total = n + quiet * 2;
  let path = '';
  for (let r = 0; r < n; r++) {
    for (let c = 0; c < n; c++) {
      if (mat[r][c]) {
        path += `M${c + quiet},${r + quiet}h1v1h-1z`;
      }
    }
  }
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${total} ${total}" shape-rendering="crispEdges"><rect width="100%" height="100%" fill="#ffffff"/><path d="${path}" fill="#111827"/></svg>`;
}

function toTerminal(text, quiet = 2) {
  const mat = buildMatrix(text);
  const n = mat.length;
  const total = n + quiet * 2;
  const get = (r, c) => {
    const mr = r - quiet;
    const mc = c - quiet;
    if (mr < 0 || mr >= n || mc < 0 || mc >= n) return 0; // white border
    return mat[mr][mc];
  };

  // On dark terminals, render white modules as full blocks and dark modules as spaces
  // so phone cameras see high-contrast dark modules on a bright white square.
  const lines = [];
  for (let r = 0; r < total; r += 2) {
    let line = '  ';
    for (let c = 0; c < total; c++) {
      const topWhite = get(r, c) === 0;
      const botWhite = r + 1 < total ? get(r + 1, c) === 0 : true;
      if (topWhite && botWhite) line += '█';
      else if (topWhite && !botWhite) line += '▀';
      else if (!topWhite && botWhite) line += '▄';
      else line += ' ';
    }
    lines.push(line);
  }
  return lines.join('\n');
}

module.exports = { buildMatrix, toSvg, toTerminal };
