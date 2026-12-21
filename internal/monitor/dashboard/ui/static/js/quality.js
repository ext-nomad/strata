export const LANG_COUNTRIES = [
  ['IT', 'Italy'], ['ES', 'Spain'], ['FR', 'France'], ['DE', 'Germany'],
  ['RU', 'Russia'], ['CN', 'China'], ['JP', 'Japan'], ['KR', 'Korea'],
  ['TH', 'Thailand'], ['PT', 'Portugal'], ['BR', 'Brazil'], ['UA', 'Ukraine'],
  ['PL', 'Poland'], ['NL', 'Netherlands'], ['TR', 'Turkey'], ['SA', 'Saudi Arabia'],
  ['IN', 'India'], ['CZ', 'Czech Republic'], ['HU', 'Hungary'], ['RO', 'Romania'],
  ['GB', 'United Kingdom'], ['US', 'United States'], ['GR', 'Greece'], ['SE', 'Sweden'],
];

export const toFlag = (code) => {
  const u = String(code || '').toUpperCase();
  return /^[A-Z]{2}$/.test(u)
    ? String.fromCodePoint(...[...u].map((c) => 0x1f1e6 + c.charCodeAt(0) - 65))
    : '';
};

export const QUALITY_MOVIE_DEFAULTS = {
  res_4k: 1000, res_1080p: 200, hdr: 60, dolby_vision: 100,
  atmos: 50, audio_5_1: 25, stereo_penalty: -50, remux: 30,
  preferred_language: 60, unknown_size_4k_penalty: -5,
  seeder_cap: 50, min_seeders: 15,
  min_4k_gb: 10, max_4k_gb: 40, min_1080p_gb: 4, max_1080p_gb: 20,
};

export const QUALITY_TV_DEFAULTS = {
  res_4k: 1000, res_1080p: 200, hdr: 100, dolby_vision: 150, atmos: 50, audio_5_1: 25,
  preferred_language: 40, fullpack: 500,
  seeder_tier_100: 100, seeder_tier_50: 50, seeder_tier_20: 10,
  min_seeders: 5, min_seeders_4k: 5, season_skip_score: 1000,
};

export const QUALITY_PRESETS = {
  best: { label: 'Best Quality (default)', movies: {}, tv: {} },
  '1080p': {
    label: '1080p',
    movies: { res_4k: 200, res_1080p: 1000 },
    tv: { res_4k: 200, res_1080p: 1000 },
  },
  fast: {
    label: 'Fast Swarms',
    movies: { res_4k: 400, res_1080p: 300, seeder_cap: 400 },
    tv: { res_4k: 400, res_1080p: 300, seeder_tier_100: 500, seeder_tier_50: 250, seeder_tier_20: 80, season_skip_score: 600 },
  },
  max: {
    label: 'Max Quality',
    movies: { res_4k: 1500, dolby_vision: 200, hdr: 120, atmos: 80, remux: 60, seeder_cap: 25 },
    tv: { res_4k: 1500, dolby_vision: 200, hdr: 160, atmos: 80, seeder_tier_100: 40, seeder_tier_50: 20, seeder_tier_20: 5, season_skip_score: 1500 },
  },
};

export function detectPreset(movies, tv) {
  return Object.keys(QUALITY_PRESETS).find((name) => {
    const mw = { ...QUALITY_MOVIE_DEFAULTS, ...QUALITY_PRESETS[name].movies };
    const tw = { ...QUALITY_TV_DEFAULTS, ...QUALITY_PRESETS[name].tv };
    return Object.keys(QUALITY_MOVIE_DEFAULTS).every((k) => Number(movies[k]) === mw[k])
      && Object.keys(QUALITY_TV_DEFAULTS).every((k) => Number(tv[k]) === tw[k]);
  }) || '';
}

const GROUPS = ['NTb', 'FLUX', 'CMRG', 'ELEANOR'];
const byWeight = (opts) => opts.slice().sort((a, b) => b.value - a.value);

export function computeQualityPreview(profile, weights, termsRaw) {
  const terms = String(termsRaw || '').split(',').map((t) => t.trim().toLowerCase()).filter(Boolean);
  const w = weights || {};

  if (profile === 'tv') {
    const res = byWeight([{ tag: '2160p', value: w.res_4k, is4K: true }, { tag: '1080p', value: w.res_1080p, is4K: false }]);
    const vid = byWeight([{ tag: 'DV', value: w.dolby_vision, dv: true }, { tag: 'HDR', value: w.hdr, hdr: true }]);
    const aud = byWeight([{ tag: 'Atmos', value: w.atmos, atmos: true }, { tag: 'DDP5.1', value: w.audio_5_1, a51: true }]);
    const pack = byWeight([
      { tag: 'S03E04', value: 0, pack: null },
      { tag: 'S03E01-E05', value: Math.trunc((w.fullpack || 0) / 2), pack: 'partial' },
      { tag: 'S03.COMPLETE', value: w.fullpack, pack: 'full' },
    ]);
    const plan = [
      { r: 0, v: 0, a: 0, p: 0, seeders: 140, lang: false },
      { r: 1, v: 0, a: 0, p: 0, seeders: 180, lang: true },
      { r: 0, v: 0, a: 0, p: 1, seeders: 890, lang: false },
      { r: 0, v: 1, a: 1, p: 2, seeders: 22, lang: false },
    ];
    return plan.map((row, i) => {
      const langPart = row.lang && terms.length ? '.ITA.ENG' : '';
      const comps = [
        res[row.r].is4K ? { label: '4K', value: w.res_4k } : { label: '1080p', value: w.res_1080p },
        vid[row.v].dv ? { label: 'Dolby Vision', value: w.dolby_vision } : { label: 'HDR', value: w.hdr },
        aud[row.a].atmos ? { label: 'Atmos', value: w.atmos } : { label: '5.1', value: w.audio_5_1 },
      ];
      if (langPart && terms.some((t) => t === 'ita')) comps.push({ label: 'preferred language', value: w.preferred_language });
      if (pack[row.p].pack === 'full' && w.fullpack) comps.push({ label: 'full season pack', value: w.fullpack });
      else if (pack[row.p].pack === 'partial' && w.fullpack) comps.push({ label: 'partial pack', value: Math.trunc(w.fullpack / 2) });
      if (row.seeders >= 100) comps.push({ label: `${row.seeders} seeders`, value: w.seeder_tier_100 });
      else if (row.seeders >= 50) comps.push({ label: `${row.seeders} seeders`, value: w.seeder_tier_50 });
      else if (row.seeders >= 20) comps.push({ label: `${row.seeders} seeders`, value: w.seeder_tier_20 });
      return {
        title: `Dummy.Serie.${pack[row.p].tag}.${res[row.r].tag}.ATVP.WEB-DL.${vid[row.v].tag}.${aud[row.a].tag}${langPart}-${GROUPS[i]}`,
        sizeGB: null,
        comps,
        score: comps.reduce((s, c) => s + (c.value || 0), 0),
      };
    }).sort((a, b) => b.score - a.score);
  }

  const res = byWeight([{ tag: '2160p', value: w.res_4k, is4K: true, sizeGB: 17.2 }, { tag: '1080p', value: w.res_1080p, is4K: false, sizeGB: 9.4 }]);
  const vid = byWeight([{ tag: 'DV', value: w.dolby_vision, dv: true }, { tag: 'HDR', value: w.hdr, hdr: true }]);
  const aud = byWeight([
    { tag: 'Atmos', value: w.atmos, atmos: true },
    { tag: 'DDP5.1', value: w.audio_5_1, a51: true },
    { tag: 'AAC2.0', value: w.stereo_penalty, stereo: true },
  ]);
  const remuxWins = (w.remux || 0) > 0;
  const plan = [
    { r: 0, v: 0, a: 0, remux: remuxWins, seeders: 18, lang: false },
    { r: 1, v: 0, a: 0, remux: remuxWins, seeders: 340, lang: true },
    { r: 0, v: 1, a: 1, remux: false, seeders: 95, lang: false },
    { r: 1, v: 1, a: 2, remux: false, seeders: 1250, lang: false },
  ];
  return plan.map((row, i) => {
    const langPart = row.lang && terms.length ? '.ITA.ENG' : '';
    const src = row.remux ? 'BluRay.REMUX' : 'WEB-DL';
    const comps = [
      res[row.r].is4K ? { label: '4K', value: w.res_4k } : { label: '1080p', value: w.res_1080p },
      vid[row.v].dv ? { label: 'Dolby Vision', value: w.dolby_vision } : { label: 'HDR', value: w.hdr },
      aud[row.a].atmos ? { label: 'Atmos', value: w.atmos } : (aud[row.a].a51 ? { label: '5.1', value: w.audio_5_1 } : { label: 'stereo', value: w.stereo_penalty }),
    ];
    if (row.remux) comps.push({ label: 'remux', value: w.remux });
    if (langPart && terms.some((t) => t === 'ita')) comps.push({ label: 'preferred language', value: w.preferred_language });
    const sb = Math.min(row.seeders, w.seeder_cap || 0);
    comps.push({ label: `${sb} seeders`, value: sb });
    return {
      title: `Dummy.Movie.2026.${res[row.r].tag}.${src}.${vid[row.v].tag}.${aud[row.a].tag}${langPart}-${GROUPS[i]}`,
      sizeGB: res[row.r].sizeGB,
      comps,
      score: comps.reduce((s, c) => s + (c.value || 0), 0),
    };
  }).sort((a, b) => b.score - a.score);
}
