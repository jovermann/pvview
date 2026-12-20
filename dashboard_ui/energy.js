/* Calendar bins and power-series conventions shared by both energy windows. */
const EnergyFlow = (() => {
  const fixedSteps = { minute: 60000, '10m': 600000, hour: 3600000 };
  const roles = [
    { key: 'solar', label: 'Solar PV', supply: 'Solar PV', use: 'PV draw', color: '#e9b64d', positiveSupply: true },
    { key: 'grid', label: 'Grid', supply: 'Grid import', use: 'Grid export', color: '#73aaf2', positiveSupply: true },
    { key: 'battery', label: 'Battery', supply: 'Battery discharge', use: 'Battery charge', color: '#69bc94', positiveSupply: true },
    { key: 'house', label: 'House load or net house flow', supply: 'House generation', use: 'House load', color: '#ca91dc', positiveSupply: false },
    { key: 'generator', label: 'Other generation', supply: 'Other generation', use: 'Generator draw', color: '#ef8e7c', positiveSupply: true },
  ];
  const intervals = {
    minute: 'Minute', '10m': '10 minutes', hour: 'Hour', '6h': '6 hours',
    day: 'Day', week: 'Week', month: 'Month', quarter: 'Quarter', year: 'Year',
  };
  const powerUnits = { w: 0.001, kw: 1, mw: 1000 };

  function normalizeProfile(profile) {
    return Object.fromEntries(roles.map(({ key, color }) => {
      const row = profile?.[key];
      return [key, {
        series: typeof row?.series === 'string' ? row.series.trim() : '',
        unit: Object.hasOwn(powerUnits, row?.unit) ? row.unit : '',
        reverse: row?.reverse === true,
        color: /^#[0-9a-f]{6}$/i.test(row?.color) ? row.color : color,
      }];
    }));
  }

  function inferUnit(name, knownUnit) {
    const known = String(knownUnit || '').trim().toLowerCase();
    if (known) return Object.hasOwn(powerUnits, known) ? known : null;
    const suffix = name.toLowerCase().split('/').pop();
    const power = /^(?:(?:ac|dc|active|grid|battery|bat|storage|solar|pv|load|home|house|generator|genset)[ _-]?)?power(?:[ _-]?(w|kw|mw))?$/.exec(suffix);
    return power ? (power[1] || 'w') : '';
  }

  function suggestProfile(names, unitForSeries, virtualSeries = []) {
    const profile = normalizeProfile();
    const available = names.filter((name) => unitForSeries(name));
    const canonical = new Map(available.map((name) => [name.toLowerCase(), name]));
    const assigned = new Set();
    const aliases = {
      solar: ['pv/total/power', 'solar/total/power', 'pv/power', 'solar/power', 'solar/ac/power'],
      grid: ['main/meter/power', 'grid/meter/power', 'grid/power', 'meter/grid/power', 'grid_power', 'gridpower'],
      battery: ['main/bat/power', 'battery/power', 'bat/power', 'battery_power', 'batterypower'],
      house: ['main/haus/power', 'house/power', 'home/power', 'house/load/power', 'load/power', 'house_power', 'load_power'],
      generator: ['other/generation/power', 'generator/power', 'generator_power'],
    };
    // This installation's virtual total combines the main PV inputs and the separate AC solar feed.
    const solarParts = ['main/dc/power', 'solar/ac/power'];
    const hasCombinedSolar = virtualSeries.some(({ name, left, right, op }) =>
      name === 'total/power' && op === '+' && solarParts.includes(left)
        && solarParts.includes(right) && left !== right);
    if (hasCombinedSolar && solarParts.every((name) => canonical.has(name))) {
      aliases.solar.unshift('total/power');
    }
    const tokens = {
      solar: /^(pv|solar|photovoltaic)$/,
      grid: /^(grid|netz|utility)$/,
      battery: /^(battery|bat|batt|akku|storage)$/,
      house: /^(house|haus|home|load|consumption|verbrauch)$/,
      generator: /^(generator|genset|chp|bhkw)$/,
    };
    for (const { key } of roles) {
      let series = aliases[key].map((name) => canonical.get(name))
        .find((name) => name && !assigned.has(name));
      if (!series) {
        const candidates = available.filter((name) => {
          if (assigned.has(name)) return false;
          const path = name.toLowerCase().split('/');
          // Channel, phase, import-only and export-only feeds cannot stand in for a total meter.
          if (path[0] === 'mqttlog' || path.some((part) => /^\d+$/.test(part))) return false;
          const words = path.flatMap((part) => part.replace(/power(w|kw|mw)?$/, ' power').split(/[^a-z]+/));
          if (words.some((word) => /^(import|export|charge|charging|discharge|discharging|phase|reactive|apparent)$/.test(word))) return false;
          return words.some((word) => tokens[key].test(word));
        });
        if (candidates.length === 1) [series] = candidates;
      }
      if (series) {
        profile[key].series = series;
        assigned.add(series);
      }
    }
    return profile;
  }

  function directional(role, mapping, positive, negative) {
    const positiveSupply = role.positiveSupply !== mapping.reverse;
    return positiveSupply ? [positive, negative] : [negative, positive];
  }

  function latestPower(points) {
    for (let index = (points?.length || 0) - 1; index >= 0; index -= 1) {
      const { timestamp, value, avg } = points[index];
      const power = value ?? avg;
      if (Number.isFinite(timestamp) && Number.isFinite(power)) return { timestamp, power };
    }
    return null;
  }

  function calendarFloor(interval, time) {
    const date = new Date(time);
    const fixedStep = fixedSteps[interval];
    if (fixedStep) {
      const elapsedMinutes = date.getMinutes() % (fixedStep / 60000);
      return time - elapsedMinutes * 60000 - date.getSeconds() * 1000 - date.getMilliseconds();
    }
    if (interval === '6h') return date.setHours(Math.floor(date.getHours() / 6) * 6, 0, 0, 0);
    date.setHours(0, 0, 0, 0);
    if (interval === 'week') date.setDate(date.getDate() - (date.getDay() + 6) % 7);
    if (interval === 'quarter') date.setMonth(Math.floor(date.getMonth() / 3) * 3, 1);
    if (interval === 'month' || interval === 'year') date.setDate(1);
    if (interval === 'year') date.setMonth(0);
    return +date;
  }

  function stepCalendar(interval, time, direction) {
    if (fixedSteps[interval]) return time + direction * fixedSteps[interval];
    const date = new Date(time);
    switch (interval) {
      case '6h': date.setHours(Math.floor(date.getHours() / 6) * 6 + direction * 6, 0, 0, 0); break;
      case 'week': date.setDate(date.getDate() + direction * 7); break;
      case 'month': date.setMonth(date.getMonth() + direction); break;
      case 'quarter': date.setMonth(date.getMonth() + direction * 3, 1); break;
      case 'year': date.setFullYear(date.getFullYear() + direction); break;
      default: date.setDate(date.getDate() + direction);
    }
    return +date;
  }

  function balanceBoundaries(interval, start, end, visibleCount) {
    if (!Number.isFinite(start) || !Number.isFinite(end) || end <= start) return [];
    const edges = [end];
    const capacity = visibleCount * 20;
    let left = calendarFloor(interval, end);
    if (left >= end) left = stepCalendar(interval, left, -1);
    while (edges.length <= capacity && new Date(left).getUTCFullYear() >= 1) {
      edges.push(left);
      left = stepCalendar(interval, left, -1);
    }
    return edges.reverse();
  }

  function sourceResolution(setting, interval) {
    if (setting !== 'auto') return setting;
    if (interval === 'minute') return 'detailed';
    if (interval === '10m' || interval === 'hour') return '1m';
    if (interval === '6h' || interval === 'day') return '5m';
    return '15m';
  }

  function balanceCapacity(plotWidth, width, gap) {
    return Math.max(1, Math.floor(plotWidth / (width + gap)));
  }

  return { roles, intervals, powerUnits, normalizeProfile, inferUnit, suggestProfile, directional, latestPower, balanceBoundaries, balanceCapacity, sourceResolution };
})();
