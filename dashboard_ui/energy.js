/* Calendar bins and power-series conventions shared by both energy windows. */
const EnergyFlow = (() => {
  const hour = 3600000;
  const roles = [
    { key: 'solar', label: 'Solar PV', supply: 'Solar PV', use: 'PV draw', color: '#e9b64d', positiveSupply: true },
    { key: 'grid', label: 'Grid', supply: 'Grid import', use: 'Grid export', color: '#73aaf2', positiveSupply: true },
    { key: 'battery', label: 'Battery', supply: 'Battery discharge', use: 'Battery charge', color: '#69bc94', positiveSupply: true },
    { key: 'house', label: 'House load or net house flow', supply: 'House generation', use: 'House load', color: '#ca91dc', positiveSupply: false },
    { key: 'generator', label: 'Other generation', supply: 'Other generation', use: 'Generator draw', color: '#ef8e7c', positiveSupply: true },
  ];
  const intervals = {
    power: 'kW', minute: 'Minute', hour: 'Hour', day: 'Day', week: 'Week',
    month: 'Month', year: 'Year',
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
    if (interval === 'minute' || interval === 'hour') {
      const elapsedMinutes = interval === 'hour' ? date.getMinutes() : 0;
      return time - elapsedMinutes * 60000 - date.getSeconds() * 1000 - date.getMilliseconds();
    }
    date.setHours(0, 0, 0, 0);
    if (interval === 'week') date.setDate(date.getDate() - (date.getDay() + 6) % 7);
    if (interval === 'month' || interval === 'year') date.setDate(1);
    if (interval === 'year') date.setMonth(0);
    return +date;
  }

  function stepCalendar(interval, time, direction) {
    if (interval === 'minute') return time + direction * 60000;
    if (interval === 'hour') return time + direction * hour;
    const date = new Date(time);
    switch (interval) {
      case 'week': date.setDate(date.getDate() + direction * 7); break;
      case 'month': date.setMonth(date.getMonth() + direction); break;
      case 'year': date.setFullYear(date.getFullYear() + direction); break;
      default: date.setDate(date.getDate() + direction);
    }
    return +date;
  }

  function powerStep(start, end) {
    // Use one-second steps where possible while bounding the number of bins.
    return Math.max(1000, Math.ceil((end - start) / 1600 / 1000) * 1000);
  }

  function boundaries(interval, start, end) {
    if (!Number.isFinite(start) || !Number.isFinite(end) || end <= start) return [];
    const points = [start];
    if (interval === 'power') {
      const step = powerStep(start, end);
      for (let time = start + step; time < end; time += step) points.push(time);
    } else {
      let next = calendarFloor(interval, start);
      while (next < end) {
        next = stepCalendar(interval, next, 1);
        if (next > start && next < end) points.push(next);
        if (points.length > 4000) return [];
      }
    }
    points.push(end);
    return points;
  }

  function balanceBoundaries(interval, start, end, plotWidth, maxWidth, gap) {
    const edges = boundaries(interval, start, end);
    const capacity = Math.min(4000, Math.max(1, Math.floor(plotWidth / (maxWidth + gap))));
    if (!edges.length || edges.length - 1 >= capacity) return edges;
    const step = powerStep(start, end);
    const earlier = [];
    let left = interval === 'power' ? start : calendarFloor(interval, start);
    // Complete the first calendar bin when extending, rather than adding a second bar for it.
    edges[0] = left;
    for (let count = edges.length - 1; count < capacity; count += 1) {
      left = interval === 'power' ? left - step : stepCalendar(interval, left, -1);
      if (new Date(left).getUTCFullYear() < 1) break;
      earlier.push(left);
    }
    return earlier.reverse().concat(edges);
  }

  function sourceResolution(setting, interval) {
    if (setting !== 'auto') return setting;
    if (interval === 'power' || interval === 'minute') return 'detailed';
    if (interval === 'hour') return '1m';
    if (interval === 'day') return '5m';
    return '15m';
  }

  function balanceBars(plotWidth, count, minWidth, maxWidth, gap) {
    const visibleCount = Math.min(count, Math.max(1, Math.floor(plotWidth / (minWidth + gap))));
    const spacing = Math.min(plotWidth / visibleCount, maxWidth + gap);
    const width = Math.max(minWidth, spacing - gap);
    return { width, visibleCount, leftPadding: Math.max(0, plotWidth - spacing * visibleCount) };
  }

  return { hour, roles, intervals, powerUnits, normalizeProfile, inferUnit, suggestProfile, directional, latestPower, boundaries, balanceBoundaries, balanceBars, sourceResolution };
})();
