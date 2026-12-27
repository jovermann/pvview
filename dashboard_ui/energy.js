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
  const dayMs = 86400000;
  const maxStateBins = 10000;
  const stateBins = {
    '1s': ['1 second', 1000], '5s': ['5 seconds', 5000], '15s': ['15 seconds', 15000],
    '1m': ['1 minute', 60000], '5m': ['5 minutes', 300000], '15m': ['15 minutes', 900000],
    '1h': ['1 hour', 3600000], day: ['Day', dayMs], week: ['Week', 7 * dayMs], month: ['Month', 30 * dayMs],
  };
  const stateRows = [
    { role: 'grid', label: 'Grid', states: [['export', 'Feed in'], ['idle', 'Idle'], ['import', 'Import']] },
    { role: 'battery', label: 'Battery', states: [['full', 'Full'], ['inUse', 'In use'], ['empty', 'Empty']] },
    { role: 'solar', label: 'Solar PV', states: [['producing', 'Producing'], ['off', 'Off']] },
    { role: 'generator', label: 'Generator', states: [['producing', 'Producing'], ['off', 'Off']] },
  ];

  function stateTimelinePlan(start, end, requestedBin) {
    const bins = Object.keys(stateBins);
    for (const bin of bins.slice(Math.max(0, bins.indexOf(requestedBin)))) {
      const duration = stateBins[bin][1];
      const calendar = duration >= dayMs;
      if (!calendar && Math.ceil(end / duration) - Math.floor(start / duration) > maxStateBins) continue;
      const edges = [start];
      let edge = calendar ? calendarFloor(bin, start) : Math.floor(start / duration) * duration;
      // Include the partial bins at the edges when enforcing the limit.
      while (edge < end && edges.length <= maxStateBins) {
        edge = calendar ? stepCalendar(bin, edge, 1) : edge + duration;
        if (edge > start && edge < end) edges.push(edge);
      }
      if (edges.length > maxStateBins) continue;
      edges.push(end);
      const granularity = calendar ? (end - start > 90 * dayMs ? '1h' : '15m') : bin;
      return { edges, bin, granularity };
    }
    throw new RangeError('Power states range is too long.');
  }

  function batteryChargeSeries(powerSeries) {
    if (!powerSeries) return '';
    if (powerSeries.includes('/')) return `${powerSeries.slice(0, powerSeries.lastIndexOf('/') + 1)}soc`;
    const sibling = powerSeries.replace(/power(?:[ _-]?(?:w|kw|mw))?$/i, 'soc');
    return sibling === powerSeries ? '' : sibling;
  }

  function stateBinStats(edges, points, factor, sampleMs, options = {}) {
    const count = edges.length - 1;
    const mean = new Float64Array(count);
    const durations = new Float64Array(count);
    const positivePeak = options.peaks ? new Float64Array(count) : null;
    const negativePeak = options.peaks ? new Float64Array(count) : null;
    const lowest = options.minimum ? new Float64Array(count).fill(Infinity) : null;
    const floorSamples = options.floors ? Array(count).fill(null) : null;
    const estimatedDuration = options.floors ? new Float64Array(count) : null;
    const raisingDuration = options.floors ? new Float64Array(count) : null;
    let first = 0;
    for (const point of points ?? []) {
      const average = point.avg ?? point.value;
      if (!Number.isFinite(point.timestamp) || !Number.isFinite(average)) continue;
      const bucket = Number.isFinite(point.start) && Number.isFinite(point.end) && point.end >= point.start;
      const start = bucket ? point.start : point.timestamp;
      const end = bucket ? point.end + 1 : start + 1;
      if (end <= edges[0]) continue;
      while (first < count && edges[first + 1] <= start) first++;
      const observedFloor = options.floors ? batteryFloorAt(options.floors, point.timestamp) : null;
      const minimum = (point.min ?? average) * factor;
      const maximum = (point.max ?? average) * factor;
      for (let index = first; index < count && edges[index] < end; index++) {
        const weight = bucket ? Math.min(end, edges[index + 1]) - Math.max(start, edges[index]) : sampleMs;
        mean[index] += average * factor * weight;
        durations[index] += weight;
        if (positivePeak) {
          positivePeak[index] = Math.max(positivePeak[index], minimum, maximum);
          negativePeak[index] = Math.max(negativePeak[index], -minimum, -maximum);
        }
        if (lowest) lowest[index] = Math.min(lowest[index], minimum, maximum);
        if (floorSamples) {
          const threshold = observedFloor?.threshold ?? options.fallback;
          const weights = floorSamples[index] ??= new Map();
          weights.set(threshold, (weights.get(threshold) ?? 0) + weight);
          if (observedFloor) estimatedDuration[index] += weight;
          if (observedFloor?.raising) raisingDuration[index] += weight;
        }
      }
    }
    return {
      mean: mean.map((value, index) => durations[index] ? value / durations[index] : NaN),
      durations, positivePeak, negativePeak, lowest, floorSamples, estimatedDuration, raisingDuration,
    };
  }

  const batteryFloorLookback = 35 * dayMs;
  const dayIndex = time => Math.floor((time - new Date(time).getTimezoneOffset() * 60000) / dayMs);

  function batteryFloorAt(floors, time) {
    let first = 0;
    let end = floors.raises.length;
    while (first < end) {
      const middle = Math.floor((first + end) / 2);
      if (floors.raises[middle].start <= time) first = middle + 1;
      else end = middle;
    }
    const raise = floors.raises[first - 1];
    if (raise && time < raise.end) return { threshold: raise.threshold, raising: time < raise.importEnd };
    const threshold = floors.daily.get(dayIndex(time));
    return threshold === undefined ? null : { threshold, raising: false };
  }

  function raisedBatteryFloors(charge, imports, intervalMs, settings, daily) {
    const raises = [];
    for (let first = 0; first < charge.length;) {
      if (!imports[first]) {
        first += 1;
        continue;
      }
      let end = first + 1;
      while (imports[end] && charge[end].time - charge[end - 1].time <= 1.5 * intervalMs) end++;
      const initial = charge[first];
      const prior = daily.get(dayIndex(initial.time));
      if (charge[end - 1].time - initial.time > 3600000 && (prior === undefined || initial.value <= prior + 3)) {
        let plateauStart = first;
        let low = initial.value;
        let high = low;
        for (let index = first + 1; index < end; index += 1) {
          const { time, value } = charge[index];
          low = Math.min(low, value);
          high = Math.max(high, value);
          if (high - low > 0.8) {
            plateauStart = index;
            low = value;
            high = value;
            continue;
          }
          const threshold = Math.ceil(low / 5) * 5;
          if (time - initial.time <= 3600000 || time - charge[plateauStart].time < Math.max(intervalMs, 30 * 60000)
              || low - initial.value < 5 || threshold <= (prior ?? 0) || threshold + 2 >= settings.fullPct) continue;

          // A rise that settles below full under sustained import may indicate
          // a higher reserve. Apply it back to the start of the import run.
          const start = imports[first].start ?? initial.time;
          let importEnd = (imports[end - 1].end ?? charge[end - 1].time) + 1;
          let validUntil = time + batteryFloorLookback;
          for (let later = index + 1; later < charge.length && charge[later].time < validUntil; later += 1) {
            const sample = charge[later];
            if (sample.time < importEnd && sample.value > threshold + 1) importEnd = sample.time;
            if (sample.value < threshold - 4) {
              validUntil = sample.time;
              break;
            }
          }
          const previous = raises.at(-1);
          if (previous) previous.end = Math.min(previous.end, start);
          raises.push({ start, importEnd, end: validUntil, threshold });
          break;
        }
      }
      first = end;
    }
    return raises;
  }

  function representativeBatteryFloor(weights, duration) {
    let remaining = duration / 2;
    for (const [threshold, weight] of [...weights].sort(([left], [right]) => left - right)) {
      remaining -= weight;
      if (remaining <= 0) return threshold;
    }
  }

  function estimateBatteryFloors(chargePoints, gridPoints, chargeScale, gridFactor, intervalMs, settings,
    batteryPoints, batteryFactor) {
    const readings = (points, factor, preferMinimum = false) => (points ?? []).flatMap(({ timestamp, start, end, avg, value, min }) => {
      const sample = preferMinimum && Number.isFinite(min) ? min : avg ?? value;
      return Number.isFinite(timestamp) && Number.isFinite(sample) ? [{ time: timestamp, start, end, value: sample * factor }] : [];
    });
    const charge = readings(chargePoints, chargeScale, true).filter(({ value }) => value >= 0 && value <= 100);
    const grid = readings(gridPoints, gridFactor);
    const battery = readings(batteryPoints, batteryFactor);
    const imports = new Array(charge.length).fill(null);
    const dailyMinimum = new Map();
    const troughs = new Map();
    const maxGap = intervalMs * 2;
    const importMinimum = settings.gridIdleW / 1000;
    const dischargeLimitKw = 0.010;
    const matchTolerance = 0.75 * intervalMs;
    let gridIndex = 0;
    let batteryIndex = 0;
    for (let index = 0; index < charge.length; index += 1) {
      const { time, value } = charge[index];
      const day = dayIndex(time);
      dailyMinimum.set(day, Math.min(dailyMinimum.get(day) ?? Infinity, value));
      if (!grid.length || value + 2 >= settings.fullPct) continue;
      while (gridIndex + 1 < grid.length && Math.abs(grid[gridIndex + 1].time - time) <= Math.abs(grid[gridIndex].time - time)) {
        gridIndex++;
      }
      const gridSample = grid[gridIndex];
      if (Math.abs(gridSample.time - time) > matchTolerance || gridSample.value <= 0 || gridSample.value < importMinimum) continue;
      while (batteryIndex + 1 < battery.length &&
          Math.abs(battery[batteryIndex + 1].time - time) <= Math.abs(battery[batteryIndex].time - time)) {
        batteryIndex++;
      }
      const batterySample = battery[batteryIndex];
      // Grid import can coincide with an EV charging while the battery is still discharging.
      if (batterySample && Math.abs(batterySample.time - time) <= matchTolerance && batterySample.value > dischargeLimitKw) continue;
      imports[index] = gridSample;
    }

    for (let index = 0; index < charge.length; index += 1) {
      if (!imports[index]) continue;
      const { time, value } = charge[index];
      const day = dayIndex(time);

      // Check for a meaningful discharge into the trough, using continuous observations.
      let priorHigh = value;
      for (let back = index - 1; back >= 0 && time - charge[back].time <= 8 * 3600000; back -= 1) {
        if (charge[back + 1].time - charge[back].time > maxGap) break;
        if (charge[back].value < value - 0.8) break;
        priorHigh = Math.max(priorHigh, charge[back].value);
      }
      if (priorHigh - value < 2) continue;

      let plateau = 0;
      let importing = true;
      let fellFurther = false;
      for (let next = index + 1; next < charge.length && charge[next].time - time <= 3 * 3600000; next += 1) {
        if (charge[next].time - charge[next - 1].time > maxGap) break;
        const change = charge[next].value - value;
        if (change < -0.8) { fellFurther = true; break; }
        if (change >= 1.25) break;
        // A brief import as the battery switches from discharging to charging
        // does not establish a reserve. Confirm it while SOC stays near the trough.
        importing &&= Boolean(imports[next]) && Math.abs(change) <= 0.8 &&
          charge[next].time - charge[next - 1].time <= 1.5 * intervalMs;
        if (importing) plateau = charge[next].time - time;
      }
      if (fellFurther || plateau < Math.max(intervalMs, 30 * 60000)) continue;
      if (Math.ceil(value / 5) * 5 >= settings.fullPct) continue;
      const current = troughs.get(day);
      if (current === undefined || value < current) troughs.set(day, value);
    }

    const floors = new Map();
    const observedBounds = new Map();
    for (const day of dailyMinimum.keys()) {
      // Give one vote per day and discount older evidence. Later lower readings
      // rule out a previously supported, higher setting.
      const histogram = new Map();
      let lowestSince = Infinity;
      for (let age = 0; age < batteryFloorLookback / dayMs; age += 1) {
        const observedDay = day - age;
        lowestSince = Math.min(lowestSince, dailyMinimum.get(observedDay) ?? Infinity);
        const event = troughs.get(observedDay);
        if (event === undefined || event > lowestSince + 1) continue;
        const vote = 2 ** (-age / 5);
        const bucket = Math.round(event);
        const entry = histogram.get(bucket);
        histogram.set(bucket, {
          votes: (entry?.votes ?? 0) + vote,
          value: Math.max(entry?.value ?? event, event),
        });
      }
      let best = null;
      let bestScore = 0;
      for (const [bucket, { votes, value }] of histogram) {
        const score = votes + ((histogram.get(bucket - 1)?.votes ?? 0) + (histogram.get(bucket + 1)?.votes ?? 0)) * 0.5;
        if (score > bestScore) {
          best = value;
          bestScore = score;
        }
      }
      if (best !== null) {
        floors.set(day, Math.ceil(best / 5) * 5);
      } else {
        // Even without a confirmed trough, recent SOC below the configured
        // fallback is evidence that the fallback is too high.
        const bound = Math.ceil(lowestSince / 5) * 5;
        if (bound < settings.emptyPct) observedBounds.set(day, bound);
      }
    }
    const raises = raisedBatteryFloors(charge, imports, intervalMs, settings, floors);
    for (const [day, bound] of observedBounds) floors.set(day, bound);
    return { daily: floors, raises };
  }

  function stateTimelineData(edges, sources, pointsBySeries, chargeSeries, chargeScale, settings, mode = 'peak',
    integrals = new Map(), sampleMs = 1, floors = { daily: new Map(), raises: [] }, bin) {
    const values = new Map(stateRows.map(({ role, states }) =>
      [role, new Map(states.map(([state]) => [state, new Float64Array(edges.length - 1).fill(-1)]))]));
    const count = edges.length - 1;
    const floorByBin = Array(count).fill(null);
    const netPower = new Map();
    const idle = settings.gridIdleW / 1000;
    const producing = settings.producingW / 1000;
    for (const { role, mapping, factor } of sources) {
      if (!values.has(role.key) || role.key === 'battery') continue;
      const signedFactor = role.positiveSupply !== mapping.reverse ? factor : -factor;
      const stats = stateBinStats(edges, pointsBySeries.get(mapping.series), signedFactor, sampleMs, { peaks: mode === 'peak' });
      netPower.set(role.key, stats.mean);
      const lanes = values.get(role.key);
      for (let index = 0; index < count; index += 1) {
        const mean = stats.mean[index];
        if (!Number.isFinite(mean)) continue;
        const supplying = mean > 0;
        const active = role.key === 'grid' ? mean !== 0 && Math.abs(mean) >= idle : supplying && mean >= producing;
        if (!active) {
          lanes.get(role.key === 'grid' ? 'idle' : 'off')[index] = 0;
          continue;
        }
        let intensity = Math.abs(mean);
        if (mode === 'peak') {
          intensity = supplying ? stats.positivePeak[index] : stats.negativePeak[index];
        } else if (mode === 'avg') {
          const bin = integrals.get(mapping.series)?.[index];
          if (bin?.coveredMs > 0) {
            const [supply, use] = directional(role, mapping, bin.positive, bin.negative);
            intensity = (supplying ? supply : use) * factor * 3600000 / bin.coveredMs;
          }
        }
        const state = role.key === 'grid' ? (supplying ? 'import' : 'export') : 'producing';
        lanes.get(state)[index] = intensity;
      }
    }

    const chargePoints = (pointsBySeries.get(chargeSeries) ?? []).filter(point => {
      const charge = (point.avg ?? point.value) * chargeScale;
      return Number.isFinite(charge) && charge >= 0 && charge <= 100;
    });
    const fullByPeak = stateBins[bin]?.[1] >= dayMs;
    const emptyByMinimum = bin === 'day';
    const battery = stateBinStats(edges, chargePoints, chargeScale, sampleMs,
      { floors, fallback: settings.emptyPct, peaks: fullByPeak, minimum: emptyByMinimum });
    const batteryLanes = values.get('battery');
    for (let index = 0; index < count; index += 1) {
      const charge = battery.mean[index];
      const duration = battery.durations[index];
      if (duration) {
        const threshold = representativeBatteryFloor(battery.floorSamples[index], duration);
        const estimated = battery.estimatedDuration[index] > 0;
        const raising = battery.raisingDuration[index] >= duration / 2;
        floorByBin[index] = { threshold, estimated, fallback: battery.estimatedDuration[index] < duration, raising };
        const fullCharge = fullByPeak ? Math.min(100, battery.positivePeak[index]) : charge;
        const emptyCharge = emptyByMinimum ? Math.max(0, battery.lowest[index]) : charge;
        const empty = raising || emptyCharge <= threshold;
        const full = fullCharge >= settings.fullPct && (fullByPeak || !empty);
        if (full) batteryLanes.get('full')[index] = fullCharge;
        if (empty && (!full || emptyByMinimum)) batteryLanes.get('empty')[index] = emptyCharge;
        if (!empty && !full) batteryLanes.get('inUse')[index] = charge;
      } else {
        const estimate = batteryFloorAt(floors, (edges[index] + edges[index + 1]) / 2);
        if (estimate) floorByBin[index] = { ...estimate, estimated: true, fallback: false };
      }
    }
    return { values, meanCharge: battery.mean, floorByBin, netPower };
  }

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

  const balanceBins = ['auto', '1s', '5s', '15s', '1m', '5m', '15m', '1h'];

  function sourceResolution(setting, interval) {
    if (setting !== 'auto') return setting;
    if (interval === 'minute') return '1s';
    if (interval === '10m' || interval === 'hour') return '1m';
    if (interval === '6h' || interval === 'day') return '5m';
    return '15m';
  }

  function balanceCapacity(plotWidth, width, gap) {
    return Math.max(1, Math.floor(plotWidth / (width + gap)));
  }

  return { roles, intervals, powerUnits, stateBins, stateRows, stateTimelinePlan, stateTimelineData, batteryChargeSeries,
    batteryFloorLookback, estimateBatteryFloors,
    normalizeProfile, inferUnit, suggestProfile, directional, latestPower, balanceBoundaries, balanceCapacity, balanceBins, sourceResolution };
})();
