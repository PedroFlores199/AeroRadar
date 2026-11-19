const $ = (selector) => document.querySelector(selector);
const make = (tag, className, text) => {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
};
const number = (value, digits = 0) =>
  value === null || value === undefined
    ? "Sin dato"
    : new Intl.NumberFormat("es-ES", { maximumFractionDigits: digits }).format(
        value,
      );
const time = (value) =>
  value
    ? new Date(value).toLocaleTimeString("es-ES", {
        timeZone: "UTC",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
      })
    : "—";
const labels = {
  sustained_descent: "Descenso medido",
  circling: "Giro en círculo",
  coverage_gap: "Sin nuevas posiciones",
  squawk_7500: "Código 7500 observado",
  squawk_7600: "Código 7600 observado",
  squawk_7700: "Código 7700 observado",
};
// La regla «en vuelo» vive en FlightEvent.airborne(); Flink la calcula y la envía en cada posición.
const airborne = (value) => value.airborne === true;
let snapshot = null,
  selected = null,
  lastCount = null,
  lastFrame = null,
  chart = null,
  map = null,
  trace = null,
  highlight = null,
  config = null;
let rateFrames = [];
const markers = new Map(),
  markerIcons = new Map();
let alertsSignature = null;
function navigate(view) {
  document
    .querySelectorAll(".view")
    .forEach((node) => node.classList.toggle("hidden", node.id !== view));
  document
    .querySelectorAll("[data-view]")
    .forEach((node) =>
      node.classList.toggle("active", node.dataset.view === view),
    );
  window.scrollTo({ top: 0, behavior: "instant" });
  if (view === "radar" && map) map.invalidateSize();
  if (view === "activity") metrics();
}
document
  .querySelectorAll("[data-view]")
  .forEach((button) =>
    button.addEventListener("click", () => navigate(button.dataset.view)),
  );
function icon(value, isSelected) {
  const event = value.position,
    flying = airborne(value),
    unknown = event.trackDeg === null || event.trackDeg === undefined;
  const color = isSelected ? "#164d20" : flying ? "#3d7848" : "#88928b";
  const shape =
    !flying || unknown
      ? `<circle cx="12" cy="12" r="4" fill="${color}" stroke="#fff" stroke-width="1.5"/>`
      : `<path d="M12 1l2.2 8 8 5v2L14 13.5 14 19l3 2v1l-5-1.1L7 22v-1l3-2v-5.5L1.8 16v-2l8-5z" fill="${color}" stroke="#fff" stroke-width=".7"/>`;
  return L.divIcon({
    className: "aircraft-marker" + (isSelected ? " selected" : ""),
    html: `<svg viewBox="0 0 24 24" style="transform:rotate(${Number(event.trackDeg) || 0}deg)">${shape}</svg>`,
    iconSize: isSelected ? [25, 25] : [19, 19],
    iconAnchor: isSelected ? [12.5, 12.5] : [9.5, 9.5],
  });
}
function filtered() {
  if (!snapshot) return [];
  const query = $("#search").value.trim().toLowerCase(),
    zone = $("#zone").value,
    only = $("#only-airborne").checked;
  return snapshot.planes.filter(
    (event) =>
      (!query ||
        [event.position.icao, event.position.callsign || ""].some((value) =>
          value.toLowerCase().includes(query),
        )) &&
      (!zone || event.zone === zone) &&
      (!only || airborne(event)),
  );
}
function draw() {
  if (!snapshot || !map) return;
  const visible = filtered(),
    ids = new Set(visible.map((value) => value.position.icao));
  for (const [id, marker] of markers)
    if (!ids.has(id)) {
      map.removeLayer(marker);
      markers.delete(id);
      markerIcons.delete(id);
    }
  visible.forEach((value) => {
    const event = value.position,
      iconKey = [
        airborne(value),
        Math.round(event.trackDeg ?? -1),
        event.icao === selected,
      ].join("|");
    let marker = markers.get(event.icao);
    if (!marker) {
      marker = L.marker([event.latitude, event.longitude], {
        icon: icon(value, event.icao === selected),
        title: event.callsign || event.icao,
        keyboard: true,
      });
      const tooltip = make(
        "span",
        "",
        `${event.callsign || event.icao} · ${event.altitudeM === null ? "Sin altitud" : number(event.altitudeM * 3.28084) + " pies"}`,
      );
      marker.bindTooltip(tooltip, { direction: "top", offset: [0, -8] });
      marker.on("click", () => selectAircraft(event.icao));
      marker.addTo(map);
      markers.set(event.icao, marker);
      markerIcons.set(event.icao, iconKey);
    } else {
      marker.setLatLng([event.latitude, event.longitude]);
      if (markerIcons.get(event.icao) !== iconKey) {
        marker.setIcon(icon(value, event.icao === selected));
        markerIcons.set(event.icao, iconKey);
      }
      marker.setTooltipContent(
        make(
          "span",
          "",
          (event.callsign || event.icao) +
            " · " +
            (event.altitudeM === null
              ? "Sin altitud"
              : number(event.altitudeM * 3.28084) + " pies"),
        ),
      );
      marker.getElement()?.setAttribute("title", event.callsign || event.icao);
    }
  });
  $("#visible").textContent = number(visible.length);
  $("#airborne").textContent = number(
    visible.filter(airborne).length,
  );
  if (selected) {
    const current = snapshot.planes.find(
      (value) => value.position.icao === selected,
    );
    if (current) details(current);
  }
  drawAlerts();
}
function drawAlerts() {
  const kind = $("#alert-filter").value,
    alerts = (snapshot?.alerts || [])
      .filter(
        (alert) =>
          !kind ||
          (kind === "squawk"
            ? alert.type.startsWith("squawk_")
            : alert.type === kind),
      )
      .slice(0, 40),
    signature = kind + "|" + alerts.map((alert) => alert.id).join("|");
  $("#alert-count").textContent = number(alerts.length);
  if (signature === alertsSignature) return;
  alertsSignature = signature;
  const list = $("#alerts"),
    scroll = list.scrollTop,
    focused = list.contains(document.activeElement)
      ? document.activeElement.dataset.alertId
      : null;
  list.replaceChildren();
  if (!alerts.length) {
    list.append(make("p", "empty", "No hay coincidencias para este filtro."));
    return;
  }
  alerts.forEach((alert) => {
    const button = make(
      "button",
      "alert-item" + (alert.type.startsWith("squawk_") ? " special" : ""),
    );
    button.dataset.alertId = alert.id;
    button.append(
      make("time", "", time(alert.eventTime)),
      make("strong", "", labels[alert.type] || alert.type),
      make("span", "flight", alert.callsign || alert.icao),
    );
    button.title = alert.message;
    button.addEventListener("click", () => {
      navigate("radar");
      selectAircraft(alert.icao, alert);
    });
    list.append(button);
  });
  list.scrollTop = scroll;
  if (focused)
    [...list.querySelectorAll("button")]
      .find((button) => button.dataset.alertId === focused)
      ?.focus({ preventScroll: true });
}
async function selectAircraft(icao, alert) {
  selected = icao;
  if (highlight) {
    map.removeLayer(highlight);
    highlight = null;
  }
  const current = snapshot?.planes.find(
    (value) => value.position.icao === icao,
  );
  if (current) {
    details(current);
    map.setView(
      [current.position.latitude, current.position.longitude],
      Math.max(map.getZoom(), 8),
    );
  } else if (alert) {
    highlight = L.circleMarker([alert.latitude, alert.longitude], {
      radius: 8,
      color: "#9a7450",
      fillColor: "#c3a37a",
      weight: 2,
    }).addTo(map);
    map.setView([alert.latitude, alert.longitude], Math.max(map.getZoom(), 8));
    $("#selection").replaceChildren(
      make("h2", "", alert.callsign || alert.icao),
      make(
        "p",
        "muted",
        `${labels[alert.type]} · ${time(alert.eventTime)} UTC`,
      ),
      make("p", "selection-note", alert.message),
    );
  }
  draw();
  await refreshTrack(icao);
}
async function refreshTrack(icao) {
  try {
    const response = await fetch("/api/track/" + encodeURIComponent(icao));
    if (!response.ok) throw Error();
    const rows = await response.json();
    if (selected !== icao) return;
    if (trace) map.removeLayer(trace);
    trace = L.polyline(
      rows.map((value) => [value.position.latitude, value.position.longitude]),
      { color: "#286333", weight: 2.5, opacity: 0.8 },
    ).addTo(map);
  } catch {
    if (selected !== icao) return;
    if (trace) {
      map.removeLayer(trace);
      trace = null;
    }
  }
}
function details(value) {
  const event = value.position,
    heading = make("div", "selected-title");
  heading.append(
    make("h2", "", event.callsign || event.icao),
    make("small", "", `${time(event.eventTime)} UTC`),
  );
  const items = [
    ["Dirección ICAO", event.icao],
    [
      "Altitud",
      event.altitudeM === null
        ? "Sin dato"
        : number(event.altitudeM * 3.28084) + " pies",
    ],
    [
      "Velocidad",
      event.velocityMps === null
        ? "Sin dato"
        : number(event.velocityMps * 1.943844) + " nudos",
    ],
    [
      "Velocidad vertical",
      value.measuredVerticalRateMps === null
        ? "Sin dato"
        : number(value.measuredVerticalRateMps * 196.8504) + " pies/min",
    ],
    [
      "Próximo del catálogo",
      value.nearestAirport +
        " · " +
        number(value.airportDistanceM / 1000, 1) +
        " km",
    ],
    ["Distancia observada", number(value.trackedDistanceM / 1000, 1) + " km"],
  ];
  const dl = make("dl", "selection-grid");
  items.forEach(([label, text]) => {
    const item = make("div");
    item.append(make("dt", "", label), make("dd", "", text));
    dl.append(item);
  });
  $("#selection").replaceChildren(
    heading,
    dl,
    make(
      "p",
      "selection-note",
      "La proximidad al aeropuerto no indica origen ni destino. La distancia corresponde al tramo que se ha podido observar.",
    ),
  );
}
function apply(value) {
  snapshot = value;
  const now = Date.now();
  if (lastCount !== null && value.positionsReceivedThisProcess < lastCount)
    rateFrames = [];
  rateFrames.push([now, value.positionsReceivedThisProcess]);
  while (rateFrames.length > 2 && now - rateFrames[0][0] > 5000)
    rateFrames.shift();
  if (rateFrames.length > 1)
    $("#rate").textContent = number(
      (value.positionsReceivedThisProcess - rateFrames[0][1]) /
        ((now - rateFrames[0][0]) / 1000),
      1,
    );
  lastFrame = now;
  lastCount = value.positionsReceivedThisProcess;
  $("#source-clock").textContent = time(value.eventClock) + " UTC";
  $("#latency").textContent =
    value.latencyP95Ms >= 1000
      ? number(value.latencyP95Ms / 1000, 2) + " s"
      : number(value.latencyP95Ms) + " ms";
  const fresh = value.connected && now - value.lastReceivedAt < 15000;
  $("#connection").replaceChildren(
    make("i"),
    document.createTextNode(
      value.connected ? "Flujo conectado" : "Reconectando",
    ),
  );
  const complete =
    config?.mode === "replay" &&
    value.eventClock >= Date.parse(config.replayEnd) - 1000;
  $("#feed-note").textContent = complete
    ? "Reproducción finalizada. Se conserva la última observación recibida."
    : fresh
      ? "Posiciones confirmadas por el flujo · Reloj y edades medidos en tiempo de la fuente."
      : "Sin nuevas entradas recientes. La reproducción puede estar pausada o terminada.";
  draw();
}
["search", "zone", "only-airborne"].forEach((id) =>
  $("#" + id).addEventListener(id === "search" ? "input" : "change", () => {
    selected = null;
    if (trace) map.removeLayer(trace);
    if (highlight) map.removeLayer(highlight);
    trace = highlight = null;
    $("#selection").replaceChildren(
      make("h2", "", "Detalle de la observación"),
      make(
        "p",
        "muted",
        "Selecciona una aeronave en el mapa para consultar su trayectoria.",
      ),
    );
    draw();
  }),
);
setInterval(() => {
  if (selected) refreshTrack(selected);
}, 10000);
$("#alert-filter").addEventListener("change", drawAlerts);
$("#reset-map").addEventListener("click", () =>
  map?.fitBounds(
    [
      [35, -10],
      [44, 5],
    ],
    { padding: [12, 12] },
  ),
);
function makeTable(headers, rows) {
  const table = make("table"),
    head = make("thead"),
    tr = make("tr");
  headers.forEach((label) => tr.append(make("th", "", label)));
  head.append(tr);
  table.append(head);
  const body = make("tbody");
  rows.forEach((values) => {
    const tr = make("tr");
    values.forEach((value) =>
      tr.append(
        make(
          "td",
          typeof value === "number" ? "number" : "",
          typeof value === "number" ? number(value) : value,
        ),
      ),
    );
    body.append(tr);
  });
  table.append(body);
  return table;
}
async function metrics() {
  try {
    const response = await fetch("/api/metrics");
    if (!response.ok) throw Error();
    const data = await response.json(),
      totals = data.totals[0];
    $("#metrics-error").classList.add("hidden");
    $("#total-positions").textContent = number(Number(totals.positions));
    $("#total-aircraft").textContent = number(Number(totals.aircraft));
    $("#received-period").textContent =
      Number(totals.positions) > 0
        ? `${new Date(Number(totals.firstEvent)).toLocaleDateString("es-ES", { timeZone: "UTC" })} · ${time(Number(totals.firstEvent))} – ${time(Number(totals.lastEvent))}`
        : "Sin observaciones";
    if (chart) chart.destroy();
    chart = new Chart($("#hourly-chart"), {
      type: "bar",
      data: {
        labels: data.hours.map((row) => time(Number(row.hour)).slice(0, 5)),
        datasets: [
          {
            label: "Aeronaves distintas",
            data: data.hours.map((row) => Number(row.aircraft)),
            backgroundColor: "#64916c",
            maxBarThickness: 42,
          },
        ],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        plugins: { legend: { display: false } },
        scales: {
          x: { grid: { display: false } },
          y: {
            beginAtZero: true,
            grid: { color: "#edf1ed" },
            ticks: { precision: 0 },
          },
        },
      },
    });
    const airports = new Map();
    data.windows.forEach((row) => {
      const value = JSON.parse(row.payload);
      for (const [field, column] of [
        ["landingsObserved", 1],
        ["takeoffsObserved", 2],
      ])
        for (const [code, count] of Object.entries(value[field] || {})) {
          if (!airports.has(code)) airports.set(code, [code, 0, 0]);
          airports.get(code)[column] += count;
        }
    });
    const rows = [...airports.values()].sort(
      (a, b) => b[1] + b[2] - (a[1] + a[2]),
    );
    $("#airport-table").replaceChildren(
      rows.length
        ? makeTable(
            ["Aeropuerto", "Llegadas observadas", "Salidas observadas"],
            rows,
          )
        : make(
            "p",
            "empty",
            "No se han observado transiciones próximas en las ventanas recibidas.",
          ),
    );
    $("#patterns-table").replaceChildren(
      makeTable(
        ["Patrón", "Coincidencias"],
        data.alerts.map((row) => [
          labels[row.type] || row.type,
          Number(row.count),
        ]),
      ),
    );
  } catch {
    $("#metrics-error").textContent =
      "No se ha podido consultar el almacén. Comprueba que el flujo esté disponible.";
    $("#metrics-error").classList.remove("hidden");
  }
}
$("#refresh-metrics").addEventListener("click", metrics);
let reconnect = 1000;
function connect() {
  const socket = new WebSocket(
    (location.protocol === "https:" ? "wss://" : "ws://") +
      location.host +
      "/ws",
  );
  socket.onopen = () => {
    reconnect = 1000;
  };
  socket.onmessage = (event) => {
    try {
      apply(JSON.parse(event.data));
    } catch {
      $("#feed-note").textContent =
        "No se ha podido leer la actualización del flujo.";
    }
  };
  socket.onclose = () => {
    $("#connection").replaceChildren(
      make("i"),
      document.createTextNode("Reconectando"),
    );
    setTimeout(connect, reconnect);
    reconnect = Math.min(30000, reconnect * 2);
  };
  socket.onerror = () => socket.close();
}
async function boot() {
  try {
    const response = await fetch("/api/config");
    if (!response.ok) throw Error();
    config = await response.json();
    if (config.mode === "live")
      $("#source-label").textContent = "Observaciones de OpenSky";
    $("#replay-badge").textContent =
      config.mode === "replay"
        ? `Reproducción a ${config.replaySpeed}×`
        : "Fuente OpenSky";
    map = L.map("map", { zoomSnap: 0.5, preferCanvas: true }).fitBounds(
      [
        [35, -10],
        [44, 5],
      ],
      { padding: [12, 12] },
    );
    L.tileLayer(config.tileUrl, {
      maxZoom: 13,
      attribution:
        '© <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
    }).addTo(map);
    const first = await fetch("/api/snapshot");
    if (!first.ok) throw Error();
    const value = await first.json();
    value.airports.forEach((airport) => {
      const tip = make("span", "", airport.code + " · " + airport.name);
      L.circleMarker([airport.latitude, airport.longitude], {
        radius: 2.5,
        color: "#687b6d",
        weight: 1,
        fillOpacity: 0.45,
      })
        .bindTooltip(tip)
        .addTo(map);
    });
    apply(value);
    connect();
  } catch {
    $("#feed-note").textContent =
      "No se ha podido iniciar el radar. Comprueba que los servicios estén disponibles.";
  }
}
boot();
