import { LitElement, html } from 'lit';
import L from 'leaflet';

class TrailMap extends LitElement {
  static properties = {
    points: { attribute: false },
    bounds: { attribute: false },
  };

  createRenderRoot() {
    return this;
  }

  constructor() {
    super();
    this.map = null;
    this.routeLayer = null;
    this._lastPoints = null;
  }

  firstUpdated() {
    this.initMap();
  }

  updated() {
    this.initMap();
  }

  disconnectedCallback() {
    super.disconnectedCallback();
    if (this.map) {
      this.map.remove();
      this.map = null;
      this.routeLayer = null;
      this._lastPoints = null;
    }
  }

  initMap() {
    const container = this.querySelector('.route-map');
    if (!container || !Array.isArray(this.points)) return;
    if (!this.map) {
      this.map = L.map(container, {
        scrollWheelZoom: false,
        zoomControl: true,
        attributionControl: true,
      });
      L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png', {
        maxZoom: 19,
        attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
      }).addTo(this.map);
    }
    if (this._lastPoints === this.points && this.routeLayer) {
      this.map.invalidateSize();
      return;
    }
    this._lastPoints = this.points;
    if (this.routeLayer) {
      this.routeLayer.remove();
      this.routeLayer = null;
    }
    if (this.points.length === 0) return;

    const latLngs = this.points.map((point) => [point.lat, point.lng]);
    this.routeLayer = L.layerGroup().addTo(this.map);
    const segments = [];
    let current = [];
    for (const point of this.points) {
      if (point.break && current.length) {
        segments.push(current);
        current = [];
      }
      current.push([point.lat, point.lng]);
    }
    if (current.length) segments.push(current);
    for (const segment of segments) {
      L.polyline(segment, {
        color: '#0b6b53',
        weight: 4,
        opacity: 0.92,
        lineJoin: 'round',
        lineCap: 'round',
      }).addTo(this.routeLayer);
    }

    const first = latLngs[0];
    const last = latLngs[latLngs.length - 1];
    L.circleMarker(first, {
      radius: 6, color: '#ffffff', weight: 2, fillColor: '#0b6b53', fillOpacity: 1,
    }).addTo(this.routeLayer);
    L.circleMarker(last, {
      radius: 6, color: '#ffffff', weight: 2, fillColor: '#f3b33d', fillOpacity: 1,
    }).addTo(this.routeLayer);

    const bounds = Array.isArray(this.bounds) && this.bounds.length === 2
      ? this.bounds
      : null;
    if (bounds && bounds[0] && bounds[1]) {
      this.map.fitBounds([[bounds[0].lat, bounds[0].lng], [bounds[1].lat, bounds[1].lng]], {
        padding: [22, 22],
        maxZoom: 15,
      });
    } else {
      this.map.fitBounds(latLngs, { padding: [22, 22], maxZoom: 15 });
    }
    requestAnimationFrame(() => this.map && this.map.invalidateSize());
  }

  render() {
    return html`<div class="route-map" role="application" aria-label="Activity route map"></div>`;
  }
}

customElements.define('trail-map', TrailMap);
