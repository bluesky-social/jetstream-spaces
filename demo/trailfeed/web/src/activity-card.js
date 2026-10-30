import { LitElement, html, nothing } from 'lit';
import './trail-map.js';

function pad(value) {
  return String(value).padStart(2, '0');
}

function durationText(seconds) {
  const total = Math.max(0, Math.round(Number(seconds) || 0));
  const hours = Math.floor(total / 3600);
  const minutes = Math.floor((total % 3600) / 60);
  const secs = total % 60;
  if (hours > 0) return `${hours}:${pad(minutes)}:${pad(secs)}`;
  return `${minutes}:${pad(secs)}`;
}

function distanceText(meters) {
  const value = Number(meters) || 0;
  if (value < 1000) return `${Math.round(value)} m`;
  return `${(value / 1000).toFixed(2)} km`;
}

function elevationText(meters) {
  return `${Math.round(Number(meters) || 0)} m`;
}

function speedText(meters, seconds) {
  const distance = Number(meters) || 0;
  const duration = Number(seconds) || 0;
  if (distance <= 0 || duration <= 0) return '—';
  const kmh = (distance / 1000) / (duration / 3600);
  return `${kmh.toFixed(1)} km/h`;
}

function paceText(meters, seconds) {
  const distance = Number(meters) || 0;
  const duration = Number(seconds) || 0;
  if (distance <= 0 || duration <= 0) return '—';
  let secondsPerKm = Math.round(duration / (distance / 1000));
  const minutes = Math.floor(secondsPerKm / 60);
  secondsPerKm %= 60;
  return `${minutes}:${pad(secondsPerKm)} /km`;
}

function dateText(raw) {
  const date = new Date(raw);
  if (Number.isNaN(date.getTime())) return raw || '';
  return date.toLocaleString(undefined, {
    weekday: 'short', day: 'numeric', month: 'short',
    hour: '2-digit', minute: '2-digit',
  });
}

function sportLabel(sport) {
  return (sport || 'activity').replace(/^./, (letter) => letter.toUpperCase());
}

class ActivityCard extends LitElement {
  static properties = {
    activity: { attribute: false },
    csrf: { attribute: false },
    canCheer: { attribute: false },
    route: { state: true },
    loading: { state: true },
    error: { state: true },
  };

  createRenderRoot() {
    return this;
  }

  constructor() {
    super();
    this.route = null;
    this.loading = true;
    this.error = '';
    this._requested = false;
    this._observer = null;
  }

  connectedCallback() {
    super.connectedCallback();
    this.updateComplete.then(() => {
      if (!this.isConnected) return;
      if (!('IntersectionObserver' in window)) {
        this.loadRoute();
        return;
      }
      this._observer = new IntersectionObserver((entries) => {
        if (!entries.some((entry) => entry.isIntersecting)) return;
        this._observer?.disconnect();
        this._observer = null;
        this.loadRoute();
      }, { rootMargin: '300px' });
      this._observer.observe(this);
    });
  }

  disconnectedCallback() {
    super.disconnectedCallback();
    this._observer?.disconnect();
    this._observer = null;
  }

  async loadRoute() {
    if (this._requested || !this.activity?.routeUrl) return;
    this._requested = true;
    this.loading = true;
    this.error = '';
    try {
      const response = await fetch(this.activity.routeUrl, {
        credentials: 'same-origin',
        headers: { Accept: 'application/json' },
      });
      if (!response.ok) {
        const message = response.status === 401
          ? 'Sign in again to view the map.'
          : response.status === 404
            ? 'This activity is no longer available.'
            : 'The route could not be loaded. Try again.';
        throw new Error(message);
      }
      this.route = await response.json();
    } catch (err) {
      this.error = err instanceof Error ? err.message : 'The route could not be loaded.';
    } finally {
      this.loading = false;
    }
  }

  retryRoute() {
    this._requested = false;
    this.loadRoute();
  }

  confirmDelete(event) {
    if (!window.confirm('Delete this activity? This cannot be undone.')) {
      event.preventDefault();
    }
  }

  renderMapArea() {
    if (this.loading) {
      return html`<div class="map-placeholder" role="status">Loading route…</div>`;
    }
    if (this.error) {
      return html`
        <div class="map-placeholder map-error" role="status">
          <span>${this.error}</span>
          <button type="button" class="link-button" @click=${() => this.retryRoute()}>Try again</button>
        </div>
      `;
    }
    if (!this.route) return nothing;
    if (!this.route.points || this.route.points.length === 0) {
      return html`<div class="map-placeholder" role="status">No GPS track for this activity.</div>`;
    }
    return html`
      <div class="map-wrap">
        <trail-map .points=${this.route.points} .bounds=${this.route.bounds}></trail-map>
        <p class="map-caption">
          <span>
            ${this.route.pointCount > this.route.points.length
              ? `Showing ${this.route.points.length.toLocaleString()} of ${this.route.pointCount.toLocaleString()} track points.`
              : `${this.route.points.length.toLocaleString()} track points.`}
          </span>
        </p>
      </div>
    `;
  }

  renderFooter(activity) {
    const count = Math.max(0, Number(activity.cheerCount) || 0);
    const countText = count === 0 ? 'No cheers yet' : count === 1 ? '1 cheer' : `${count} cheers`;
    return html`
      <footer class="activity-foot">
        <div class="cheer-summary">
          <span class="cheer-count">${countText}</span>
          ${activity.own ? html`<span class="muted small">Your activity</span>` : nothing}
        </div>
        ${activity.own
          ? html`
              <form method="post" action="/activities/delete" class="inline-form" @submit=${this.confirmDelete}>
                <input type="hidden" name="csrf" value="${this.csrf}">
                <input type="hidden" name="rkey" value="${activity.rkey}">
                <button type="submit" class="link-button danger">Delete</button>
              </form>
            `
          : this.canCheer
            ? html`
                <form method="post" action="/cheers" class="inline-form">
                  <input type="hidden" name="csrf" value="${this.csrf}">
                  <input type="hidden" name="space" value="${activity.space}">
                  <input type="hidden" name="did" value="${activity.did}">
                  <input type="hidden" name="rkey" value="${activity.rkey}">
                  <input type="hidden" name="action" value="${activity.cheered ? 'remove' : 'add'}">
                  <button type="submit" class="cheer-button ${activity.cheered ? 'cheered' : ''}"
                    aria-pressed="${activity.cheered ? 'true' : 'false'}"
                    title="${activity.cheered ? 'Remove your cheer' : 'Cheer this activity'}">
                    ${activity.cheered ? 'Cheered' : 'Cheer'}
                  </button>
                </form>
              `
            : html`<span class="muted small">Finish setting up your account to cheer.</span>`}
      </footer>
    `;
  }

  render() {
    const activity = this.activity;
    if (!activity) return nothing;
    const rawAuthor = (activity.did || '').replace(/^did:(plc|web):/, '');
    const author = activity.handle
      ? `@${activity.handle}`
      : rawAuthor.length <= 16 ? rawAuthor : `${rawAuthor.slice(0, 8)}…${rawAuthor.slice(-6)}`;
    return html`
      <article class="activity-card">
        <header class="activity-head">
          <div class="activity-author">
            <a href="/authors/${activity.did}">${author}</a>
            <span class="sport-badge sport-${activity.sport}">${sportLabel(activity.sport)}</span>
          </div>
          <time datetime="${activity.startedAt}">${dateText(activity.startedAt)}</time>
        </header>
        <h2 class="activity-title">${activity.title}</h2>
        ${activity.description ? html`<p class="activity-description">${activity.description}</p>` : nothing}
        <dl class="stats">
          <div><dt>Distance</dt><dd>${distanceText(activity.distanceMeters)}</dd></div>
          <div><dt>Time</dt><dd>${durationText(activity.durationSeconds)}</dd></div>
          <div><dt>Elevation</dt><dd>${elevationText(activity.elevationGainMeters)}</dd></div>
          <div><dt>Avg speed</dt><dd>${speedText(activity.distanceMeters, activity.durationSeconds)}</dd></div>
          <div><dt>Pace</dt><dd>${paceText(activity.distanceMeters, activity.durationSeconds)}</dd></div>
        </dl>
        ${this.renderMapArea()}
        ${this.renderFooter(activity)}
      </article>
    `;
  }
}

customElements.define('activity-card', ActivityCard);
