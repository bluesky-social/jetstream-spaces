import { LitElement, html, nothing } from 'lit';
import './activity-card.js';
import './allowlist-panel.js';

function readBootstrap() {
  const node = document.getElementById('trail-bootstrap');
  if (!node) return null;
  const raw = node.content ? node.content.textContent : node.textContent;
  try {
    return JSON.parse(raw || '{}');
  } catch {
    return null;
  }
}

function shortDID(did) {
  const value = (did || '').replace(/^did:(plc|web):/, '');
  return value.length <= 16 ? value : `${value.slice(0, 8)}…${value.slice(-6)}`;
}

function authorName(space) {
  return space && space.handle ? `@${space.handle}` : shortDID(space ? space.owner : '');
}

class TrailApp extends LitElement {
  static properties = {
    boot: { state: true },
  };

  createRenderRoot() {
    return this;
  }

  connectedCallback() {
    super.connectedCallback();
    this.boot = readBootstrap();
  }

  renderBrand() {
    return html`
      <a class="brand" href="/">
        <img class="brand-mark" src="/logo.svg" alt="" width="30" height="30">
        <span class="brand-name">trails</span>
      </a>
    `;
  }

  renderTopbar(boot) {
    const viewer = boot.viewer;
    return html`
      <header class="topbar">
        <div class="topbar-inner">
          ${this.renderBrand()}
          <nav class="topnav" aria-label="Account">
            ${viewer
              ? html`
                  <span class="signed-in">
                    Signed in as
                    ${boot.ownSpace && viewer.handle
                      ? html`<a href="/authors/${viewer.did}">@${viewer.handle}</a>`
                      : html`<span>${viewer.handle ? `@${viewer.handle}` : shortDID(viewer.did)}</span>`}
                  </span>
                  <form method="post" action="/logout" class="inline-form">
                    <input type="hidden" name="csrf" value="${viewer.csrf}">
                    <button type="submit" class="link-button">Sign out</button>
                  </form>
                `
              : html`<a class="topbar-button" href="/login">Sign in</a>`}
          </nav>
        </div>
      </header>
    `;
  }

  renderTabs(boot) {
    if (!boot.viewer) return nothing;
    const page = boot.page;
    return html`
      <nav class="tabs" aria-label="Sections">
        <a href="/" class="${page === 'feed' ? 'current' : ''}">Feed</a>
        ${boot.ownSpace
          ? html`<a href="/authors/${boot.viewer.did}" class="${page === 'author' && boot.author && boot.author.owner === boot.viewer.did ? 'current' : ''}">My activities</a>`
          : nothing}
        <a href="/allowlist" class="${page === 'allowlist' ? 'current' : ''}">Who can see</a>
      </nav>
    `;
  }

  renderAlerts(boot) {
    return html`
      ${boot.sync && boot.sync.error
        ? html`<div class="alert alert-warning" role="status">${boot.sync.error}</div>`
        : nothing}
      ${boot.warning ? html`<div class="alert alert-warning" role="status">${boot.warning}</div>` : nothing}
      ${boot.message
        ? html`<div class="alert alert-${boot.messageKind || 'info'}" role="status">${boot.message}</div>`
        : nothing}
      ${boot.rebuilding
        ? html`<div class="alert alert-info" role="status"><strong>Updating activities.</strong> The feed is paused while we catch up on new activities. You can still add activities.</div>`
        : nothing}
    `;
  }

  renderWelcome() {
    return html`
      <section class="card welcome">
        <p class="eyebrow">Private activities, shared by choice</p>
        <h2>Your trails. Your people.</h2>
        <p class="lead">
          Sign in to share your rides, runs, and hikes with the people you choose.
          Your feed shows your activities and the activities your friends share with you.
        </p>
        <p><a class="button button-primary" href="/login">Sign in</a></p>
        <ul class="plain-list">
          <li>You choose who can see your activities.</li>
          <li>Your activities are stored privately in your account.</li>
          <li>You control who can see your activities. The service can read them; this is not end-to-end encryption.</li>
        </ul>
      </section>
    `;
  }

  renderSetup(boot) {
    if (boot.ownSpace) return nothing;
    if (boot.spaceDeleted) {
      return html`
        <section class="card notice-card">
          <h2>Your activity data was permanently deleted</h2>
          <p>It cannot be restored. You can still see activities that other people share with you.</p>
        </section>
      `;
    }
    return html`
      <section class="card setup">
        <h2>Set up your account</h2>
        <p>Your account holds your activities. Only you can add activities, and you choose who can see them.</p>
        <form method="post" action="/setup">
          <input type="hidden" name="csrf" value="${boot.viewer.csrf}">
          <button type="submit" class="button button-primary">Finish setup</button>
        </form>
      </section>
    `;
  }

  renderAddActivity(boot) {
    if (boot.page !== 'add' || !boot.ownSpace) return nothing;
    return html`
      <section class="card composer">
        <div class="section-heading">
          <h2>New activity</h2>
          <a class="link-button" href="/">Cancel</a>
        </div>
        <p class="muted small">GPX, TCX, or FIT up to ${Math.floor(boot.maxUploadBytes / (1024 * 1024))} MB.</p>
        <form method="post" action="/activities" enctype="multipart/form-data" class="upload-form">
          <input type="hidden" name="csrf" value="${boot.viewer.csrf}">
          <div class="field">
            <label for="route">Route file</label>
            <input id="route" type="file" name="route" required
              accept=".gpx,.tcx,.fit,application/gpx+xml,application/vnd.garmin.tcx+xml,application/vnd.ant.fit">
            <p class="help">We read the distance, time, and elevation from the file.</p>
          </div>
          <div class="field-row">
            <div class="field grow">
              <label for="title">Title</label>
              <input id="title" type="text" name="title" required maxlength="120" autocomplete="off" placeholder="Morning ridge loop">
            </div>
            <div class="field">
              <label for="sport">Activity</label>
              <select id="sport" name="sport">
                ${(boot.sports || []).map((sport) => html`<option value="${sport}">${sport[0].toUpperCase() + sport.slice(1)}</option>`)}
              </select>
            </div>
          </div>
          <div class="field">
            <label for="description">Notes <span class="muted">(optional)</span></label>
            <textarea id="description" name="description" maxlength="500" rows="2" placeholder="Conditions, route notes, how it felt"></textarea>
          </div>
          <div class="composer-actions">
            <p class="help">Only the people you choose can see this activity.</p>
            <button type="submit" class="button button-primary">Share activity</button>
          </div>
        </form>
      </section>
    `;
  }

  renderPageAction(boot) {
    if (!boot.viewer) return nothing;
    if (boot.page === 'feed' && boot.ownSpace && !boot.rebuilding) {
      return html`<a class="button button-primary" href="/add">Add activity</a>`;
    }
    if (boot.page === 'add') {
      return html`<a class="button" href="/">Back to feed</a>`;
    }
    return nothing;
  }

  renderFeed(boot) {
    if (boot.rebuilding) return nothing;
    if (!boot.activities || boot.activities.length === 0) {
      return html`
        <section class="card empty-state">
          <h2>No activities yet</h2>
          <p>${boot.ownSpace
            ? 'Add your first activity to start your feed. Activities from people who share with you will appear here too.'
            : 'Activities from people who share with you will appear here.'}</p>
        </section>
      `;
    }
    return html`
      <section class="feed" aria-label="Feed">
        ${boot.activities.map((activity) => html`
          <activity-card .activity=${activity} .csrf=${boot.viewer.csrf} .canCheer=${!!boot.ownSpace}></activity-card>
        `)}
      </section>
    `;
  }

  renderAuthor(boot) {
    if (!boot.author) return nothing;
    return html`
      <div class="author-head">
        <div>
          <p class="eyebrow">Activities from</p>
          <h2>${authorName(boot.author)}</h2>
        </div>
      </div>
      ${this.renderFeed(boot)}
    `;
  }

  renderSidebar(boot) {
    const people = boot.viewer
      ? (boot.spaces || []).filter((space) => space.owner !== boot.viewer.did)
      : [];
    return html`
      <aside class="sidebar" aria-label="Sidebar">
        ${boot.viewer
          ? html`
              <section class="side-card">
                <h2>Updates</h2>
                <p class="status-line">
                  <span class="status-dot ${boot.sync && boot.sync.connected ? 'connected' : ''}" aria-hidden="true"></span>
                  ${boot.sync && boot.sync.connected ? 'Connected' : 'Waiting to connect'}
                </p>
                <p class="small">New activities appear here automatically. Reload if you do not see them.</p>
              </section>
              ${people.length
                ? html`
                    <section class="side-card">
                      <h2>People sharing with you</h2>
                      <ul class="side-list">
                        ${people.map((space) => html`
                          <li><a href="/authors/${space.owner}">${authorName(space)}</a></li>
                        `)}
                      </ul>
                    </section>
                  `
                : nothing}
            `
          : nothing}
        <section class="side-card">
          <h2>Maps</h2>
          <p class="small">Maps are provided by OpenStreetMap.</p>
        </section>
        <section class="side-card">
          <h2>Privacy</h2>
          <p class="small">You control who can see your activities. This app can read them, and it is not end-to-end encryption.</p>
        </section>
      </aside>
    `;
  }

  render() {
    const boot = this.boot;
    if (!boot) {
      return html`
        <main class="error-card">
          <h1>The page could not start</h1>
          <p>Reload the page to try again.</p>
          <p><a class="button" href="/">Reload</a></p>
        </main>
      `;
    }
    return html`
      ${this.renderTopbar(boot)}
      <div class="layout">
        <main id="main" class="main-column">
          ${this.renderTabs(boot)}
          <div class="page-heading">
            <div class="page-heading-copy">
              <h1>${boot.title}</h1>
              ${boot.page === 'allowlist'
                ? html`<p class="page-subtitle">Choose who can see your activities.</p>`
                : boot.page === 'feed' && boot.viewer
                  ? html`<p class="page-subtitle">Your activities and activities from people who share with you.</p>`
                  : boot.page === 'add'
                    ? html`<p class="page-subtitle">Share a ride, run, or hike from a GPX, TCX, or FIT file.</p>`
                    : nothing}
            </div>
            ${this.renderPageAction(boot)}
          </div>
          ${this.renderAlerts(boot)}
          ${!boot.viewer
            ? this.renderWelcome()
            : html`
                ${this.renderSetup(boot)}
                ${boot.page === 'allowlist'
                  ? html`<allowlist-panel .boot=${boot}></allowlist-panel>`
                  : boot.page === 'author'
                    ? this.renderAuthor(boot)
                    : boot.page === 'add'
                      ? this.renderAddActivity(boot)
                      : this.renderFeed(boot)}
              `}
        </main>
        ${this.renderSidebar(boot)}
      </div>
      <footer class="footer">
        <p>Trails · Private activities, shared only with the people you choose.</p>
      </footer>
    `;
  }
}

customElements.define('trail-app', TrailApp);
