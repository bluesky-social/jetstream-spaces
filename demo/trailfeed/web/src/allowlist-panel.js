import { LitElement, html, nothing } from 'lit';

function shortDID(did) {
  const value = (did || '').replace(/^did:(plc|web):/, '');
  return value.length <= 16 ? value : `${value.slice(0, 8)}…${value.slice(-6)}`;
}

class AllowlistPanel extends LitElement {
  static properties = {
    boot: { attribute: false },
  };

  createRenderRoot() {
    return this;
  }

  confirmRemove(event) {
    if (!window.confirm('Remove this person? They will stop seeing your new activities.')) {
      event.preventDefault();
    }
  }

  render() {
    const boot = this.boot;
    if (!boot || !boot.viewer) return nothing;
    return html`
      <section class="card reader-card">
        <div class="section-heading">
          <h2>People with access</h2>
          <span class="muted small">${boot.members.length} ${boot.members.length === 1 ? 'person' : 'people'}</span>
        </div>
        <p>
          We check who can see your activities whenever someone opens them.
        </p>
        ${boot.ownSpace
          ? html`
              <form method="post" action="/allowlist/add" class="reader-form">
                <input type="hidden" name="csrf" value="${boot.viewer.csrf}">
                <label for="reader">Handle</label>
                <div class="reader-form-row">
                  <input id="reader" type="text" name="reader" required maxlength="2048"
                    autocomplete="off" spellcheck="false" placeholder="alice.example">
                  <button type="submit" class="button button-primary">Allow</button>
                </div>
                <p class="help">People you add can see all your activities. They cannot add activities. You always keep full access.</p>
              </form>
              <details class="explainer">
                <summary>How sharing works</summary>
                <p>If we cannot confirm a removal, we keep blocking that person until you allow them again.</p>
                <p>Removing someone stops them seeing your new activities. It cannot take back activities they already saw.</p>
              </details>
              <div class="reader-list">
                ${boot.members.length === 0
                  ? html`<p class="empty-text">No one else can see your activities yet. Add someone above.</p>`
                  : boot.members.map((member) => html`
                      <div class="reader-row">
                        <div class="reader-identity">
                          <p class="reader-name">
                            ${member.handle ? `@${member.handle}` : shortDID(member.did)}
                          </p>
                          <p class="badges">
                            ${member.read
                              ? html`<span class="badge badge-ok">Can see</span>`
                              : html`<span class="badge">Cannot see</span>`}
                            ${member.write ? html`<span class="badge badge-warn">Can add</span>` : nothing}
                            ${member.denied ? html`<span class="badge badge-danger">Blocked</span>` : nothing}
                          </p>
                          ${member.write
                            ? html`<p class="alert alert-warning">This person can also add activities. Allow them again to make them view-only, or remove their access.</p>`
                            : nothing}
                        </div>
                        <div class="reader-actions">
                          ${member.member
                            ? html`
                                <form method="post" action="/allowlist/remove" @submit=${this.confirmRemove}>
                                  <input type="hidden" name="csrf" value="${boot.viewer.csrf}">
                                  <input type="hidden" name="reader" value="${member.did}">
                                  <button type="submit" class="link-button danger">Remove access</button>
                                </form>
                              `
                            : nothing}
                          ${member.denied
                            ? html`
                                <form method="post" action="/allowlist/add">
                                  <input type="hidden" name="csrf" value="${boot.viewer.csrf}">
                                  <input type="hidden" name="reader" value="${member.did}">
                                  <button type="submit" class="link-button">Allow again</button>
                                </form>
                              `
                            : nothing}
                        </div>
                      </div>
                    `)}
              </div>
            `
          : html`<p>Finish setting up your account before you add people.</p>`}
      </section>
    `;
  }
}

customElements.define('allowlist-panel', AllowlistPanel);
