package main

import (
	"context"
	"crypto/subtle"
	"html/template"
	"net/http"

	"github.com/gorilla/sessions"
)

var homeTemplate = template.Must(template.New("home").Parse(`<!doctype html><html><head><title>Spaces OAuth provider</title></head><body>
<h1>Spaces OAuth provider</h1><p>This reference provider keeps grants in memory. Restarting requires a new login.</p>
<form method="post" action="/oauth/login"><input type="hidden" name="csrf" value="{{.CSRF}}"><label>Handle or DID <input name="identifier" required></label><button>Log in and grant space read access</button></form>
{{if .LoggedIn}}<form method="post" action="/oauth/logout"><input type="hidden" name="csrf" value="{{.CSRF}}"><button>Log out and remove this grant</button></form>{{end}}
</body></html>`))

func (s *server) cookie(r *http.Request) *sessions.Session {
	cookie, err := s.Cookies.Get(r, "space-provider")
	if err != nil {
		cookie, _ = s.Cookies.New(r, "space-provider")
	}
	return cookie
}

func (s *server) home(w http.ResponseWriter, r *http.Request) {
	cookie := s.cookie(r)
	csrf, _ := cookie.Values["csrf"].(string)
	if csrf == "" {
		csrf = randomID()
		cookie.Values["csrf"] = csrf
	}
	if err := cookie.Save(r, w); err != nil {
		http.Error(w, "cannot save browser session", 500)
		return
	}
	id, _ := cookie.Values["grant_id"].(string)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	homeTemplate.Execute(w, struct {
		CSRF     string
		LoggedIn bool
	}{csrf, id != ""})
}

func (s *server) validForm(w http.ResponseWriter, r *http.Request, cookie *sessions.Session) bool {
	if origin := r.Header.Get("Origin"); origin != "" && origin != s.Root {
		http.Error(w, "foreign origin", http.StatusForbidden)
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	if err := r.ParseForm(); err != nil {
		http.Error(w, "invalid form", 400)
		return false
	}
	csrf, _ := cookie.Values["csrf"].(string)
	if csrf == "" || subtle.ConstantTimeCompare([]byte(csrf), []byte(r.PostFormValue("csrf"))) != 1 {
		http.Error(w, "invalid CSRF token", http.StatusForbidden)
		return false
	}
	return true
}

func (s *server) login(w http.ResponseWriter, r *http.Request) {
	cookie := s.cookie(r)
	if !s.validForm(w, r, cookie) {
		return
	}
	var state string
	ctx := context.WithValue(r.Context(), flowStateKey{}, &state)
	redirect, err := s.OAuth.StartAuthFlow(ctx, r.PostFormValue("identifier"))
	if err != nil {
		http.Error(w, "OAuth login could not be started", http.StatusBadGateway)
		return
	}
	cookie.Values["oauth_state"] = state
	if err := cookie.Save(r, w); err != nil {
		http.Error(w, "cannot save browser session", 500)
		return
	}
	http.Redirect(w, r, redirect, http.StatusSeeOther)
}

func (s *server) callback(w http.ResponseWriter, r *http.Request) {
	cookie := s.cookie(r)
	state, _ := cookie.Values["oauth_state"].(string)
	if state == "" || subtle.ConstantTimeCompare([]byte(state), []byte(r.URL.Query().Get("state"))) != 1 {
		http.Error(w, "invalid OAuth state", 400)
		return
	}
	data, err := s.OAuth.ProcessCallback(r.Context(), r.URL.Query())
	delete(cookie.Values, "oauth_state")
	if err != nil {
		cookie.Save(r, w)
		http.Error(w, "OAuth callback failed", http.StatusBadGateway)
		return
	}
	cookie.Values["grant_id"] = s.addGrant(*data)
	cookie.Values["csrf"] = randomID()
	if err := cookie.Save(r, w); err != nil {
		http.Error(w, "cannot save browser session", 500)
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (s *server) logout(w http.ResponseWriter, r *http.Request) {
	cookie := s.cookie(r)
	if !s.validForm(w, r, cookie) {
		return
	}
	id, _ := cookie.Values["grant_id"].(string)
	s.mu.Lock()
	g, exists := s.Grants[id]
	delete(s.Grants, id)
	s.version++
	s.mu.Unlock()
	// Grant deletion/version fencing precedes the network operation, so an
	// in-flight delegation cannot be returned after this logout took effect.
	var failed bool
	if exists {
		failed = s.OAuth.Logout(r.Context(), g.DID, g.SessionID) != nil
	}
	cookie.Options.MaxAge = -1
	if err := cookie.Save(r, w); err != nil {
		http.Error(w, "cannot clear browser session", 500)
		return
	}
	if failed {
		http.Error(w, "local grant removed; upstream revocation failed", http.StatusBadGateway)
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (s *server) metadata(w http.ResponseWriter, r *http.Request) {
	meta := s.OAuth.Config.ClientMetadata()
	if s.OAuth.Config.IsConfidential() {
		jwks := s.Root + "/oauth/jwks.json"
		meta.JWKSURI = &jwks
	}
	writeJSON(w, http.StatusOK, meta)
}
