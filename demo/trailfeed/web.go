package main

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

//go:embed templates/*.html lexicons/*.json static/*
var webFiles embed.FS

var webTemplates = template.Must(template.New("app.html").ParseFS(webFiles, "templates/*.html"))

const pageCSP = "default-src 'none'; img-src 'self' data: https://tile.openstreetmap.org; style-src 'self'; script-src 'self'; connect-src 'self'; font-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'"

type spaceView struct {
	Space  string `json:"space"`
	Owner  string `json:"owner"`
	Handle string `json:"handle,omitempty"`
}

type viewerView struct {
	DID    string `json:"did"`
	Handle string `json:"handle,omitempty"`
	CSRF   string `json:"csrf"`
}

type activityView struct {
	Space               string  `json:"space"`
	DID                 string  `json:"did"`
	Rkey                string  `json:"rkey"`
	Handle              string  `json:"handle,omitempty"`
	Title               string  `json:"title"`
	Sport               string  `json:"sport"`
	Description         string  `json:"description,omitempty"`
	StartedAt           string  `json:"startedAt"`
	DurationSeconds     int64   `json:"durationSeconds"`
	DistanceMeters      float64 `json:"distanceMeters"`
	ElevationGainMeters float64 `json:"elevationGainMeters"`
	CheerCount          int     `json:"cheerCount"`
	Cheered             bool    `json:"cheered"`
	Own                 bool    `json:"own"`
	RouteURL            string  `json:"routeUrl"`
}

type memberView struct {
	DID    string `json:"did"`
	Handle string `json:"handle,omitempty"`
	Read   bool   `json:"read"`
	Write  bool   `json:"write"`
	Denied bool   `json:"denied"`
	Member bool   `json:"member"`
}

type syncView struct {
	Connected bool   `json:"connected"`
	Error     string `json:"error,omitempty"`
}

type bootstrap struct {
	Page           string         `json:"page"`
	Title          string         `json:"title"`
	Viewer         *viewerView    `json:"viewer,omitempty"`
	OwnSpace       *spaceView     `json:"ownSpace,omitempty"`
	SpaceDeleted   bool           `json:"spaceDeleted"`
	Spaces         []spaceView    `json:"spaces"`
	Activities     []activityView `json:"activities"`
	Members        []memberView   `json:"members"`
	Author         *spaceView     `json:"author,omitempty"`
	Sync           syncView       `json:"sync"`
	Rebuilding     bool           `json:"rebuilding"`
	Warning        string         `json:"warning,omitempty"`
	Message        string         `json:"message,omitempty"`
	MessageKind    string         `json:"messageKind,omitempty"`
	MaxUploadBytes int64          `json:"maxUploadBytes"`
	Sports         []string       `json:"sports"`
}

type appShell struct {
	Title     string
	Bootstrap string
}

func webHeaders(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Vary", "Cookie")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", pageCSP)
}

func serveWebAsset(w http.ResponseWriter, name, contentType string) {
	data, err := webFiles.ReadFile(name)
	if err != nil {
		webError(w, "We could not load the page files.", http.StatusInternalServerError)
		return
	}
	webHeaders(w)
	w.Header().Set("Content-Type", contentType)
	_, _ = w.Write(data)
}

func errorTitle(status int) string {
	switch status {
	case http.StatusBadRequest:
		return "Check the request"
	case http.StatusUnauthorized:
		return "Sign in required"
	case http.StatusForbidden:
		return "That action was blocked"
	case http.StatusNotFound:
		return "Page not found"
	case http.StatusConflict:
		return "That is not possible right now"
	case http.StatusBadGateway, http.StatusServiceUnavailable:
		return "Temporarily unavailable"
	default:
		return "Something went wrong"
	}
}

func webError(w http.ResponseWriter, message string, status int) {
	var buffer bytes.Buffer
	data := struct {
		Title     string
		Message   string
		Status    string
		ShowLogin bool
	}{
		Title:     errorTitle(status),
		Message:   message,
		Status:    fmt.Sprintf("%d %s", status, http.StatusText(status)),
		ShowLogin: status == http.StatusUnauthorized,
	}
	if err := webTemplates.ExecuteTemplate(&buffer, "error.html", data); err != nil {
		webHeaders(w)
		http.Error(w, message, status)
		return
	}
	webHeaders(w)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(buffer.Bytes())
}

func (a *App) renderWeb(w http.ResponseWriter, page bootstrap) {
	data, err := json.Marshal(page)
	if err != nil {
		webError(w, "We could not show this page. Reload the page to try again.", http.StatusInternalServerError)
		return
	}
	var buffer bytes.Buffer
	// json.Marshal escapes '<', '>', and '&', so the JSON cannot close its
	// script element or inject markup.
	if err := webTemplates.ExecuteTemplate(&buffer, "app.html", appShell{Title: page.Title, Bootstrap: string(data)}); err != nil {
		webError(w, "We could not show this page. Reload the page to try again.", http.StatusInternalServerError)
		return
	}
	webHeaders(w)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(buffer.Bytes())
}

func (a *App) registerWeb(mux *http.ServeMux) {
	mux.HandleFunc("GET /{$}", a.showFeed)
	mux.HandleFunc("GET /authors/{did}", a.showAuthor)
	mux.HandleFunc("GET /add", a.showAddActivity)
	mux.HandleFunc("GET /allowlist", a.showAllowlist)
	mux.HandleFunc("GET /routes", a.showRoute)
	mux.HandleFunc("GET /app.css", func(w http.ResponseWriter, _ *http.Request) {
		serveWebAsset(w, "static/app.css", "text/css; charset=utf-8")
	})
	mux.HandleFunc("GET /app.js", func(w http.ResponseWriter, _ *http.Request) {
		serveWebAsset(w, "static/app.js", "text/javascript; charset=utf-8")
	})
	mux.HandleFunc("GET /logo.svg", func(w http.ResponseWriter, _ *http.Request) {
		serveWebAsset(w, "static/logo.svg", "image/svg+xml")
	})
	mux.HandleFunc("POST /setup", a.createSpace)
	mux.HandleFunc("POST /activities", a.createActivityForm)
	mux.HandleFunc("POST /activities/delete", a.deleteActivityForm)
	mux.HandleFunc("POST /cheers", a.cheerActivityForm)
	mux.HandleFunc("POST /allowlist/add", a.addReader)
	mux.HandleFunc("POST /allowlist/remove", a.removeReader)
	mux.HandleFunc("GET /lexicons/{file}", a.serveLexicon)
	mux.HandleFunc("/", a.showNotFound)
}

func (a *App) showNotFound(w http.ResponseWriter, _ *http.Request) {
	webError(w, "The page you asked for is not here. Check the address or return to the feed.", http.StatusNotFound)
}

// Callers own policyMu. Neither this helper nor auth's requireCSRF takes it.
func (a *App) requireWebMutation(w http.ResponseWriter, r *http.Request) (*Viewer, *atclient.APIClient, bool) {
	webHeaders(w)
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	if err := r.ParseForm(); err != nil {
		webError(w, "That request could not be read. Try again.", http.StatusBadRequest)
		return nil, nil, false
	}
	for _, values := range r.PostForm {
		if len(values) != 1 {
			webError(w, "Something in the form was not valid. Reload and try again.", http.StatusBadRequest)
			return nil, nil, false
		}
	}
	viewer, err := a.currentViewer(r)
	if err != nil {
		webError(w, "We could not confirm your sign-in. Try again.", http.StatusServiceUnavailable)
		return nil, nil, false
	}
	if viewer == nil {
		webError(w, "Sign in before you make changes.", http.StatusUnauthorized)
		return nil, nil, false
	}
	if !a.requireCSRF(w, r, viewer) {
		return nil, nil, false
	}
	session, _, err := a.viewerSession(r.Context(), viewer)
	if err != nil {
		webError(w, "Sign in again before you make changes.", http.StatusUnauthorized)
		return nil, nil, false
	}
	api := session.APIClient()
	api.Client = a.client
	return viewer, api, true
}

func (a *App) webViewer(w http.ResponseWriter, r *http.Request) (*Viewer, Grant, bool) {
	viewer, err := a.currentViewer(r)
	if err != nil {
		webError(w, "We could not confirm your sign-in. Try again.", http.StatusServiceUnavailable)
		return nil, Grant{}, false
	}
	if viewer == nil {
		return nil, Grant{}, true
	}
	_, grant, err := a.viewerSession(r.Context(), viewer)
	if err != nil {
		webError(w, "Sign in again to see activities.", http.StatusUnauthorized)
		return nil, Grant{}, false
	}
	return viewer, grant, true
}

func (a *App) newWebPage(r *http.Request, viewer *Viewer, title, pageName string) (bootstrap, error) {
	a.syncMu.RLock()
	status := a.syncState
	a.syncMu.RUnlock()
	rebuilding, err := a.projectionRebuilding(r.Context())
	if err != nil {
		return bootstrap{}, err
	}
	page := bootstrap{
		Page: pageName, Title: title, Sync: syncView{Connected: status.Connected, Error: status.Error},
		Rebuilding: rebuilding, MaxUploadBytes: maxRouteBytes,
		Spaces: []spaceView{}, Activities: []activityView{}, Members: []memberView{},
		Sports: []string{"run", "ride", "hike", "walk", "swim", "workout", "other"},
	}
	if viewer != nil {
		page.Viewer = &viewerView{DID: viewer.DID, Handle: viewer.Handle, CSRF: viewer.CSRF}
		space, err := a.ownSpace(r.Context(), viewer.DID)
		if err != nil && !isMissingSpace(err) {
			return page, err
		}
		if err == nil {
			page.OwnSpace = &spaceView{Space: space.Space, Owner: space.Owner, Handle: space.Handle}
		}
		if page.OwnSpace == nil {
			page.SpaceDeleted, err = a.ownSpaceDeleted(r.Context(), viewer.DID)
			if err != nil {
				return page, err
			}
		}
	}
	switch r.URL.Query().Get("notice") {
	case "uploaded":
		page.Message = "Your activity was added. It will appear in your feed in a moment."
		page.MessageKind = "info"
	case "deleted":
		page.Message = "Your activity was deleted. The feed will update in a moment."
		page.MessageKind = "info"
	case "sharing":
		page.Message = "Sharing settings updated."
		page.MessageKind = "info"
	case "cheered":
		page.Message = "Cheer sent."
		page.MessageKind = "info"
	case "uncheered":
		page.Message = "Cheer removed."
		page.MessageKind = "info"
	case "ready":
		page.Message = "You're all set."
		page.MessageKind = "info"
	case "setup-error":
		page.Message = "We could not finish setting up your account automatically. Try again below."
		page.MessageKind = "warning"
	}
	return page, nil
}

func (a *App) allWebSpaces(ctx context.Context) ([]ManagedSpace, error) {
	rows, err := a.store.DB.QueryContext(ctx, `SELECT s.space,s.owner,s.handle FROM spaces s
		LEFT JOIN author_state a ON a.did=s.owner
		WHERE COALESCE(a.active,1)=1 AND COALESCE(a.deleted,0)=0
		ORDER BY s.space`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }() // Iteration errors are reported by rows.Err.
	var spaces []ManagedSpace
	for rows.Next() {
		var space ManagedSpace
		if err := rows.Scan(&space.Space, &space.Owner, &space.Handle); err != nil {
			return nil, err
		}
		spaces = append(spaces, space)
	}
	return spaces, rows.Err()
}

func routeURL(space, did, rkey string) string {
	values := url.Values{"space": {space}, "did": {did}, "rkey": {rkey}}
	return "/routes?" + values.Encode()
}

func (a *App) archivedActivities(ctx context.Context, space ManagedSpace, viewer *Viewer) ([]activityView, error) {
	viewerDID := ""
	if viewer != nil {
		viewerDID = viewer.DID
	}
	rows, err := a.store.DB.QueryContext(ctx, `SELECT a.space,a.did,a.rkey,a.title,a.sport,a.description,a.started_at,
		a.duration_seconds,a.distance_meters,a.elevation_gain_meters,
		(SELECT COUNT(DISTINCT c.did) FROM cheers c JOIN author_state ca ON ca.did=c.did AND ca.active=1 AND ca.deleted=0
		 WHERE c.subject_space=a.space AND c.subject_did=a.did AND c.subject_collection=a.collection
		 AND c.subject_rkey=a.rkey AND c.did<>a.did) AS cheer_count,
		EXISTS(SELECT 1 FROM cheers c WHERE c.subject_space=a.space AND c.subject_did=a.did
		 AND c.subject_collection=a.collection AND c.subject_rkey=a.rkey AND c.did=?) AS cheered
		FROM activities a JOIN author_state s ON s.did=a.did
		WHERE a.space=? AND a.did=? AND a.collection=? AND s.active=1 AND s.deleted=0
		AND (SELECT rebuild_at FROM checkpoint WHERE id=1)=0
		ORDER BY a.started_at DESC,a.rkey DESC LIMIT 100`, viewerDID, space.Space, space.Owner, a.cfg.ActivityCollection)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }() // Iteration errors are reported by rows.Err.
	var activities []activityView
	for rows.Next() {
		activity := activityView{Handle: space.Handle, Own: viewer != nil && viewer.DID == space.Owner}
		if err := rows.Scan(&activity.Space, &activity.DID, &activity.Rkey, &activity.Title, &activity.Sport,
			&activity.Description, &activity.StartedAt, &activity.DurationSeconds, &activity.DistanceMeters,
			&activity.ElevationGainMeters, &activity.CheerCount, &activity.Cheered); err != nil {
			return nil, err
		}
		activity.RouteURL = routeURL(activity.Space, activity.DID, activity.Rkey)
		activities = append(activities, activity)
	}
	return activities, rows.Err()
}

func (a *App) webGrantCurrent(w http.ResponseWriter, r *http.Request, viewer *Viewer, grant Grant) bool {
	if viewer == nil {
		return true
	}
	current, err := a.store.GrantCurrent(r.Context(), grant)
	if err != nil || !current {
		webError(w, "Sign in again to see activities.", http.StatusUnauthorized)
		return false
	}
	return true
}

func (a *App) showFeed(w http.ResponseWriter, r *http.Request) {
	a.policyMu.RLock()
	defer a.policyMu.RUnlock()
	viewer, grant, ok := a.webViewer(w, r)
	if !ok {
		return
	}
	page, err := a.newWebPage(r, viewer, "Feed", "feed")
	if err != nil {
		webError(w, "We could not load activities. Try again.", http.StatusServiceUnavailable)
		return
	}
	if viewer == nil {
		page.Title = "Private activities"
		a.renderWeb(w, page)
		return
	}
	if page.Rebuilding {
		if a.webGrantCurrent(w, r, viewer, grant) {
			a.renderWeb(w, page)
		}
		return
	}
	spaces, err := a.allWebSpaces(r.Context())
	if err != nil {
		webError(w, "We could not load activities. Try again.", http.StatusServiceUnavailable)
		return
	}
	for _, space := range spaces {
		allowed, err := a.canRead(r.Context(), viewer, space)
		if err != nil {
			page.Warning = "We could not check who can see some activities, so we hid them. Reload to try again."
			continue
		}
		if !allowed {
			continue
		}
		activities, err := a.archivedActivities(r.Context(), space, viewer)
		if err != nil {
			webError(w, "We could not load activities. Try again.", http.StatusServiceUnavailable)
			return
		}
		page.Spaces = append(page.Spaces, spaceView(space))
		page.Activities = append(page.Activities, activities...)
	}
	sort.Slice(page.Activities, func(i, j int) bool {
		if page.Activities[i].StartedAt != page.Activities[j].StartedAt {
			return page.Activities[i].StartedAt > page.Activities[j].StartedAt
		}
		if page.Activities[i].Space != page.Activities[j].Space {
			return page.Activities[i].Space < page.Activities[j].Space
		}
		return page.Activities[i].Rkey > page.Activities[j].Rkey
	})
	if len(page.Activities) > 100 {
		page.Activities = page.Activities[:100]
	}
	if a.webGrantCurrent(w, r, viewer, grant) {
		a.renderWeb(w, page)
	}
}

func (a *App) showAddActivity(w http.ResponseWriter, r *http.Request) {
	a.policyMu.RLock()
	defer a.policyMu.RUnlock()
	viewer, grant, ok := a.webViewer(w, r)
	if !ok {
		return
	}
	if viewer == nil {
		http.Redirect(w, r, "/login", http.StatusSeeOther)
		return
	}
	page, err := a.newWebPage(r, viewer, "Add activity", "add")
	if err != nil {
		webError(w, "We could not load the activity form. Try again.", http.StatusServiceUnavailable)
		return
	}
	if a.webGrantCurrent(w, r, viewer, grant) {
		a.renderWeb(w, page)
	}
}

func (a *App) showAuthor(w http.ResponseWriter, r *http.Request) {
	a.policyMu.RLock()
	defer a.policyMu.RUnlock()
	viewer, grant, ok := a.webViewer(w, r)
	if !ok {
		return
	}
	if viewer == nil {
		webError(w, "Sign in to see activities.", http.StatusUnauthorized)
		return
	}
	did, err := syntax.ParseDID(r.PathValue("did"))
	if err != nil {
		webError(w, "This profile is not available.", http.StatusNotFound)
		return
	}
	space, err := a.ownSpace(r.Context(), did.String())
	if err != nil {
		webError(w, "This profile is not available.", http.StatusNotFound)
		return
	}
	allowed, err := a.canRead(r.Context(), viewer, space)
	if err != nil {
		webError(w, "We could not check who can see this profile. Reload the page to try again.", http.StatusServiceUnavailable)
		return
	}
	if !allowed {
		webError(w, "This profile is not available.", http.StatusNotFound)
		return
	}
	page, err := a.newWebPage(r, viewer, "Activities", "author")
	if err != nil {
		webError(w, "We could not load activities. Try again.", http.StatusServiceUnavailable)
		return
	}
	author := spaceView(space)
	page.Author = &author
	switch {
	case space.Owner == viewer.DID:
		page.Title = "Your activities"
	case space.Handle != "":
		page.Title = "@" + space.Handle
	}
	if !page.Rebuilding {
		page.Activities, err = a.archivedActivities(r.Context(), space, viewer)
		if err != nil {
			webError(w, "We could not load activities. Try again.", http.StatusServiceUnavailable)
			return
		}
	}
	if a.webGrantCurrent(w, r, viewer, grant) {
		a.renderWeb(w, page)
	}
}

func (a *App) memberHandles(ctx context.Context) (map[string]string, error) {
	rows, err := a.store.DB.QueryContext(ctx, `SELECT did,handle FROM member_handles`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	handles := make(map[string]string)
	for rows.Next() {
		var did, handle string
		if err := rows.Scan(&did, &handle); err != nil {
			return nil, err
		}
		handles[did] = handle
	}
	return handles, rows.Err()
}

func (a *App) showAllowlist(w http.ResponseWriter, r *http.Request) {
	a.policyMu.RLock()
	defer a.policyMu.RUnlock()
	viewer, grant, ok := a.webViewer(w, r)
	if !ok {
		return
	}
	if viewer == nil {
		webError(w, "Sign in to manage who can see your activities.", http.StatusUnauthorized)
		return
	}
	page, err := a.newWebPage(r, viewer, "Who can see your activities", "allowlist")
	if err != nil {
		webError(w, "We could not load your activities. Try again.", http.StatusServiceUnavailable)
		return
	}
	if page.OwnSpace != nil {
		session, _, err := a.viewerSession(r.Context(), viewer)
		if err != nil {
			webError(w, "Sign in again to manage who can see your activities.", http.StatusUnauthorized)
			return
		}
		api := session.APIClient()
		api.Client = a.client
		members, err := nativeMembers(r.Context(), api, page.OwnSpace.Space)
		if err != nil {
			webError(w, "We could not load who can see your activities. Reload the page to try again.", http.StatusServiceUnavailable)
			return
		}
		handles, err := a.memberHandles(r.Context())
		if err != nil {
			webError(w, "We could not load your access list. Try again.", http.StatusServiceUnavailable)
			return
		}
		listed := make(map[string]bool)
		for _, member := range members {
			if member.DID == viewer.DID {
				continue
			}
			denied, err := a.readerDenied(r.Context(), page.OwnSpace.Space, member.DID)
			if err != nil {
				webError(w, "We could not load your access list. Try again.", http.StatusServiceUnavailable)
				return
			}
			page.Members = append(page.Members, memberView{DID: member.DID, Handle: handles[member.DID], Read: member.Read, Write: member.Write, Denied: denied, Member: true})
			listed[member.DID] = true
		}
		rows, err := a.store.DB.QueryContext(r.Context(), `SELECT did FROM reader_denials WHERE space=? ORDER BY did`, page.OwnSpace.Space)
		if err != nil {
			webError(w, "We could not load your access list. Try again.", http.StatusServiceUnavailable)
			return
		}
		for rows.Next() {
			var did string
			if err = rows.Scan(&did); err != nil {
				break
			}
			if !listed[did] {
				page.Members = append(page.Members, memberView{DID: did, Handle: handles[did], Denied: true})
			}
		}
		if err == nil {
			err = rows.Err()
		}
		err = errors.Join(err, rows.Close())
		if err != nil {
			webError(w, "We could not load your access list. Try again.", http.StatusServiceUnavailable)
			return
		}
		sort.Slice(page.Members, func(i, j int) bool { return page.Members[i].DID < page.Members[j].DID })
	}
	if a.webGrantCurrent(w, r, viewer, grant) {
		a.renderWeb(w, page)
	}
}

func (a *App) createSpace(w http.ResponseWriter, r *http.Request) {
	var hint syntax.SpaceRef
	// Register before Unlock so notification runs outside the policy guard.
	defer func() {
		if hint != "" {
			a.notifySpaceHint(r.Context(), hint)
		}
	}()
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	viewer, api, ok := a.requireWebMutation(w, r)
	if !ok {
		return
	}
	if err := a.createOwnSpace(r.Context(), api, viewer); err != nil {
		if errors.Is(err, errSpaceDeleted) {
			webError(w, "Your activity data was permanently deleted and cannot be recreated.", http.StatusConflict)
			return
		}
		slog.Error("could not create space", "did", viewer.DID, "err", err)
		message := "We could not finish setting up your account. Your existing activities did not change."
		if detail := spaceCreateDetail(err); detail != "" {
			message += " " + detail
		}
		webError(w, message+" Try again.", http.StatusBadGateway)
		return
	}
	hint = a.ownSpaceRef(viewer.DID)
	http.Redirect(w, r, "/?notice=ready", http.StatusSeeOther)
}

// spaceCreateDetail gives the one actionable permission failure without
// exposing response bodies, provider names, or credentials.
func spaceCreateDetail(err error) string {
	var apiError *atclient.APIError
	if errors.As(err, &apiError) &&
		(apiError.StatusCode == http.StatusForbidden || apiError.Name == "ScopeMissingError" || apiError.Name == "InsufficientScope") {
		return "Sign out and sign in again to grant the updated permissions."
	}
	return ""
}

func (a *App) createActivityForm(w http.ResponseWriter, r *http.Request) {
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	webHeaders(w)
	r.Body = http.MaxBytesReader(w, r.Body, maxRouteBytes+(1<<20))
	if err := r.ParseMultipartForm(maxRouteBytes); err != nil {
		webError(w, "That upload could not be read. Try again.", http.StatusBadRequest)
		return
	}
	if r.MultipartForm == nil {
		webError(w, "That upload could not be read. Try again.", http.StatusBadRequest)
		return
	}
	defer func() { _ = r.MultipartForm.RemoveAll() }()
	// Only the documented text fields and exactly one route file are accepted.
	for field, values := range r.MultipartForm.Value {
		switch field {
		case "csrf", "title", "sport", "description":
			if len(values) != 1 {
				webError(w, "Something in the form was not valid. Reload and try again.", http.StatusBadRequest)
				return
			}
		default:
			webError(w, "Something in the form was not valid. Reload and try again.", http.StatusBadRequest)
			return
		}
	}
	if len(r.MultipartForm.File) != 1 || len(r.MultipartForm.File["route"]) != 1 {
		webError(w, "Choose exactly one GPX, TCX, or FIT file.", http.StatusBadRequest)
		return
	}
	viewer, err := a.currentViewer(r)
	if err != nil {
		webError(w, "We could not confirm your sign-in. Try again.", http.StatusServiceUnavailable)
		return
	}
	if viewer == nil {
		webError(w, "Sign in before you upload an activity.", http.StatusUnauthorized)
		return
	}
	if !a.requireCSRF(w, r, viewer) {
		return
	}
	session, grant, err := a.viewerSession(r.Context(), viewer)
	if err != nil {
		webError(w, "Sign in again before you upload an activity.", http.StatusUnauthorized)
		return
	}
	space, err := a.ownSpace(r.Context(), viewer.DID)
	if err != nil {
		webError(w, "Finish setting up your account before you add an activity.", http.StatusConflict)
		return
	}
	title := strings.TrimSpace(r.PostForm.Get("title"))
	sport := strings.TrimSpace(r.PostForm.Get("sport"))
	description := strings.TrimSpace(r.PostForm.Get("description"))
	if !validTitle(title) {
		webError(w, "Give the activity a title with 1 to 120 characters.", http.StatusBadRequest)
		return
	}
	if !validSport(sport) {
		webError(w, "Choose a supported activity type.", http.StatusBadRequest)
		return
	}
	if !validDescription(description) {
		webError(w, "Keep the description under 500 characters.", http.StatusBadRequest)
		return
	}
	file, _, err := r.FormFile("route")
	if err != nil {
		webError(w, "Choose a GPX, TCX, or FIT file.", http.StatusBadRequest)
		return
	}
	defer func() { _ = file.Close() }()
	data, err := ioReadAllLimit(file, maxRouteBytes)
	if err != nil {
		webError(w, "The activity file is too large or could not be read.", http.StatusBadRequest)
		return
	}
	summary, err := parseRouteFile(data, time.Now().UTC())
	if err != nil {
		webError(w, "That file could not be read as a GPX, TCX, or FIT activity. "+err.Error(), http.StatusBadRequest)
		return
	}
	api := session.APIClient()
	api.Client = a.client
	blob, err := a.uploadRouteBlob(r.Context(), api, data, routeMIME(summary.Format))
	if err != nil {
		webError(w, "Your activity was not uploaded. Reload and try again.", http.StatusBadGateway)
		return
	}
	current, err := a.store.GrantCurrent(r.Context(), grant)
	if err != nil || !current {
		webError(w, "Sign in again before you upload an activity.", http.StatusUnauthorized)
		return
	}
	if err := a.createActivity(r.Context(), viewer, api, space, title, sport, description, summary, blob); err != nil {
		webError(w, "We could not save your activity. Reload and try again.", http.StatusBadGateway)
		return
	}
	http.Redirect(w, r, "/?notice=uploaded", http.StatusSeeOther)
}

func (a *App) deleteActivityForm(w http.ResponseWriter, r *http.Request) {
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	viewer, api, ok := a.requireWebMutation(w, r)
	if !ok {
		return
	}
	space, err := a.ownSpace(r.Context(), viewer.DID)
	if err != nil {
		webError(w, "Finish setting up your account before you delete an activity.", http.StatusConflict)
		return
	}
	rkey := strings.TrimSpace(r.PostForm.Get("rkey"))
	if _, err := syntax.ParseRecordKey(rkey); err != nil {
		webError(w, "This activity is not available.", http.StatusBadRequest)
		return
	}
	activity, err := a.localActivity(r.Context(), space.Space, viewer.DID, rkey)
	if err != nil || activity.Collection != a.cfg.ActivityCollection {
		webError(w, "This activity is not available.", http.StatusNotFound)
		return
	}
	if err := a.deleteActivity(r.Context(), viewer, api, space, rkey); err != nil {
		webError(w, "We could not delete the activity. Reload and try again.", http.StatusBadGateway)
		return
	}
	http.Redirect(w, r, "/?notice=deleted", http.StatusSeeOther)
}

func (a *App) addReader(w http.ResponseWriter, r *http.Request)    { a.mutateReader(w, r, true) }
func (a *App) removeReader(w http.ResponseWriter, r *http.Request) { a.mutateReader(w, r, false) }

func (a *App) mutateReader(w http.ResponseWriter, r *http.Request, add bool) {
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	viewer, api, ok := a.requireWebMutation(w, r)
	if !ok {
		return
	}
	space, err := a.ownSpace(r.Context(), viewer.DID)
	if err != nil {
		webError(w, "Finish setting up your account before you manage who can see your activities.", http.StatusConflict)
		return
	}
	raw := strings.TrimSpace(r.PostForm.Get("reader"))
	var did, handle string
	if parsed, err := syntax.ParseDID(raw); err == nil {
		did = parsed.String()
	} else if add {
		handleValue, err := syntax.ParseHandle(strings.TrimPrefix(raw, "@"))
		if err != nil {
			webError(w, "Enter a valid handle.", http.StatusBadRequest)
			return
		}
		identity, err := a.dir.LookupHandle(r.Context(), handleValue)
		if err != nil || identity == nil {
			webError(w, "We could not find that account. Check the handle and try again.", http.StatusBadRequest)
			return
		}
		did, handle = identity.DID.String(), handleValue.String()
	} else {
		webError(w, "We could not remove that person. Reload and try again.", http.StatusBadRequest)
		return
	}
	if did == viewer.DID {
		webError(w, "You always keep full access to your account.", http.StatusBadRequest)
		return
	}
	if err := a.changeReader(r.Context(), api, space, did, add); err != nil {
		webError(w, "We could not confirm that change. We will keep blocking that person until we can verify it. Reload before trying again.", http.StatusBadGateway)
		return
	}
	if add {
		if handle == "" {
			if identity, err := a.dir.LookupDID(r.Context(), syntax.DID(did)); err == nil && identity.Handle != "" {
				handle = identity.Handle.String()
			}
		}
		if handle != "" {
			_, _ = a.store.DB.ExecContext(r.Context(), `INSERT INTO member_handles(did,handle,updated_at) VALUES(?,?,?)
				ON CONFLICT(did) DO UPDATE SET handle=excluded.handle,updated_at=excluded.updated_at`,
				did, handle, time.Now().UTC().Format(time.RFC3339Nano))
		}
	}
	http.Redirect(w, r, "/allowlist?notice=sharing", http.StatusSeeOther)
}

func (a *App) serveLexicon(w http.ResponseWriter, r *http.Request) {
	file := r.PathValue("file")
	name := ""
	switch file {
	case a.cfg.SpaceType + ".json":
		name = "space.json"
	case a.cfg.ActivityCollection + ".json":
		name = "activity.json"
	case a.cfg.CheerCollection + ".json":
		name = "cheer.json"
	default:
		http.NotFound(w, r)
		return
	}
	data, err := webFiles.ReadFile("lexicons/" + name)
	if err != nil {
		webError(w, "We could not load the schema.", http.StatusInternalServerError)
		return
	}
	data = []byte(strings.NewReplacer("SPACE_TYPE_NSID", a.cfg.SpaceType, "ACTIVITY_COLLECTION_NSID", a.cfg.ActivityCollection, "CHEER_COLLECTION_NSID", a.cfg.CheerCollection).Replace(string(data)))
	if !json.Valid(data) {
		webError(w, "We could not load the schema.", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = w.Write(data)
}

func ioReadAllLimit(reader io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, errors.New("file is too large")
	}
	return data, nil
}
