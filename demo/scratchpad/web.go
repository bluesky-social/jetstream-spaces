package main

import (
	"bytes"
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"html/template"
	"net/http"
	"unicode/utf8"
)

//go:embed templates/*.html lexicons/*.json
var webFiles embed.FS

var webTemplates = template.Must(template.ParseFS(webFiles, "templates/*.html"))

const pageCSP = "default-src 'none'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'"

type webPage struct {
	Viewer                                    *Viewer
	Space                                     *ManagedSpace
	Ready, HasNote, Invalid, Pending, Deleted bool
	Text, Version, Message, SyncError         string
}

func webHeaders(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Vary", "Cookie")
	w.Header().Set("Content-Security-Policy", pageCSP)
	w.Header().Set("X-Content-Type-Options", "nosniff")
}

func webError(w http.ResponseWriter, message string, status int) {
	webHeaders(w)
	http.Error(w, message, status)
}

func (a *App) registerWeb(mux *http.ServeMux) {
	mux.HandleFunc("GET /{$}", a.showNote)
	mux.HandleFunc("POST /space", a.createSpace)
	mux.HandleFunc("POST /note", a.saveNoteForm)
	mux.HandleFunc("POST /note/clear", a.clearNoteForm)
	mux.HandleFunc("GET /lexicons/{file}", a.serveLexicon)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		webError(w, "This page does not exist.", http.StatusNotFound)
	})
}

func (a *App) renderWeb(w http.ResponseWriter, page webPage) {
	var output bytes.Buffer
	if err := webTemplates.ExecuteTemplate(&output, "app.html", page); err != nil {
		webError(w, "The page could not be displayed. Try again.", http.StatusInternalServerError)
		return
	}
	webHeaders(w)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(output.Bytes())
}

func (a *App) localNote(ctx context.Context, space ManagedSpace) (Note, bool, bool, string, error) {
	var note Note
	var pending string
	if err := a.store.DB.QueryRowContext(ctx, "SELECT pending FROM spaces WHERE space=? AND owner=?", space.Space, space.Owner).Scan(&pending); err != nil {
		return note, false, false, "", err
	}
	var invalid bool
	if err := a.store.DB.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM note_errors WHERE space=? AND did=? AND collection=? AND rkey=?)", space.Space, space.Owner, a.cfg.Collection, noteKey).Scan(&invalid); err != nil {
		return note, false, false, "", err
	}
	err := a.store.DB.QueryRowContext(ctx, `SELECT space,did,collection,rkey,cid,blob_cid,mime_type,size,updated_at
FROM notes WHERE space=? AND did=? AND collection=? AND rkey=?`, space.Space, space.Owner, a.cfg.Collection, noteKey).
		Scan(&note.Space, &note.DID, &note.Collection, &note.Rkey, &note.CID, &note.BlobCID, &note.MIMEType, &note.Size, &note.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return note, false, invalid, pending, nil
	}
	return note, err == nil, invalid, pending, err
}

func (a *App) showNote(w http.ResponseWriter, r *http.Request) {
	a.policyMu.RLock()
	viewer, err := a.currentViewer(r)
	if err != nil {
		a.policyMu.RUnlock()
		webError(w, "Your sign-in could not be checked. Try again.", http.StatusServiceUnavailable)
		return
	}
	page := webPage{Viewer: viewer}
	if viewer == nil {
		a.policyMu.RUnlock()
		a.renderWeb(w, page)
		return
	}
	_, grant, err := a.viewerSession(r.Context(), viewer)
	if err != nil {
		a.policyMu.RUnlock()
		webError(w, "Sign in again to open your scratchpad.", http.StatusUnauthorized)
		return
	}
	space, err := a.ownSpace(r.Context(), viewer.DID)
	if errors.Is(err, sql.ErrNoRows) {
		page.Deleted, err = a.ownSpaceDeleted(r.Context(), viewer.DID)
		if err == nil {
			a.renderWeb(w, page)
		}
		a.policyMu.RUnlock()
		if err != nil {
			webError(w, "Your space could not be checked. Try again.", http.StatusServiceUnavailable)
		}
		return
	}
	if err != nil {
		a.policyMu.RUnlock()
		webError(w, "Your scratchpad could not be loaded. Try again.", http.StatusServiceUnavailable)
		return
	}
	page.Space = &space
	page.Ready, err = a.projectionReady(r.Context(), space)
	a.syncMu.RLock()
	page.SyncError = a.syncState.Error
	if page.SyncError == "" {
		page.SyncError = a.syncState.SourceError
	}
	a.syncMu.RUnlock()
	if err != nil {
		a.policyMu.RUnlock()
		webError(w, "Your synchronization state could not be checked. Try again.", http.StatusServiceUnavailable)
		return
	}
	var note Note
	var pending string
	if page.Ready {
		note, page.HasNote, page.Invalid, pending, err = a.localNote(r.Context(), space)
		if err != nil {
			a.policyMu.RUnlock()
			webError(w, "Your synchronized note could not be read. Try again.", http.StatusServiceUnavailable)
			return
		}
		page.Pending = pending != ""
		if page.Invalid {
			page.Version = "invalid"
		} else if page.HasNote {
			page.Version = note.CID
		}
	}
	if !page.Ready || page.Pending || page.Invalid || !page.HasNote {
		current, checkErr := a.store.GrantCurrent(r.Context(), grant)
		if checkErr == nil && current {
			a.renderWeb(w, page)
		}
		a.policyMu.RUnlock()
		if checkErr != nil || !current {
			webError(w, "Sign in again to open your scratchpad.", http.StatusUnauthorized)
		}
		return
	}
	a.policyMu.RUnlock()

	// Network work does not hold the policy guard. Recheck the complete local
	// reference and grant before publishing any downloaded text.
	text, blobGrant, err := a.readNoteBlob(r.Context(), viewer, space, note)
	if err != nil {
		if errors.Is(err, ErrNoGrant) || errors.Is(err, ErrNotSignedIn) {
			webError(w, "Sign in again to open your scratchpad.", http.StatusUnauthorized)
		} else {
			webError(w, "Your note blob could not be downloaded and verified. Reload to try again. Your saved note did not change.", http.StatusBadGateway)
		}
		return
	}
	a.policyMu.RLock()
	defer a.policyMu.RUnlock()
	ready, err := a.projectionReady(r.Context(), space)
	if err != nil || !ready {
		webError(w, "Synchronization changed while your note was loading. Reload the page.", http.StatusConflict)
		return
	}
	currentNote, exists, invalid, pending, err := a.localNote(r.Context(), space)
	if err != nil || !exists || invalid || pending != "" || currentNote != note {
		webError(w, "Your note changed while it was loading. Reload the page.", http.StatusConflict)
		return
	}
	current, err := a.store.GrantCurrent(r.Context(), blobGrant)
	if err != nil || !current {
		webError(w, "Sign in again to open your scratchpad.", http.StatusUnauthorized)
		return
	}
	page.Text = text
	a.renderWeb(w, page)
}

// Callers hold policyMu while checking and performing a form mutation.
func (a *App) requireMutation(w http.ResponseWriter, r *http.Request, allowed ...string) (*Viewer, bool) {
	if r.URL.RawQuery != "" {
		webError(w, "Use the form on this page.", http.StatusBadRequest)
		return nil, false
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxNoteBytes*3+4096)
	if err := r.ParseForm(); err != nil {
		webError(w, "The form is too large or is not valid.", http.StatusBadRequest)
		return nil, false
	}
	for field, values := range r.PostForm {
		known := field == "csrf"
		for _, candidate := range allowed {
			known = known || field == candidate
		}
		if !known || len(values) != 1 {
			webError(w, "Submit each expected form field once.", http.StatusBadRequest)
			return nil, false
		}
	}
	viewer, err := a.currentViewer(r)
	if err != nil || viewer == nil {
		webError(w, "Sign in before changing your scratchpad.", http.StatusUnauthorized)
		return nil, false
	}
	if !a.requireCSRF(w, r, viewer) {
		return nil, false
	}
	if _, _, err := a.viewerSession(r.Context(), viewer); err != nil {
		webError(w, "Sign in again before changing your scratchpad.", http.StatusUnauthorized)
		return nil, false
	}
	return viewer, true
}

func (a *App) createSpace(w http.ResponseWriter, r *http.Request) {
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	viewer, ok := a.requireMutation(w, r)
	if !ok {
		return
	}
	session, _, err := a.viewerSession(r.Context(), viewer)
	if err != nil {
		webError(w, "Sign in again to create your space.", http.StatusUnauthorized)
		return
	}
	api := session.APIClient()
	api.Client = a.client
	if err := a.createOwnSpace(r.Context(), api, viewer); err != nil {
		webError(w, "Your private space could not be confirmed. Existing data did not change. Try again.", http.StatusBadGateway)
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (a *App) saveNoteForm(w http.ResponseWriter, r *http.Request)  { a.mutateNote(w, r, false) }
func (a *App) clearNoteForm(w http.ResponseWriter, r *http.Request) { a.mutateNote(w, r, true) }

func (a *App) mutateNote(w http.ResponseWriter, r *http.Request, clear bool) {
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	allowed := []string{"version"}
	if !clear {
		allowed = append(allowed, "text")
	}
	viewer, ok := a.requireMutation(w, r, allowed...)
	if !ok {
		return
	}
	space, err := a.ownSpace(r.Context(), viewer.DID)
	if err != nil {
		webError(w, "Create your private space first.", http.StatusConflict)
		return
	}
	ready, err := a.projectionReady(r.Context(), space)
	if err != nil || !ready {
		webError(w, "Wait for Space Sync to finish before editing your note.", http.StatusConflict)
		return
	}
	note, exists, invalid, pending, err := a.localNote(r.Context(), space)
	if err != nil {
		webError(w, "Your synchronized note could not be checked.", http.StatusServiceUnavailable)
		return
	}
	version := ""
	if invalid {
		version = "invalid"
	} else if exists {
		version = note.CID
	}
	if pending != "" || len(r.PostForm["version"]) != 1 || r.PostForm.Get("version") != version {
		webError(w, "Your note changed or is still synchronizing. Reload before editing it.", http.StatusConflict)
		return
	}
	if invalid && !clear {
		webError(w, "The synchronized record is not a valid scratchpad note. Clear it before saving a replacement.", http.StatusConflict)
		return
	}
	if clear {
		if err := a.deleteNote(r.Context(), viewer, space); err != nil {
			webError(w, "Clearing the note was not confirmed. Reload before trying again.", http.StatusBadGateway)
			return
		}
		if exists || invalid {
			pending = "deleted"
		}
	} else {
		text := r.PostForm.Get("text")
		if len(r.PostForm["text"]) != 1 || len(text) > maxNoteBytes || !utf8.ValidString(text) {
			webError(w, "Use valid UTF-8 text of at most 64 KiB.", http.StatusBadRequest)
			return
		}
		pending, err = a.saveNote(r.Context(), viewer, space, text)
		if err != nil {
			webError(w, "Saving the note was not confirmed. Reload before trying again. No local record was substituted for Space Sync.", http.StatusBadGateway)
			return
		}
	}
	if _, err := a.store.DB.ExecContext(r.Context(), "UPDATE spaces SET pending=? WHERE space=? AND owner=?", pending, space.Space, viewer.DID); err != nil {
		webError(w, "The PDS accepted the change, but its local status could not be saved. Reload to receive the synchronized result.", http.StatusServiceUnavailable)
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (a *App) serveLexicon(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("file")
	if name != "space.json" && name != "note.json" {
		webError(w, "This schema does not exist.", http.StatusNotFound)
		return
	}
	data, err := webFiles.ReadFile("lexicons/" + name)
	if err != nil {
		webError(w, "This schema is unavailable.", http.StatusInternalServerError)
		return
	}
	data = bytes.ReplaceAll(data, []byte("SPACE_TYPE_NSID"), []byte(a.cfg.SpaceType))
	data = bytes.ReplaceAll(data, []byte("NOTE_COLLECTION_NSID"), []byte(a.cfg.Collection))
	if !json.Valid(data) {
		webError(w, "This schema is unavailable.", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}
