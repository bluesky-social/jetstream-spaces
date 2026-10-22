package main

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"html/template"
	"net/http"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

//go:embed templates/*.html lexicons/*.json
var webFiles embed.FS

var webTemplates = template.Must(template.New("app.html").ParseFS(webFiles, "templates/*.html"))

type postView struct {
	Post
	Handle    string
	CanDelete bool
}

type readerView struct {
	DID    string
	Read   bool
	Write  bool
	Denied bool
}

type webPage struct {
	Title        string
	Viewer       *Viewer
	OwnSpace     *ManagedSpace
	Author       *ManagedSpace
	Spaces       []ManagedSpace
	Posts        []postView
	Members      []readerView
	Allowlist    bool
	SpaceDeleted bool
	Rebuilding   bool
	Status       SyncState
	Warning      string
	Message      string
}

func (a *App) registerWeb(mux *http.ServeMux) {
	mux.HandleFunc("GET /{$}", a.showTimeline)
	mux.HandleFunc("GET /authors/{did}", a.showAuthor)
	mux.HandleFunc("GET /allowlist", a.showAllowlist)
	mux.HandleFunc("POST /space", a.createSpace)
	mux.HandleFunc("POST /posts", a.createPost)
	mux.HandleFunc("POST /posts/delete", a.deletePost)
	mux.HandleFunc("POST /allowlist/add", a.addReader)
	mux.HandleFunc("POST /allowlist/remove", a.removeReader)
	mux.HandleFunc("GET /lexicons/{file}", a.serveLexicon)
}

func webHeaders(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Vary", "Cookie")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
}

func webError(w http.ResponseWriter, message string, status int) {
	webHeaders(w)
	http.Error(w, message, status)
}

func (a *App) renderWeb(w http.ResponseWriter, page webPage) {
	var buffer bytes.Buffer
	if err := webTemplates.ExecuteTemplate(&buffer, "app.html", page); err != nil {
		webError(w, "The app cannot show this page. Refresh to try again.", http.StatusInternalServerError)
		return
	}
	webHeaders(w)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(buffer.Bytes())
}

// Callers own policyMu. Neither this helper nor auth's requireCSRF takes it.
func (a *App) requireWebMutation(w http.ResponseWriter, r *http.Request) (*Viewer, *atclient.APIClient, bool) {
	webHeaders(w)
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	if err := r.ParseForm(); err != nil {
		webError(w, "The form is too large or is not valid.", http.StatusBadRequest)
		return nil, nil, false
	}
	for _, values := range r.PostForm {
		if len(values) != 1 {
			webError(w, "Submit each form field once.", http.StatusBadRequest)
			return nil, nil, false
		}
	}
	viewer, err := a.currentViewer(r)
	if err != nil {
		webError(w, "The app cannot confirm your sign-in. Try again.", http.StatusServiceUnavailable)
		return nil, nil, false
	}
	if viewer == nil {
		webError(w, "Sign in before you change a space or a post.", http.StatusUnauthorized)
		return nil, nil, false
	}
	if !a.requireCSRF(w, r, viewer) {
		return nil, nil, false
	}
	session, _, err := a.viewerSession(r.Context(), viewer)
	if err != nil {
		webError(w, "Sign in again before you change a space or a post.", http.StatusUnauthorized)
		return nil, nil, false
	}
	api := session.APIClient()
	api.Client = a.client
	return viewer, api, true
}

func (a *App) webViewer(w http.ResponseWriter, r *http.Request) (*Viewer, Grant, bool) {
	viewer, err := a.currentViewer(r)
	if err != nil {
		webError(w, "The app cannot confirm your sign-in. Try again.", http.StatusServiceUnavailable)
		return nil, Grant{}, false
	}
	if viewer == nil {
		return nil, Grant{}, true
	}
	_, grant, err := a.viewerSession(r.Context(), viewer)
	if err != nil {
		webError(w, "Sign in again to read posts.", http.StatusUnauthorized)
		return nil, Grant{}, false
	}
	return viewer, grant, true
}

func (a *App) newWebPage(r *http.Request, viewer *Viewer, title string) (webPage, error) {
	a.syncMu.RLock()
	status := a.syncState
	a.syncMu.RUnlock()
	rebuilding, err := a.projectionRebuilding(r.Context())
	if err != nil {
		return webPage{}, err
	}
	page := webPage{Title: title, Viewer: viewer, Status: status, Rebuilding: rebuilding}
	switch r.URL.Query().Get("notice") {
	case "pending":
		page.Message = "The PDS accepted your change. Refresh this page after the archive receives it."
	case "space":
		page.Message = "Your space is ready. The archive will load its posts."
	case "reader":
		page.Message = "Reader access changed."
	}
	if viewer != nil {
		space, err := a.ownSpace(r.Context(), viewer.DID)
		if err != nil && !isMissingSpace(err) {
			return page, err
		}
		if err == nil {
			page.OwnSpace = &space
		}
		if page.OwnSpace == nil {
			page.SpaceDeleted, err = a.ownSpaceDeleted(r.Context(), viewer.DID)
			if err != nil {
				return page, err
			}
		}
	}
	return page, nil
}

func (a *App) allWebSpaces(ctx context.Context) ([]ManagedSpace, error) {
	rows, err := a.store.DB.QueryContext(ctx, `SELECT space,owner,handle FROM spaces ORDER BY space`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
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

func (a *App) archivedPosts(ctx context.Context, space ManagedSpace, viewer *Viewer) ([]postView, error) {
	rows, err := a.store.DB.QueryContext(ctx, `SELECT p.space,p.did,p.collection,p.rkey,p.text,p.created_at
		FROM posts p JOIN author_state s ON s.did=p.did
		WHERE p.space=? AND p.did=? AND p.collection=? AND s.active=1 AND s.deleted=0
		AND (SELECT rebuild_at FROM checkpoint WHERE id=1)=0
		ORDER BY p.created_at DESC,p.rkey DESC LIMIT 100`, space.Space, space.Owner, a.cfg.PostCollection)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var posts []postView
	for rows.Next() {
		post := postView{Handle: space.Handle, CanDelete: viewer.DID == space.Owner}
		if err := rows.Scan(&post.Space, &post.DID, &post.Collection, &post.Rkey, &post.Text, &post.CreatedAt); err != nil {
			return nil, err
		}
		posts = append(posts, post)
	}
	return posts, rows.Err()
}

func (a *App) webGrantCurrent(w http.ResponseWriter, r *http.Request, viewer *Viewer, grant Grant) bool {
	if viewer == nil {
		return true
	}
	current, err := a.store.GrantCurrent(r.Context(), grant)
	if err != nil || !current {
		webError(w, "Sign in again to read posts.", http.StatusUnauthorized)
		return false
	}
	return true
}

func (a *App) showTimeline(w http.ResponseWriter, r *http.Request) {
	a.policyMu.RLock()
	defer a.policyMu.RUnlock()
	viewer, grant, ok := a.webViewer(w, r)
	if !ok {
		return
	}
	page, err := a.newWebPage(r, viewer, "Private posts")
	if err != nil {
		webError(w, "The app cannot read the archive. Try again.", http.StatusServiceUnavailable)
		return
	}
	if viewer == nil {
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
		webError(w, "The app cannot read the archive. Try again.", http.StatusServiceUnavailable)
		return
	}
	for _, space := range spaces {
		allowed, err := a.canRead(r.Context(), viewer, space)
		if err != nil {
			page.Warning = "The app cannot confirm current reader access for some posts, so it hides them. Refresh to try again."
			continue
		}
		if !allowed {
			continue
		}
		posts, err := a.archivedPosts(r.Context(), space, viewer)
		if err != nil {
			webError(w, "The app cannot read the archive. Try again.", http.StatusServiceUnavailable)
			return
		}
		page.Spaces = append(page.Spaces, space)
		page.Posts = append(page.Posts, posts...)
	}
	sort.Slice(page.Posts, func(i, j int) bool {
		if page.Posts[i].CreatedAt != page.Posts[j].CreatedAt {
			return page.Posts[i].CreatedAt > page.Posts[j].CreatedAt
		}
		if page.Posts[i].Space != page.Posts[j].Space {
			return page.Posts[i].Space < page.Posts[j].Space
		}
		return page.Posts[i].Rkey > page.Posts[j].Rkey
	})
	if len(page.Posts) > 100 {
		page.Posts = page.Posts[:100]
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
		webError(w, "Sign in to read posts.", http.StatusUnauthorized)
		return
	}
	did, err := syntax.ParseDID(r.PathValue("did"))
	if err != nil {
		webError(w, "This author page is not available.", http.StatusNotFound)
		return
	}
	space, err := a.ownSpace(r.Context(), did.String())
	if err != nil {
		webError(w, "This author page is not available.", http.StatusNotFound)
		return
	}
	allowed, err := a.canRead(r.Context(), viewer, space)
	if err != nil {
		webError(w, "The app cannot confirm reader access. Refresh to try again.", http.StatusServiceUnavailable)
		return
	}
	if !allowed {
		webError(w, "This author page is not available.", http.StatusNotFound)
		return
	}
	page, err := a.newWebPage(r, viewer, "Author posts")
	if err != nil {
		webError(w, "The app cannot read the archive. Try again.", http.StatusServiceUnavailable)
		return
	}
	page.Author = &space
	if !page.Rebuilding {
		page.Posts, err = a.archivedPosts(r.Context(), space, viewer)
		if err != nil {
			webError(w, "The app cannot read the archive. Try again.", http.StatusServiceUnavailable)
			return
		}
	}
	if a.webGrantCurrent(w, r, viewer, grant) {
		a.renderWeb(w, page)
	}
}

func (a *App) showAllowlist(w http.ResponseWriter, r *http.Request) {
	a.policyMu.RLock()
	defer a.policyMu.RUnlock()
	viewer, grant, ok := a.webViewer(w, r)
	if !ok {
		return
	}
	if viewer == nil {
		webError(w, "Sign in to manage your readers.", http.StatusUnauthorized)
		return
	}
	page, err := a.newWebPage(r, viewer, "Your readers")
	if err != nil {
		webError(w, "The app cannot read your space. Try again.", http.StatusServiceUnavailable)
		return
	}
	page.Allowlist = true
	if page.OwnSpace != nil {
		session, _, err := a.viewerSession(r.Context(), viewer)
		if err != nil {
			webError(w, "Sign in again to manage your readers.", http.StatusUnauthorized)
			return
		}
		api := session.APIClient()
		api.Client = a.client
		members, err := nativeMembers(r.Context(), api, page.OwnSpace.Space)
		if err != nil {
			webError(w, "The PDS did not return your current readers. Refresh to try again.", http.StatusServiceUnavailable)
			return
		}
		listed := make(map[string]bool)
		for _, member := range members {
			if member.DID == viewer.DID {
				continue
			}
			denied, err := a.readerDenied(r.Context(), page.OwnSpace.Space, member.DID)
			if err != nil {
				webError(w, "The app cannot read reader access. Try again.", http.StatusServiceUnavailable)
				return
			}
			page.Members = append(page.Members, readerView{DID: member.DID, Read: member.Read, Write: member.Write, Denied: denied})
			listed[member.DID] = true
		}
		rows, err := a.store.DB.QueryContext(r.Context(), `SELECT did FROM reader_denials WHERE space=? ORDER BY did`, page.OwnSpace.Space)
		if err != nil {
			webError(w, "The app cannot read reader access. Try again.", http.StatusServiceUnavailable)
			return
		}
		for rows.Next() {
			var did string
			if err = rows.Scan(&did); err != nil {
				break
			}
			if !listed[did] {
				page.Members = append(page.Members, readerView{DID: did, Denied: true})
			}
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
		if err != nil {
			webError(w, "The app cannot read reader access. Try again.", http.StatusServiceUnavailable)
			return
		}
		sort.Slice(page.Members, func(i, j int) bool { return page.Members[i].DID < page.Members[j].DID })
	}
	if a.webGrantCurrent(w, r, viewer, grant) {
		a.renderWeb(w, page)
	}
}

func (a *App) createSpace(w http.ResponseWriter, r *http.Request) {
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	viewer, api, ok := a.requireWebMutation(w, r)
	if !ok {
		return
	}
	if err := a.createOwnSpace(r.Context(), api, viewer); err != nil {
		if errors.Is(err, errSpaceDeleted) {
			webError(w, "Your demo space was permanently deleted. Its address cannot be reused.", http.StatusConflict)
			return
		}
		webError(w, "The app cannot confirm that your space is ready. Your existing posts did not change. Try again.", http.StatusBadGateway)
		return
	}
	http.Redirect(w, r, "/?notice=space", http.StatusSeeOther)
}

func (a *App) createPost(w http.ResponseWriter, r *http.Request) {
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	viewer, api, ok := a.requireWebMutation(w, r)
	if !ok {
		return
	}
	text := strings.TrimSpace(r.PostForm.Get("text"))
	if !validPostText(text) {
		webError(w, "Write a post with 1 to 280 characters.", http.StatusBadRequest)
		return
	}
	space, err := a.ownSpace(r.Context(), viewer.DID)
	if err != nil {
		webError(w, "Create your space before you write a post.", http.StatusConflict)
		return
	}
	input := createPostInput{Space: space.Space, Repo: viewer.DID, Collection: a.cfg.PostCollection, Record: textRecord{Type: a.cfg.PostCollection, Text: text, CreatedAt: time.Now().UTC().Format(time.RFC3339Nano)}}
	var result struct {
		URI string `json:"uri"`
		CID string `json:"cid"`
	}
	if err := nativeRPC(r.Context(), api, "com.atproto.space.createRecord", nil, input, &result); err != nil || result.URI == "" || result.CID == "" {
		webError(w, "The PDS did not confirm your post. Refresh before you submit it again to avoid a duplicate.", http.StatusBadGateway)
		return
	}
	http.Redirect(w, r, "/?notice=pending", http.StatusSeeOther)
}

func validPostText(text string) bool {
	return utf8.ValidString(text) && strings.TrimSpace(text) != "" && utf8.RuneCountInString(text) <= 280
}

func (a *App) deletePost(w http.ResponseWriter, r *http.Request) {
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	viewer, api, ok := a.requireWebMutation(w, r)
	if !ok {
		return
	}
	space, err := a.ownSpace(r.Context(), viewer.DID)
	if err != nil {
		webError(w, "Your space is not available.", http.StatusNotFound)
		return
	}
	rkey, err := syntax.ParseRecordKey(r.PostForm.Get("rkey"))
	if err != nil || r.PostForm.Get("space") != space.Space {
		webError(w, "You can delete only posts in your own space.", http.StatusForbidden)
		return
	}
	input := deletePostInput{Space: space.Space, Repo: viewer.DID, Collection: a.cfg.PostCollection, Rkey: rkey.String()}
	if err := nativeRPC(r.Context(), api, "com.atproto.space.deleteRecord", nil, input, nil); err != nil {
		webError(w, "The PDS did not confirm deletion. Refresh or try to delete the post again.", http.StatusBadGateway)
		return
	}
	http.Redirect(w, r, "/?notice=pending", http.StatusSeeOther)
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
		webError(w, "Create your space before you manage readers.", http.StatusConflict)
		return
	}
	raw := strings.TrimSpace(r.PostForm.Get("reader"))
	var did string
	if parsed, err := syntax.ParseDID(raw); err == nil {
		did = parsed.String()
	} else if add {
		handle, err := syntax.ParseHandle(strings.TrimPrefix(raw, "@"))
		if err != nil {
			webError(w, "Enter a valid handle or DID.", http.StatusBadRequest)
			return
		}
		identity, err := a.dir.LookupHandle(r.Context(), handle)
		if err != nil || identity == nil {
			webError(w, "The app cannot find this handle. Enter the reader's DID or try again.", http.StatusBadRequest)
			return
		}
		did = identity.DID.String()
	} else {
		webError(w, "Use the reader's DID to remove access.", http.StatusBadRequest)
		return
	}
	if did == viewer.DID {
		webError(w, "You keep owner access to your space.", http.StatusBadRequest)
		return
	}
	if err := a.changeReader(r.Context(), api, space, did, add); err != nil {
		webError(w, "The app cannot confirm the reader change. If the app saved a local block, it stays. Refresh your reader list before retrying.", http.StatusBadGateway)
		return
	}
	http.Redirect(w, r, "/allowlist?notice=reader", http.StatusSeeOther)
}

func (a *App) serveLexicon(w http.ResponseWriter, r *http.Request) {
	file := r.PathValue("file")
	name := ""
	switch file {
	case a.cfg.SpaceType + ".json":
		name = "space.json"
	case a.cfg.PostCollection + ".json":
		name = "post.json"
	default:
		http.NotFound(w, r)
		return
	}
	data, err := webFiles.ReadFile("lexicons/" + name)
	if err != nil {
		webError(w, "The app cannot read the schema.", http.StatusInternalServerError)
		return
	}
	data = []byte(strings.NewReplacer("SPACE_TYPE_NSID", a.cfg.SpaceType, "POST_COLLECTION_NSID", a.cfg.PostCollection).Replace(string(data)))
	if !json.Valid(data) {
		webError(w, "The app cannot read the schema.", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = w.Write(data)
}
