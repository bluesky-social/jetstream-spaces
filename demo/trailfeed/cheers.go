package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

// cheerRKey makes one cheer per account and activity. Retries cannot create a
// duplicate, and the same record key is used to remove the cheer.
func cheerRKey(subject string) string {
	sum := sha256.Sum256([]byte(subject))
	return hex.EncodeToString(sum[:16])
}

func (a *App) managedSpace(ctx context.Context, ref string) (ManagedSpace, error) {
	var space ManagedSpace
	err := a.store.DB.QueryRowContext(ctx, `SELECT space,owner,handle FROM spaces WHERE space=?`, ref).
		Scan(&space.Space, &space.Owner, &space.Handle)
	return space, err
}

func (a *App) createCheer(ctx context.Context, api *atclient.APIClient, viewer *Viewer, own ManagedSpace, subject string) error {
	rkey := cheerRKey(subject)
	raw, err := json.Marshal(map[string]any{
		"$type":     a.cfg.CheerCollection,
		"subject":   subject,
		"createdAt": time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return err
	}
	input := createActivityInput{
		Space: own.Space, Repo: viewer.DID, Collection: a.cfg.CheerCollection,
		Rkey: rkey, Record: raw,
	}
	var result atproto.SpaceCreateRecord_Output
	if err := nativeRPC(ctx, api, "com.atproto.space.createRecord", nil, input, &result); err != nil {
		var apiErr *atclient.APIError
		if errors.As(err, &apiErr) && apiErr.Name == "RecordAlreadyExists" {
			return nil
		}
		return err
	}
	uri, err := syntax.ParseSpaceURI(result.Uri)
	if err != nil || uri.SpaceRef().String() != own.Space || uri.Repo().String() != viewer.DID ||
		uri.Collection().String() != a.cfg.CheerCollection || uri.RecordKey().String() != rkey {
		return errors.New("host returned a different cheer address")
	}
	return nil
}

func (a *App) deleteCheer(ctx context.Context, api *atclient.APIClient, viewer *Viewer, own ManagedSpace, subject string) error {
	return nativeRPC(ctx, api, "com.atproto.space.deleteRecord", nil, struct {
		Space      string `json:"space"`
		Repo       string `json:"repo"`
		Collection string `json:"collection"`
		Rkey       string `json:"rkey"`
	}{own.Space, viewer.DID, a.cfg.CheerCollection, cheerRKey(subject)}, nil)
}

// cheerActivityForm toggles the viewer's cheer on one activity. The cheer is a
// protected AT Protocol Space record in the cheerer's own space. This handler
// never writes the local projection: jetstream-spaces delivers the record and the
// projection updates the count, exactly like activities.
func (a *App) cheerActivityForm(w http.ResponseWriter, r *http.Request) {
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	viewer, api, ok := a.requireWebMutation(w, r)
	if !ok {
		return
	}
	targetSpace := strings.TrimSpace(r.PostForm.Get("space"))
	targetDID := strings.TrimSpace(r.PostForm.Get("did"))
	rkey := strings.TrimSpace(r.PostForm.Get("rkey"))
	action := r.PostForm.Get("action")
	if action != "add" && action != "remove" {
		webError(w, "That cheer action is not available.", http.StatusBadRequest)
		return
	}
	target, err := a.managedSpace(r.Context(), targetSpace)
	if err != nil || target.Owner != targetDID {
		webError(w, "This activity is not available.", http.StatusNotFound)
		return
	}
	if target.Owner == viewer.DID {
		webError(w, "You cannot cheer your own activity.", http.StatusBadRequest)
		return
	}
	activity, err := a.visibleActivity(r.Context(), target.Space, target.Owner, rkey)
	if err != nil || activity.Collection != a.cfg.ActivityCollection {
		webError(w, "This activity is not available.", http.StatusNotFound)
		return
	}
	allowed, err := a.canRead(r.Context(), viewer, target)
	if err != nil {
		webError(w, "We could not check who can see this activity. Reload the page to try again.", http.StatusServiceUnavailable)
		return
	}
	if !allowed {
		webError(w, "This activity is not available.", http.StatusNotFound)
		return
	}
	own, err := a.ownSpace(r.Context(), viewer.DID)
	if err != nil {
		webError(w, "Finish setting up your account before cheering an activity.", http.StatusConflict)
		return
	}
	spaceRef, err := syntax.ParseSpaceRef(target.Space)
	if err != nil {
		webError(w, "This activity is not available.", http.StatusNotFound)
		return
	}
	ownerDID, err := syntax.ParseDID(target.Owner)
	if err != nil {
		webError(w, "This activity is not available.", http.StatusNotFound)
		return
	}
	collection, err := syntax.ParseNSID(a.cfg.ActivityCollection)
	if err != nil {
		webError(w, "This activity is not available.", http.StatusNotFound)
		return
	}
	recordKey, err := syntax.ParseRecordKey(activity.Rkey)
	if err != nil {
		webError(w, "This activity is not available.", http.StatusNotFound)
		return
	}
	subject := syntax.NewSpaceURI(spaceRef, ownerDID, collection, recordKey).String()
	switch action {
	case "add":
		if err := a.createCheer(r.Context(), api, viewer, own, subject); err != nil {
			message := "We could not save your cheer. Reload and try again."
			if detail := spaceCreateDetail(err); detail != "" {
				message += " " + detail
			}
			webError(w, message, http.StatusBadGateway)
			return
		}
		http.Redirect(w, r, "/?notice=cheered", http.StatusSeeOther)
	case "remove":
		if err := a.deleteCheer(r.Context(), api, viewer, own, subject); err != nil {
			message := "We could not remove your cheer. Reload and try again."
			if detail := spaceCreateDetail(err); detail != "" {
				message += " " + detail
			}
			webError(w, message, http.StatusBadGateway)
			return
		}
		http.Redirect(w, r, "/?notice=uncheered", http.StatusSeeOther)
	}
}
