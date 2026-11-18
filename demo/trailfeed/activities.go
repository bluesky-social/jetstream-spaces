package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
)

type blobRef struct {
	Type string `json:"$type"`
	Ref  struct {
		Link string `json:"$link"`
	} `json:"ref"`
	MIMEType string `json:"mimeType"`
	Size     int64  `json:"size"`
}

type createActivityInput struct {
	Space      string          `json:"space"`
	Repo       string          `json:"repo"`
	Collection string          `json:"collection"`
	Rkey       string          `json:"rkey,omitempty"`
	Record     json.RawMessage `json:"record"`
}

type routeView struct {
	Format     string    `json:"-"`
	Points     []latLng  `json:"points"`
	Bounds     [2]latLng `json:"bounds"`
	PointCount int       `json:"pointCount"`
}

func rawBlobCID(encoded string) (cid.Cid, error) {
	value, err := cid.Decode(encoded)
	if err != nil {
		return cid.Undef, err
	}
	prefix := value.Prefix()
	if prefix.Version != 1 || prefix.Codec != cid.Raw || prefix.MhType != multihash.SHA2_256 || prefix.MhLength != sha256.Size {
		return cid.Undef, errors.New("invalid raw SHA-256 blob CID")
	}
	return value, nil
}

func verifyRouteBytes(data []byte, expected cid.Cid, size int64) error {
	if size <= 0 || size > maxRouteBytes || int64(len(data)) != size {
		return errors.New("invalid route size")
	}
	actual, err := expected.Prefix().Sum(data)
	if err != nil {
		return err
	}
	if !actual.Equals(expected) {
		return errors.New("route blob integrity mismatch")
	}
	return nil
}

func (a *App) uploadRouteBlob(ctx context.Context, api *atclient.APIClient, data []byte, mimeType string) (blobRef, error) {
	req := atclient.NewAPIRequest(http.MethodPost, "com.atproto.repo.uploadBlob", bytes.NewReader(data))
	req.Headers.Set("Content-Type", mimeType)
	req.Headers.Set("Accept", "application/json")
	resp, err := api.Do(ctx, req)
	if err != nil {
		return blobRef{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil {
		return blobRef{}, err
	}
	if len(body) > 1<<20 {
		return blobRef{}, errors.New("blob response is too large")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return blobRef{}, &atclient.APIError{StatusCode: resp.StatusCode}
	}
	var uploaded struct {
		Blob blobRef `json:"blob"`
	}
	if err := json.Unmarshal(body, &uploaded); err != nil {
		return blobRef{}, err
	}
	blob := uploaded.Blob
	if blob.Type != "blob" || blob.MIMEType != mimeType {
		return blobRef{}, errors.New("host returned an invalid route blob")
	}
	expected, err := rawBlobCID(blob.Ref.Link)
	if err != nil {
		return blobRef{}, err
	}
	if err := verifyRouteBytes(data, expected, blob.Size); err != nil {
		return blobRef{}, err
	}
	return blob, nil
}

func validTitle(title string) bool {
	return utf8.ValidString(title) && strings.TrimSpace(title) != "" && utf8.RuneCountInString(strings.TrimSpace(title)) <= maxTitleRunes
}

func validDescription(description string) bool {
	return utf8.ValidString(description) && utf8.RuneCountInString(description) <= maxDescriptionRunes
}

func (a *App) createActivity(ctx context.Context, viewer *Viewer, api *atclient.APIClient, space ManagedSpace, title, sport, description string, summary routeSummary, blob blobRef) error {
	record := map[string]any{
		"$type":               a.cfg.ActivityCollection,
		"title":               strings.TrimSpace(title),
		"sport":               sport,
		"startedAt":           summary.StartedAt.Format(time.RFC3339Nano),
		"durationSeconds":     summary.DurationSeconds,
		"distanceMeters":      int64(math.Round(summary.DistanceMeters)),
		"elevationGainMeters": int64(math.Round(summary.ElevationGainMeters)),
		"route":               blob,
		"routeFormat":         summary.Format,
	}
	if strings.TrimSpace(description) != "" {
		record["description"] = strings.TrimSpace(description)
	}
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	var result atproto.SpaceCreateRecord_Output
	input := createActivityInput{Space: space.Space, Repo: viewer.DID, Collection: a.cfg.ActivityCollection, Record: raw}
	if err := nativeRPC(ctx, api, "com.atproto.space.createRecord", nil, input, &result); err != nil {
		return err
	}
	uri, err := syntax.ParseSpaceURI(result.Uri)
	if err != nil {
		return errors.New("host returned an invalid record address")
	}
	if uri.SpaceRef().String() != space.Space || uri.Repo().String() != viewer.DID ||
		uri.Collection().String() != a.cfg.ActivityCollection || uri.RecordKey().String() == "" {
		return errors.New("host returned a different record address")
	}
	recordCID, err := cid.Decode(result.Cid)
	if err != nil {
		return errors.New("host returned an invalid record CID")
	}
	prefix := recordCID.Prefix()
	if prefix.Version != 1 || prefix.Codec != cid.DagCBOR || prefix.MhType != multihash.SHA2_256 || prefix.MhLength != sha256.Size {
		return errors.New("host returned an invalid record CID")
	}
	return nil
}

func (a *App) visibleActivity(ctx context.Context, space, did, rkey string) (Activity, error) {
	var activity Activity
	err := a.store.DB.QueryRowContext(ctx, `SELECT a.space,a.did,a.collection,a.rkey,a.title,a.sport,a.description,a.started_at,
		a.duration_seconds,a.distance_meters,a.elevation_gain_meters,a.route_format,a.route_mime,a.route_size,
		a.route_blob_cid,a.route_record_cid FROM activities a
		JOIN author_state s ON s.did=a.did AND s.active=1 AND s.deleted=0
		WHERE a.space=? AND a.did=? AND a.collection=? AND a.rkey=?`,
		space, did, a.cfg.ActivityCollection, rkey).
		Scan(&activity.Space, &activity.DID, &activity.Collection, &activity.Rkey, &activity.Title, &activity.Sport,
			&activity.Description, &activity.StartedAt, &activity.DurationSeconds, &activity.DistanceMeters,
			&activity.ElevationGainMeters, &activity.RouteFormat, &activity.RouteMIMEType, &activity.RouteSize,
			&activity.RouteBlobCID, &activity.RouteRecordCID)
	return activity, err
}

func (a *App) localActivity(ctx context.Context, space, did, rkey string) (Activity, error) {
	var activity Activity
	err := a.store.DB.QueryRowContext(ctx, `SELECT space,did,collection,rkey,title,sport,description,started_at,
		duration_seconds,distance_meters,elevation_gain_meters,route_format,route_mime,route_size,
		route_blob_cid,route_record_cid FROM activities WHERE space=? AND did=? AND collection=? AND rkey=?`,
		space, did, a.cfg.ActivityCollection, rkey).
		Scan(&activity.Space, &activity.DID, &activity.Collection, &activity.Rkey, &activity.Title, &activity.Sport,
			&activity.Description, &activity.StartedAt, &activity.DurationSeconds, &activity.DistanceMeters,
			&activity.ElevationGainMeters, &activity.RouteFormat, &activity.RouteMIMEType, &activity.RouteSize,
			&activity.RouteBlobCID, &activity.RouteRecordCID)
	return activity, err
}

func routeBounds(points []latLng) [2]latLng {
	if len(points) == 0 {
		return [2]latLng{}
	}
	bounds := [2]latLng{
		{Lat: points[0].Lat, Lng: points[0].Lng},
		{Lat: points[0].Lat, Lng: points[0].Lng},
	}
	for _, point := range points[1:] {
		if point.Lat < bounds[0].Lat {
			bounds[0].Lat = point.Lat
		}
		if point.Lng < bounds[0].Lng {
			bounds[0].Lng = point.Lng
		}
		if point.Lat > bounds[1].Lat {
			bounds[1].Lat = point.Lat
		}
		if point.Lng > bounds[1].Lng {
			bounds[1].Lng = point.Lng
		}
	}
	return bounds
}

func (a *App) cachedRoute(ctx context.Context, blobCID, format string) (routeView, bool, error) {
	var pointsJSON string
	var view routeView
	err := a.store.DB.QueryRowContext(ctx, `SELECT route_format,points,point_count,min_lat,min_lng,max_lat,max_lng
		FROM route_geometry WHERE blob_cid=? AND route_format=?`, blobCID, format).
		Scan(&view.Format, &pointsJSON, &view.PointCount, &view.Bounds[0].Lat, &view.Bounds[0].Lng, &view.Bounds[1].Lat, &view.Bounds[1].Lng)
	if errors.Is(err, sql.ErrNoRows) {
		return view, false, nil
	}
	if err != nil {
		return view, false, err
	}
	if json.Unmarshal([]byte(pointsJSON), &view.Points) != nil || len(view.Points) > maxMapPoints {
		return routeView{}, false, nil
	}
	for _, point := range view.Points {
		if !validCoordinate(point.Lat, point.Lng) {
			return routeView{}, false, nil
		}
	}
	if len(view.Points) > 0 && (!validCoordinate(view.Bounds[0].Lat, view.Bounds[0].Lng) || !validCoordinate(view.Bounds[1].Lat, view.Bounds[1].Lng)) {
		view.Bounds = routeBounds(view.Points)
	}
	return view, true, nil
}

func (a *App) saveCachedRoute(ctx context.Context, blobCID string, view routeView) error {
	pointsJSON, err := json.Marshal(view.Points)
	if err != nil {
		return err
	}
	tx, err := a.store.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	if _, err := tx.ExecContext(ctx, `INSERT INTO route_geometry(blob_cid,route_format,points,point_count,min_lat,min_lng,max_lat,max_lng,cached_at)
		VALUES(?,?,?,?,?,?,?,?,?)
		ON CONFLICT(blob_cid) DO UPDATE SET route_format=excluded.route_format,points=excluded.points,
		point_count=excluded.point_count,min_lat=excluded.min_lat,min_lng=excluded.min_lng,
		max_lat=excluded.max_lat,max_lng=excluded.max_lng,cached_at=excluded.cached_at`,
		blobCID, view.Format, string(pointsJSON), view.PointCount,
		view.Bounds[0].Lat, view.Bounds[0].Lng, view.Bounds[1].Lat, view.Bounds[1].Lng,
		time.Now().UTC().Format("2006-01-02T15:04:05.000000000Z")); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM route_geometry WHERE blob_cid NOT IN
		(SELECT blob_cid FROM route_geometry ORDER BY cached_at DESC,rowid DESC LIMIT 4000)`); err != nil {
		return err
	}
	return tx.Commit()
}

// readRouteBlob downloads a protected route blob with the space owner's
// credential. The caller must have confirmed that the signed-in viewer may read
// the space before and after this network work.
func (a *App) readRouteBlob(ctx context.Context, activity Activity) (routeView, error) {
	if activity.RouteSize <= 0 || activity.RouteSize > maxRouteBytes || !validRouteFormat(activity.RouteFormat) ||
		activity.RouteMIMEType != routeMIME(activity.RouteFormat) {
		return routeView{}, errors.New("invalid route reference")
	}
	if activity.Space != "at://"+activity.DID+"/space/"+a.cfg.SpaceType+"/self" || activity.Collection != a.cfg.ActivityCollection {
		return routeView{}, errors.New("invalid activity address")
	}
	ref, err := syntax.ParseSpaceRef(activity.Space)
	if err != nil {
		return routeView{}, err
	}
	if _, err := syntax.ParseDID(activity.DID); err != nil {
		return routeView{}, err
	}
	if _, err := cid.Decode(activity.RouteRecordCID); err != nil {
		return routeView{}, errors.New("invalid activity record CID")
	}
	blobCID, err := rawBlobCID(activity.RouteBlobCID)
	if err != nil {
		return routeView{}, err
	}
	session, grant, err := a.userSession(ctx, activity.DID)
	if err != nil {
		return routeView{}, err
	}
	token, err := spaces.GetDelegationToken(ctx, session.APIClient(), ref)
	if err != nil {
		return routeView{}, err
	}
	signer, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		return routeView{}, err
	}
	options := spaces.CredentialExchangeOptions{}
	if a.oauth.Config.IsConfidential() {
		attestation, err := a.oauth.Config.NewClientAttestation(ref.SpaceAuthority())
		if err != nil {
			return routeView{}, err
		}
		if attestation == "" {
			return routeView{}, errors.New("empty client attestation")
		}
		options.ClientAttestation = &attestation
	}
	credential, err := a.spaceClient.ExchangeCredential(ctx, ref, token, signer, options)
	if err != nil {
		return routeView{}, err
	}
	body, err := a.spaceClient.Space(ref, credential).Repo(syntax.DID(activity.DID)).GetBlob(ctx, blobCID)
	if err != nil {
		return routeView{}, err
	}
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(io.LimitReader(body, activity.RouteSize+1))
	if err != nil {
		return routeView{}, err
	}
	if err := verifyRouteBytes(data, blobCID, activity.RouteSize); err != nil {
		return routeView{}, err
	}
	summary, err := parseRouteFile(data, time.Now().UTC())
	if err != nil {
		return routeView{}, err
	}
	if summary.Format != activity.RouteFormat {
		return routeView{}, errors.New("route format changed")
	}
	current, err := a.store.GrantCurrent(ctx, grant)
	if err != nil {
		return routeView{}, err
	}
	if !current {
		return routeView{}, ErrNoGrant
	}
	bounds := routeBounds(summary.Points)
	points := simplifySegments(summary.Points, maxMapPoints)
	return routeView{Format: summary.Format, Points: points, Bounds: bounds, PointCount: len(summary.Points)}, nil
}

func (a *App) showRoute(w http.ResponseWriter, r *http.Request) {
	viewer, err := a.currentViewer(r)
	if err != nil {
		writeJSONError(w, "We could not confirm your sign-in.", http.StatusServiceUnavailable)
		return
	}
	if viewer == nil {
		writeJSONError(w, "Sign in to view this route.", http.StatusUnauthorized)
		return
	}
	query := r.URL.Query()
	for _, name := range []string{"space", "did", "rkey"} {
		if len(query[name]) != 1 {
			writeJSONError(w, "The route address is not valid.", http.StatusBadRequest)
			return
		}
	}
	spaceRaw, didRaw, rkeyRaw := query.Get("space"), query.Get("did"), query.Get("rkey")
	if len(spaceRaw) > 1024 || len(didRaw) > 512 || len(rkeyRaw) > 512 {
		writeJSONError(w, "The route address is not valid.", http.StatusBadRequest)
		return
	}
	spaceRef, err := syntax.ParseSpaceRef(spaceRaw)
	if err != nil {
		writeJSONError(w, "The route address is not valid.", http.StatusBadRequest)
		return
	}
	did, err := syntax.ParseDID(didRaw)
	if err != nil {
		writeJSONError(w, "The route address is not valid.", http.StatusBadRequest)
		return
	}
	rkey, err := syntax.ParseRecordKey(rkeyRaw)
	if err != nil {
		writeJSONError(w, "The route address is not valid.", http.StatusBadRequest)
		return
	}
	expectedRef := "at://" + did.String() + "/space/" + a.cfg.SpaceType + "/self"
	if spaceRef.String() != expectedRef {
		writeJSONError(w, "The route address is not valid.", http.StatusBadRequest)
		return
	}
	space := ManagedSpace{Space: expectedRef, Owner: did.String()}

	a.policyMu.RLock()
	_, grant, err := a.viewerSession(r.Context(), viewer)
	if err != nil {
		a.policyMu.RUnlock()
		writeJSONError(w, "Sign in again to view this route.", http.StatusUnauthorized)
		return
	}
	activity, err := a.visibleActivity(r.Context(), expectedRef, did.String(), rkey.String())
	if err != nil {
		a.policyMu.RUnlock()
		writeJSONError(w, "This activity is not available.", http.StatusNotFound)
		return
	}
	allowed, err := a.canRead(r.Context(), viewer, space)
	if err != nil || !allowed {
		a.policyMu.RUnlock()
		writeJSONError(w, "This activity is not available.", http.StatusNotFound)
		return
	}
	if view, found, err := a.cachedRoute(r.Context(), activity.RouteBlobCID, activity.RouteFormat); err != nil {
		a.policyMu.RUnlock()
		writeJSONError(w, "The route is temporarily unavailable.", http.StatusServiceUnavailable)
		return
	} else if found {
		current, grantErr := a.store.GrantCurrent(r.Context(), grant)
		a.policyMu.RUnlock()
		if grantErr != nil || !current {
			writeJSONError(w, "Sign in again to view this route.", http.StatusUnauthorized)
			return
		}
		writeRoute(w, view)
		return
	}
	a.policyMu.RUnlock()

	view, err := a.readRouteBlob(r.Context(), activity)
	if err != nil {
		if errors.Is(err, ErrNoGrant) || errors.Is(err, ErrNotSignedIn) {
			writeJSONError(w, "Sign in again to view this route.", http.StatusUnauthorized)
			return
		}
		writeJSONError(w, "The route could not be downloaded and verified. Reload to try again.", http.StatusBadGateway)
		return
	}

	a.policyMu.RLock()
	defer a.policyMu.RUnlock()
	currentActivity, err := a.visibleActivity(r.Context(), expectedRef, did.String(), rkey.String())
	if err != nil || currentActivity.RouteBlobCID != activity.RouteBlobCID || currentActivity.RouteRecordCID != activity.RouteRecordCID {
		writeJSONError(w, "The activity changed while its route was loading. Reload the page.", http.StatusConflict)
		return
	}
	allowed, err = a.canRead(r.Context(), viewer, space)
	if err != nil || !allowed {
		writeJSONError(w, "This activity is not available.", http.StatusNotFound)
		return
	}
	current, err := a.store.GrantCurrent(r.Context(), grant)
	if err != nil || !current {
		writeJSONError(w, "Sign in again to view this route.", http.StatusUnauthorized)
		return
	}
	if err := a.saveCachedRoute(r.Context(), activity.RouteBlobCID, view); err != nil {
		slog.Warn("could not cache route geometry", "err", err)
	}
	writeRoute(w, view)
}

func writeRoute(w http.ResponseWriter, view routeView) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_ = json.NewEncoder(w).Encode(view)
}

func writeJSONError(w http.ResponseWriter, message string, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": message})
}

// deleteActivity removes an activity through the owner's PDS. The local view
// changes only after jetstream-spaces delivers the deletion event.
func (a *App) deleteActivity(ctx context.Context, viewer *Viewer, api *atclient.APIClient, space ManagedSpace, rkey string) error {
	if _, err := syntax.ParseRecordKey(rkey); err != nil {
		return err
	}
	return nativeRPC(ctx, api, "com.atproto.space.deleteRecord", nil, struct {
		Space      string `json:"space"`
		Repo       string `json:"repo"`
		Collection string `json:"collection"`
		Rkey       string `json:"rkey"`
	}{space.Space, viewer.DID, a.cfg.ActivityCollection, rkey}, nil)
}
