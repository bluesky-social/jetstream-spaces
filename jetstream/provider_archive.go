package jetstream

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/bluesky-social/gttp"
	"github.com/bluesky-social/space-sync/jetstream/internal/endpoint"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/gt"
)

// newXRPCClient builds an xrpc.Client for host. When the caller supplied an
// HTTP client (WithHTTPClient) it overrides both workloads; otherwise each
// workload gets its own gttp client tuned by opts (short timeouts for XRPC
// negotiation, bulk-transfer tuning for downloads — design note §5.1).
func newXRPCClient(host string, cfg config, opts []gttp.Option) *xrpc.Client {
	c := &xrpc.Client{Host: host}
	// Retry policy is orthogonal to transport: apply the caller's attempt
	// cap whether or not they also supplied a custom HTTP client.
	if cfg.maxDownloadAttempts > 0 {
		c.Retry = gt.Some(xrpc.RetryPolicy{MaxAttempts: gt.Some(cfg.maxDownloadAttempts)})
	}
	if cfg.httpClient != nil {
		c.HTTPClient = gt.Some(cfg.httpClient)
		return c
	}
	c.HTTPClient = gt.Some(gttp.New(opts...))
	return c
}

type publicProvider struct{ archiveProvider }
type spacesProvider struct{ archiveProvider }

type archiveProvider struct {
	planner        *planner
	artifacts      *artifactFetcher
	dictionary     *xrpc.Client
	dictionaryNSID string
	live           liveTransport
}

func newPublicProvider(host string, cfg config) dataProvider {
	return &publicProvider{newArchiveProvider(host, cfg, endpoint.Public)}
}
func newSpacesProvider(host string, cfg config) dataProvider {
	return &spacesProvider{newArchiveProvider(host, cfg, endpoint.Spaces)}
}
func newArchiveProvider(host string, cfg config, family endpoint.Family) archiveProvider {
	short := newXRPCClient(host, cfg, xrpc.ATProtoOpts(30*time.Second))
	bulk := newXRPCClient(host, cfg, xrpc.BulkDownloadOpts())
	dictionary := &xrpc.Client{Host: short.Host, HTTPClient: short.HTTPClient, Retry: short.Retry, UserAgent: short.UserAgent}
	if cfg.hasAPIKey {
		short.SetAuth(&xrpc.AuthInfo{AccessJwt: cfg.apiKey})
		bulk.SetAuth(&xrpc.AuthInfo{AccessJwt: cfg.apiKey})
	}
	scoped := family == endpoint.Spaces
	if scoped {
		short.HTTPClient = gt.Some(spacesHTTP(short.HTTPClient.ValOr(nil), family.Path(endpoint.PlanSnapshot), family.Path(endpoint.GetSegment), family.Path(endpoint.GetBlock)))
		bulk.HTTPClient = gt.Some(spacesHTTP(bulk.HTTPClient.ValOr(nil), family.Path(endpoint.PlanSnapshot), family.Path(endpoint.GetSegment), family.Path(endpoint.GetBlock)))
	}
	artifacts := newArtifactFetcher(bulk, family.Path(endpoint.GetSegment), family.Path(endpoint.GetBlock), scoped)
	if cfg.segmentStripes > 0 {
		artifacts.segStripes = cfg.segmentStripes
	}
	return archiveProvider{
		planner:   &planner{xc: short, nsid: family.NSID(endpoint.PlanSnapshot), scoped: scoped},
		artifacts: artifacts, dictionary: dictionary, dictionaryNSID: family.NSID(endpoint.GetZstdDictionary),
		live: liveTransport{host: host, path: family.Path(endpoint.SubscribeEvents), scoped: scoped, httpClient: cfg.httpClient, mode: cfg.recordMode(), readLimit: defaultLiveReadLimit},
	}
}
func (p *archiveProvider) PlanSnapshot(ctx context.Context, req planRequest) (*archivePlan, error) {
	return p.planner.archivePlan(ctx, req)
}
func (p *archiveProvider) DownloadSegment(ctx context.Context, name string, format uint16) ([]byte, error) {
	return p.artifacts.fetchSegment(withExpectedFormat(ctx, format), name)
}
func (p *archiveProvider) DownloadBlock(ctx context.Context, name string, block uint64, format uint16) ([]byte, error) {
	return p.artifacts.fetchBlock(withExpectedFormat(ctx, format), name, block)
}
func (p *archiveProvider) GetZstdDictionary(ctx context.Context) ([]byte, error) {
	return p.dictionary.QueryRaw(ctx, p.dictionaryNSID, nil)
}
func (p *archiveProvider) SubscribeEvents(ctx context.Context, req subscribeRequest) (eventStream, error) {
	return p.live.SubscribeEvents(ctx, req)
}

// artifactFetcher owns the single range, retry, and authentication implementation.
type artifactFetcher struct {
	xc                     *xrpc.Client
	segmentPath, blockPath string
	scoped                 bool
	segPartSize            int64
	segStripes             int
	partRetryDelay         time.Duration
}

func newArtifactFetcher(xc *xrpc.Client, segmentPath, blockPath string, scoped bool) *artifactFetcher {
	return &artifactFetcher{xc: xc, segmentPath: segmentPath, blockPath: blockPath, scoped: scoped, segPartSize: segmentPartSize, segStripes: defaultSegmentStripes, partRetryDelay: 500 * time.Millisecond}
}

func (d *artifactFetcher) fetchBlock(ctx context.Context, name string, block uint64) ([]byte, error) {
	q := url.Values{"segment": {name}, "blockIndex": {strconv.FormatUint(block, 10)}}
	if d.scoped {
		q.Set("protocolVersion", "2")
	}
	u := strings.TrimSuffix(d.xc.Host, "/") + d.blockPath + "?" + q.Encode()
	var lastErr error
	for attempt := range d.partAttempts() {
		if attempt > 0 && !sleep(ctx, retryBackoff(d.partRetryDelay, attempt, lastErr)) {
			return nil, ctx.Err()
		}
		req, err := d.newSegmentRequest(ctx, u)
		if err != nil {
			return nil, err
		}
		resp, err := d.httpClient().Do(req)
		if err == nil {
			if resp.StatusCode == http.StatusOK {
				data, readErr := readFullBody(resp, 512<<20)
				_ = resp.Body.Close()
				if readErr == nil {
					return data, nil
				}
				err = readErr
			} else {
				err = httpStatusError(resp)
				_ = resp.Body.Close()
				if !retryableStatus(resp.StatusCode) {
					return nil, err
				}
			}
		}
		var permanent *permanentError
		if errors.As(err, &permanent) || ctx.Err() != nil {
			return nil, err
		}
		lastErr = err
	}
	return nil, lastErr
}
