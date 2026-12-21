package engines

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"

	"strata/internal/catalog/library"
	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/swarmclient"
)

var (
	errTorrentClientMissing = errors.New("swarm client not configured")
	errTorrentAddFailed     = errors.New("torrent add failed")
	errMetadataTimeout      = errors.New("metadata timeout")
)

type resolvedTorrent struct {
	Hash    string
	Magnet  string
	BaseURL string
	Info    *library.TorrentStats
}

// releaseMagnet prepares the release a sync picked: when it came from Prowlarr, its
// .torrent is fetched and handed to the swarm engine (metadata at once, the indexer's trackers
// kept, a logged-in indexer's passkey included) and the magnet carries those trackers
// too. Any failure falls back to the magnet a hash alone gives, as before.
func releaseMagnet(ctx context.Context, pr *prowlarr.Client, sc *swarmclient.Client, hash, title, downloadURL string, logf func(string, ...any)) string {
	trackers := library.DefaultTrackers()
	if pr != nil && sc != nil && downloadURL != "" {
		src, err := pr.FetchTorrent(ctx, downloadURL)
		switch {
		case err != nil:
			logf("release file for %s: %v", title, err)
		case !strings.EqualFold(src.Hash, hash):
			logf("release file for %s: hash %s does not match %s, ignored", title, src.Hash, hash)
		default:
			if src.File != nil {
				if _, err := sc.UploadTorrent(ctx, src.File, title); err != nil {
					logf("release file for %s: upload: %v", title, err)
				}
			}
			trackers = library.MergeTrackers(trackers, src.Trackers)
		}
	}
	return library.BuildMagnet(hash, title, trackers)
}

// resolveTorrent prepares the magnet (uploading .torrent if available from Prowlarr),
// adds the torrent to the swarm engine, and waits for its metadata up to waitSec seconds.
//
// Sentinel errors errTorrentClientMissing, errTorrentAddFailed, and errMetadataTimeout
// allow callers to distinguish which stage failed and handle negative/add-fail caches accordingly.
func (c *clientSource) resolveTorrent(
	ctx context.Context,
	hash, title, downloadURL string,
	waitSec int,
	logger *log.Logger,
) (*resolvedTorrent, error) {
	sc := c.getSwarmClient()
	if sc == nil {
		return nil, errTorrentClientMissing
	}
	var logf func(string, ...any)
	if logger != nil {
		logf = logger.Printf
	} else {
		logf = func(string, ...any) {}
	}
	magnet := releaseMagnet(ctx, c.getProwlarr(), sc, hash, title, downloadURL, logf)
	addedHash, err := sc.AddTorrent(ctx, magnet, title)
	if err != nil || addedHash == "" {
		return nil, fmt.Errorf("%w: %v", errTorrentAddFailed, err)
	}
	info, err := sc.GetTorrentInfo(ctx, addedHash, waitSec)
	if err != nil {
		return &resolvedTorrent{
			Hash:    addedHash,
			Magnet:  magnet,
			BaseURL: sc.BaseURL(),
		}, fmt.Errorf("%w: %v", errMetadataTimeout, err)
	}
	return &resolvedTorrent{
		Hash:    addedHash,
		Magnet:  magnet,
		BaseURL: sc.BaseURL(),
		Info:    info,
	}, nil
}

func (c *clientSource) dropTorrent(ctx context.Context, hash string) (bool, error) {
	sc := c.getSwarmClient()
	if sc == nil {
		return false, nil
	}
	if err := sc.RemoveTorrent(ctx, hash); err != nil {
		return false, err
	}
	return true, nil
}

// writeStubAndInvalidate writes the stub MKV file and invalidates its FUSE cache path on success.
func writeStubAndInvalidate(path, streamURL string, fileSize int64, magnet, imdbID string, invalidate func(string)) error {
	if err := library.WriteStub(path, streamURL, fileSize, magnet, imdbID); err != nil {
		return err
	}
	if invalidate != nil {
		invalidate(path)
	}
	return nil
}

// buildStreamURL constructs the streaming URL for a specific torrent file index.
func buildStreamURL(baseURL, hash string, fileID int) string {
	return fmt.Sprintf("%s/stream?link=%s&index=%d&play", baseURL, hash, fileID)
}
