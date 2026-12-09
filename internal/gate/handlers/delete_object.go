package handlers

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/model"
)

// DeletedObjectPrefix keys the tombstones an older release wrote after a
// failed shard fan-out. This release writes none, but the reaper still reads
// them, so a row left from before the upgrade is reclaimed.
const DeletedObjectPrefix = "deleted:"

// DeletedEpochPrefix keys the tombstone a failed scoped delete writes. It does
// not start with DeletedObjectPrefix, so a reaper that scans only the older
// prefix never reads one.
const DeletedEpochPrefix = "deleted-epoch:"

// DeletedObjectKey names the tombstone of one shard set at one generation, so
// a reclaim of one failed delete's row cannot remove another's. The hash and
// fixed-width epoch lead, so no object key can make two rows collide.
func DeletedObjectKey(bucket, key string, objectHash [32]byte, epoch uint64) string {
	return fmt.Sprintf("%s%s/%016x/%s/%s", DeletedEpochPrefix, hex.EncodeToString(objectHash[:]), epoch, bucket, key)
}

// DeletedObjectInfo names the shards a failed fan-out left behind, so the
// reaper sweep can reclaim them once it is safe to. It is load-bearing: once
// the placement record is gone, this is the only record of where the shards
// are.
type DeletedObjectInfo struct {
	Bucket         string          `json:"bucket"`
	Key            string          `json:"key"`
	ObjectHash     [32]byte        `json:"object_hash"`
	DeletedAt      int64           `json:"deleted_at"`       // Unix timestamp
	WriteEpoch     uint64          `json:"write_epoch"`      // The generation whose shards are still owed, zero for a pre-epoch object
	DataShardNodes []config.NodeID `json:"data_shard_nodes"` // Which nodes had data shards
	ParityNodes    []config.NodeID `json:"parity_nodes"`     // Which nodes had parity shards
}

// DeleteObject serves DELETE /{bucket}/{key} with no uploadId.
func DeleteObject(mc MetaClient, bc BlobClient, cache *BucketCache, cfg Config) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		resource, ok := routedObject(w, r)
		if !ok {
			return
		}
		bucket, key := resource.Bucket.Name, resource.Key

		if err := requireBucket(ctx, mc, cache, bucket); err != nil {
			HandleError(w, r, err)
			return
		}

		if err := requireExpectedBucketOwner(ctx, mc, cache, r, bucket); err != nil {
			HandleError(w, r, err)
			return
		}
		if refuseConditionalWrite(w, r) {
			return
		}

		outcome, err := deleteObjectVersion(ctx, mc, bc, cache, cfg, bucket, key, r.URL.Query().Get("versionId"), false)
		if err != nil {
			HandleError(w, r, err)
			return
		}

		if outcome.deleteMarker {
			w.Header().Set(deleteMarkerHeader, "true")
		}
		setVersionIDHeader(w.Header(), outcome.versionID)
		w.WriteHeader(http.StatusNoContent)
	})
}

// deleteStoredObject removes one object: its shards, then the metadata that
// names them. A key that is not there returns model.ErrNoSuchKeyError, which
// the single-object route answers as 404 and the batch route reports as
// deleted — S3's delete is idempotent only in the batch form.
//
// The shard fan-out runs inline, same as ever. Its failure does not fail the
// delete: instead a tombstone naming the shards is written, and the reaper
// sweep reclaims them later. On success no tombstone is written at all, so
// the common path pays nothing extra. A tombstone write that itself fails
// does fail the delete and leaves both index entries in place — once the
// placement record is gone the tombstone would be the only surviving record
// of which nodes hold the shards, and losing it there leaks them permanently.
//
// The caller has already established that the bucket exists.
func deleteStoredObject(ctx context.Context, mc MetaClient, bc BlobClient, bucket, key string) error {
	if err := deleteStoredVersion(ctx, mc, bc, bucket, key, model.ObjectHash(bucket, key)); err != nil {
		if !isNoSuchKey(err) {
			return err
		}
		// A listing row with no placement behind it is still an object to every
		// client that can see it. Refusing to remove it leaves a key nothing can
		// delete and a bucket that can never be emptied, so the listing row is
		// dropped below and only an unlisted key is a genuine 404.
		if _, listErr := metaGet(ctx, mc, model.TableObjects, objectARN(bucket, key)); listErr != nil {
			return err
		}
	}
	if err := metaDelete(ctx, mc, model.TableObjects, objectARN(bucket, key)); err != nil {
		return model.NewS3Error(model.ErrInternalError, err.Error(), 500)
	}
	return nil
}

// deleteStoredVersion removes one shard set and the placement record naming it,
// and nothing else. The listing key is the caller's business: on a versioned
// bucket it may point at a different version than the one being removed, and
// deleting it here would hide an object that is still current.
func deleteStoredVersion(ctx context.Context, mc MetaClient, bc BlobClient, bucket, key string, objectHash [32]byte) error {
	data, err := metaGet(ctx, mc, model.TableObjects, string(objectHash[:]))
	if err != nil {
		return model.ErrNoSuchKeyError.WithResource(key)
	}

	place, err := DecodePlacement(data)
	if err != nil {
		return model.NewS3Error(model.ErrInternalError, "corrupt metadata", 500)
	}

	if err := deleteObject(ctx, bc, bucket, key, objectHash, place); err != nil {
		slog.ErrorContext(ctx, "deleteObject failed", "error", err)

		deletedInfo := DeletedObjectInfo{
			Bucket:         bucket,
			Key:            key,
			ObjectHash:     objectHash,
			DeletedAt:      time.Now().Unix(),
			WriteEpoch:     place.WriteEpoch,
			DataShardNodes: place.DataShardNodes,
			ParityNodes:    place.ParityShardNodes,
		}
		var deletedBuf bytes.Buffer
		if err := gob.NewEncoder(&deletedBuf).Encode(deletedInfo); err != nil {
			return model.NewS3Error(model.ErrInternalError, fmt.Sprintf("encode tombstone: %v", err), 500)
		}
		if err := metaPut(ctx, mc, model.TableObjects, DeletedObjectKey(bucket, key, objectHash, place.WriteEpoch), deletedBuf.Bytes()); err != nil {
			return model.NewS3Error(model.ErrInternalError, err.Error(), 500)
		}
	}

	if err := metaDelete(ctx, mc, model.TableObjects, string(objectHash[:])); err != nil {
		return model.NewS3Error(model.ErrInternalError, err.Error(), 500)
	}

	return nil
}
