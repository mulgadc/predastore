package handlers

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/stretchr/testify/require"
)

// staleVersioningMeta is a follower that has not applied the last change to one
// bucket's versioning status, so its Get still answers with the old status.
type staleVersioningMeta struct {
	*fakeMeta

	key   string
	stale string
}

var _ MetaClient = (*staleVersioningMeta)(nil)

func (m *staleVersioningMeta) Get(ctx context.Context, key string) ([]byte, error) {
	if key == m.key {
		return []byte(m.stale), nil
	}
	return m.fakeMeta.Get(ctx, key)
}

// Another gate enables versioning on a suspended bucket. The next write on this
// gate, which has no cached status, must keep the null version. A follower that
// has not applied the change still says Suspended, which would replace it.
func TestAColdCacheWriteActsOnTheLeadersVersioningStatus(t *testing.T) {
	f := newHandlerFixture("bucket")
	require.Equal(t, http.StatusOK, f.putVersioning(t, "bucket", VersioningSuspended).Code)
	require.Equal(t, http.StatusOK, f.put("bucket", "doc", []byte("first")).Code)

	require.NoError(t, metaPut(context.Background(), f.mc, model.TableBucketVersioning, "bucket",
		[]byte(VersioningEnabled)))

	follower := &staleVersioningMeta{
		fakeMeta: f.mc,
		key:      TableKey(model.TableBucketVersioning, "bucket"),
		stale:    VersioningSuspended,
	}
	cold := NewBucketCache([]BucketConfig{{Name: "bucket"}})
	body := []byte("second")
	req := httptest.NewRequest(http.MethodPut, "/bucket/doc", bytes.NewReader(body)).
		WithContext(objectCtx("bucket", "doc"))
	req.ContentLength = int64(len(body))
	rr := httptest.NewRecorder()
	PutObject(follower, f.bc, f.ring, cold, f.cfg).ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

	require.Len(t, f.listVersions(t, "bucket").Versions, 2,
		"the write after the enable must not replace the null version")
}
