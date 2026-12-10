package handlers

import (
	"bytes"
	"context"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// x-amz-copy-source is URL-encoded the way a request path is: + is a literal
// plus, and the query is split off before decoding so an encoded ? stays part
// of the key.
func TestParseCopySource(t *testing.T) {
	for _, tc := range []struct {
		raw, bucket, key, versionID string
	}{
		{"/src/plain.txt", "src", "plain.txt", ""},
		{"src/plain.txt", "src", "plain.txt", ""},
		{"/src/dir%20with%20space/%C3%BC-file%2Bplus.txt", "src", "dir with space/ü-file+plus.txt", ""},
		{"/src/a+b", "src", "a+b", ""},
		{"/src/100%25", "src", "100%", ""},
		{"/src/what%3F.txt", "src", "what?.txt", ""},
		{"/src/what%3F.txt?versionId=v%2B1", "src", "what?.txt", "v+1"},
		{"/src/a%20b?versionId=abc", "src", "a b", "abc"},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			bucket, key, versionID, err := ParseCopySource(tc.raw)
			require.NoError(t, err)
			assert.Equal(t, tc.bucket, bucket)
			assert.Equal(t, tc.key, key)
			assert.Equal(t, tc.versionID, versionID)
		})
	}
}

func TestParseCopySourceRejects(t *testing.T) {
	for _, raw := range []string{"", "/src", "/src/", "/src/bad%zz", "/src/a?versionId=%zz"} {
		t.Run(raw, func(t *testing.T) {
			_, _, _, err := ParseCopySource(raw)
			assert.Error(t, err)
		})
	}
}

// AWS copies at most 5 GiB in one CopyObject; a larger source needs
// UploadPartCopy. The source record claims the size, so no test writes 5 GiB,
// and a failing shard read shows whether the copy got as far as the source.
func TestCopyObjectRefusesASourceLargerThanTheCopyLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		size    int64
		refused bool
	}{
		{name: "one byte over the limit", size: 5368709120 + 1, refused: true},
		{name: "exactly the limit", size: 5368709120, refused: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()

			f := newWriteFixture(2, 1)
			srcHash := model.ObjectHash(copyTestBucket, "big")
			place, _, err := f.write(ctx, srcHash, bytes.NewReader(randomBytes(t, 4096)), 4096)
			require.NoError(t, err)
			place.Size = tc.size
			f.publish(t, srcHash, place)
			require.NoError(t, metaPut(ctx, f.mc, model.TableObjects, objectARN(copyTestBucket, "big"), srcHash[:]))

			var sourceRead atomic.Bool
			f.bc.failGetOn = func(uint32) bool {
				sourceRead.Store(true)
				return true
			}

			r := copyObjectRequest(http.MethodPut, "dst", "")
			r.Header.Set("X-Amz-Copy-Source", "/"+copyTestBucket+"/big")
			w := httptest.NewRecorder()
			CopyObject(f.mc, f.bc, f.ring, copyTestCache(), f.cfg).ServeHTTP(w, r)

			var got S3Error
			require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &got), w.Body.String())
			if tc.refused {
				require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
				assert.Equal(t, "InvalidRequest", got.Code)
				assert.Equal(t, "The specified copy source is larger than the maximum allowable size "+
					"for a copy source: 5368709120", got.Message)
				assert.False(t, sourceRead.Load(), "a refused copy must not read its source")
			} else {
				assert.NotEqual(t, "InvalidRequest", got.Code)
				assert.True(t, sourceRead.Load(), "a source at the limit must be copied")
			}

			dstHash := model.ObjectHash(copyTestBucket, "dst")
			_, err = metaGet(ctx, f.mc, model.TableObjects, string(dstHash[:]))
			assert.Error(t, err, "a failed copy must publish no destination placement")
			_, err = metaGet(ctx, f.mc, model.TableObjects, objectARN(copyTestBucket, "dst"))
			assert.Error(t, err, "a failed copy must publish no destination key")
		})
	}
}
