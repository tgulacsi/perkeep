/*
Copyright 2026 The Perkeep Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package immich

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"perkeep.org/pkg/blob"
	"perkeep.org/pkg/blobserver"
	"perkeep.org/pkg/schema"
	"perkeep.org/pkg/sorted"
)

func immichTestUploadContext(t *testing.T, h *Handler, token string, ctx context.Context, data string) *httptest.ResponseRecorder {
	t.Helper()
	body, contentType := immichUploadBody(t, data, nil)
	r := httptest.NewRequest("POST", h.prefix+"assets", body).WithContext(ctx)
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", contentType)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func immichCancelTestChunk(t *testing.T, h *Handler, fileRef blob.Ref) blob.Ref {
	t.Helper()
	fr, err := schema.NewFileReader(context.Background(), h.storage, fileRef)
	if err != nil {
		t.Fatal(err)
	}
	defer fr.Close()
	var chunk blob.Ref
	if err := fr.ForeachChunk(context.Background(), func(_ []blob.Ref, part schema.BytesPart) error {
		if part.BlobRef.Valid() {
			chunk = part.BlobRef
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !chunk.Valid() {
		t.Fatal("fixture original has no blob chunk")
	}
	return chunk
}

type immichBlockingFetchStorage struct {
	blobserver.Storage
	ref     blob.Ref
	entered chan struct{}
	release chan struct{}
}

func (s *immichBlockingFetchStorage) Fetch(ctx context.Context, br blob.Ref) (io.ReadCloser, uint32, error) {
	if br == s.ref {
		select {
		case s.entered <- struct{}{}:
		default:
		}
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
	}
	return s.Storage.Fetch(ctx, br)
}

func immichCloseOnce(ch chan struct{}) func() {
	var once sync.Once
	return func() { once.Do(func() { close(ch) }) }
}

func immichCancelTestWait(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func TestImmichUploadCancelWaitingForLock(t *testing.T) {
	h := newImmichTestHandler(t)
	token := immichTestLogin(t, h)
	const original = "duplicate upload holds the publication lock during verification"
	w := immichTestUpload(t, h, token, original, nil)
	id := immichUploadedID(t, w, 201)
	a := immichDedupAsset(t, h, id)
	chunk := immichCancelTestChunk(t, h, a.FileRef)

	primary := h.storage.(*immichTestStorage)
	blocked := &immichBlockingFetchStorage{
		Storage: primary, ref: chunk,
		entered: make(chan struct{}, 1), release: make(chan struct{}),
	}
	release := immichCloseOnce(blocked.release)
	t.Cleanup(release)
	h.storage = blocked

	holderCtx, holderCancel := context.WithCancel(context.Background())
	defer holderCancel()
	holderDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		holderDone <- immichTestUploadContext(t, h, token, holderCtx, original)
	}()
	immichCancelTestWait(t, blocked.entered, "holder verification fetch")

	queuedCtx, queuedCancel := context.WithCancel(context.Background())
	queuedDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		queuedDone <- immichTestUploadContext(t, h, token, queuedCtx, "upload canceled while queued")
	}()

	syncCtx, syncCancel := context.WithCancel(context.Background())
	syncDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		data := strings.NewReader(`{"types":["AssetsV2"]}`)
		r := httptest.NewRequest("POST", h.prefix+"sync/stream", data).WithContext(syncCtx)
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		syncDone <- w
	}()

	queuedCancel()
	syncCancel()
	for what, ch := range map[string]chan *httptest.ResponseRecorder{
		"queued upload": queuedDone,
		"queued sync":   syncDone,
	} {
		select {
		case got := <-ch:
			if got.Code != immichClientCanceledStatus {
				t.Fatalf("%s after cancel = %d %s; want %d", what, got.Code, got.Body, immichClientCanceledStatus)
			}
			if strings.Contains(got.Body.String(), "Perkeep storage error") {
				t.Fatalf("%s reported a storage error: %s", what, got.Body)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s stayed blocked behind the upload lock after cancellation", what)
		}
	}

	release()
	holder := <-holderDone
	if holder.Code != 200 {
		t.Fatalf("holder duplicate upload = %d %s", holder.Code, holder.Body)
	}
	h.storage = primary
	if w := immichTestUpload(t, h, token, "upload after canceled waiters", nil); w.Code != 201 {
		t.Fatalf("upload after release = %d %s", w.Code, w.Body)
	}
}

func TestImmichUploadCancelHolderReleasesLock(t *testing.T) {
	t.Run("verify", func(t *testing.T) {
		h := newImmichTestHandler(t)
		token := immichTestLogin(t, h)
		const original = "slow verification canceled by its client"
		w := immichTestUpload(t, h, token, original, nil)
		id := immichUploadedID(t, w, 201)
		a := immichDedupAsset(t, h, id)
		chunk := immichCancelTestChunk(t, h, a.FileRef)

		primary := h.storage.(*immichTestStorage)
		blocked := &immichBlockingFetchStorage{
			Storage: primary, ref: chunk,
			entered: make(chan struct{}, 1), release: make(chan struct{}),
		}
		release := immichCloseOnce(blocked.release)
		t.Cleanup(release)
		h.storage = blocked

		holderCtx, holderCancel := context.WithCancel(context.Background())
		defer holderCancel()
		holderDone := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			holderDone <- immichTestUploadContext(t, h, token, holderCtx, original)
		}()
		immichCancelTestWait(t, blocked.entered, "verification fetch")

		queuedDone := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			queuedDone <- immichTestUpload(t, h, token, "upload queued behind canceled holder", nil)
		}()

		holderCancel()
		select {
		case got := <-holderDone:
			if got.Code != immichClientCanceledStatus {
				t.Fatalf("canceled holder = %d %s; want %d", got.Code, got.Body, immichClientCanceledStatus)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("canceled holder did not abort verification")
		}
		select {
		case got := <-queuedDone:
			if got.Code != 201 {
				t.Fatalf("queued upload after holder cancel = %d %s", got.Code, got.Body)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("queued upload stayed blocked after holder canceled")
		}
		h.storage = primary
		// The canceled holder never allocated a sequence or mutated receipts.
		if got, err := h.metadata.Get("sequence"); err != nil || got != "2" {
			t.Fatalf("sequence after canceled holder = %q, %v; want 2", got, err)
		}
	})

	t.Run("legacy-migration", func(t *testing.T) {
		h := newImmichTestHandler(t)
		token := immichTestLogin(t, h)
		const original = "legacy receipt migration canceled by its client"
		w := immichTestUpload(t, h, token, original, nil)
		id := immichUploadedID(t, w, 201)
		a := immichDedupAsset(t, h, id)
		chunk := immichCancelTestChunk(t, h, a.FileRef)
		immichTestUseMemoryMetadata(t, h)
		immichDedupMakeLegacy(t, h, a)

		primary := h.storage.(*immichTestStorage)
		blocked := &immichBlockingFetchStorage{
			Storage: primary, ref: chunk,
			entered: make(chan struct{}, 1), release: make(chan struct{}),
		}
		release := immichCloseOnce(blocked.release)
		t.Cleanup(release)
		h.storage = blocked
		holderCtx, holderCancel := context.WithCancel(context.Background())
		defer holderCancel()
		holderDone := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			holderDone <- immichTestUploadContext(t, h, token, holderCtx, original)
		}()
		immichCancelTestWait(t, blocked.entered, "legacy migration fetch")
		holderCancel()
		select {
		case got := <-holderDone:
			if got.Code != immichClientCanceledStatus {
				t.Fatalf("canceled legacy migration = %d %s; want %d", got.Code, got.Body, immichClientCanceledStatus)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("canceled legacy migration did not abort")
		}
		// Lock was released and a retry can complete the migration.
		h.storage = primary
		if got := immichUploadedID(t, immichTestUpload(t, h, token, original, nil), 200); got != id {
			t.Fatalf("retry migration ID = %s, want %s", got, id)
		}
	})
}

type immichCancelOnClaimStorage struct {
	*immichTestStorage
	cancel   context.CancelFunc
	canceled bool
}

func (s *immichCancelOnClaimStorage) ReceiveBlob(ctx context.Context, br blob.Ref, src io.Reader) (blob.SizedRef, error) {
	data, err := io.ReadAll(src)
	if err != nil {
		return blob.SizedRef{}, err
	}
	var meta struct{ CamliType string }
	if !s.canceled && json.Unmarshal(data, &meta) == nil && meta.CamliType == "claim" {
		s.canceled = true
		s.cancel()
	}
	return s.immichTestStorage.ReceiveBlob(ctx, br, bytes.NewReader(data))
}

func TestImmichCommitBatchContextLateCancelCompletes(t *testing.T) {
	h := newImmichTestHandler(t)
	primary := h.storage.(*immichTestStorage)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	storage := &immichCancelOnClaimStorage{immichTestStorage: primary, cancel: cancel}
	h.storage = storage

	b := h.metadata.BeginBatch()
	b.Set("session|late-cancel", "kept")
	state := h.metadata.(*immichState)
	if err := state.CommitBatchContext(ctx, b); err != nil {
		t.Fatalf("CommitBatchContext after claim cancellation = %v", err)
	}
	if !storage.canceled {
		t.Fatal("claim publication was not reached")
	}
	if got, err := h.metadata.Get("session|late-cancel"); err != nil || got != "kept" {
		t.Fatalf("committed session = %q, %v", got, err)
	}
	if state.poison != nil {
		t.Fatalf("late cancellation poisoned state: %v", state.poison)
	}
}

type immichCancelBeforePublishStorage struct {
	blobserver.Storage
	cancel   context.CancelFunc
	canceled bool
}

func (s *immichCancelBeforePublishStorage) ReceiveBlob(ctx context.Context, br blob.Ref, src io.Reader) (blob.SizedRef, error) {
	if !s.canceled {
		s.canceled = true
		s.cancel()
		if err := ctx.Err(); err != nil {
			return blob.SizedRef{}, err
		}
	}
	return s.Storage.ReceiveBlob(ctx, br, src)
}

func TestImmichCommitBatchContextPrePublishCancelDoesNotPoison(t *testing.T) {
	h := newImmichTestHandler(t)
	primary := h.storage.(*immichTestStorage)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	storage := &immichCancelBeforePublishStorage{Storage: primary, cancel: cancel}
	h.storage = storage

	b := h.metadata.BeginBatch()
	b.Set("session|pre-publish-cancel", "discarded")
	state := h.metadata.(*immichState)
	if err := state.CommitBatchContext(ctx, b); !errors.Is(err, context.Canceled) {
		t.Fatalf("CommitBatchContext before publication = %v; want context.Canceled", err)
	}
	if !storage.canceled {
		t.Fatal("pre-publication payload write was not reached")
	}
	if state.poison != nil {
		t.Fatalf("pre-publication cancellation poisoned state: %v", state.poison)
	}
	if _, err := h.metadata.Get("session|pre-publish-cancel"); !errors.Is(err, sorted.ErrNotFound) {
		t.Fatalf("canceled pre-publication left state: %v", err)
	}
	h.storage = primary
	if err := h.metadata.Set("session|after-cancel", "still usable"); err != nil {
		t.Fatalf("state unusable after pre-publication cancellation: %v", err)
	}
}
