package products

import (
	"context"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/antiwork/gumroad-cli/internal/cmdutil"
	"github.com/antiwork/gumroad-cli/internal/testutil"
)

type productMediaRoundTripperFunc func(*http.Request) (*http.Response, error)

func (f productMediaRoundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestDirectUploadProductMediaRejectsNonHTTPSUploadURL(t *testing.T) {
	var plainHits atomic.Int32
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		plainHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(plain.Close)

	cases := []struct {
		name string
		url  string
	}{
		{name: "plain http", url: plain.URL + "/upload"},
		{name: "missing host", url: "https:///upload"},
		{name: "invalid scheme", url: "ftp://example.com/upload"},
	}

	path := writeMediaFixture(t, "cover.jpg", jpegFixtureContents())
	media, err := describeSingleProductMedia(requestedProductMedia{Kind: productMediaCover, Path: path})
	if err != nil {
		t.Fatalf("describeSingleProductMedia: %v", err)
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			testutil.Setup(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/direct_uploads" {
					t.Fatalf("unexpected request: %s", r.URL.Path)
				}
				testutil.JSON(t, w, map[string]any{
					"signed_id": "signed-1",
					"direct_upload": map[string]any{
						"url": tc.url,
					},
				})
			})

			_, err := directUploadProductMedia(testutil.TestOptions(), testutilClient(t), media)
			if err == nil || !strings.Contains(err.Error(), "HTTPS") {
				t.Fatalf("err = %v, want HTTPS validation error", err)
			}
		})
	}

	if got := plainHits.Load(); got != 0 {
		t.Fatalf("plain HTTP server received %d requests, want 0", got)
	}
}

func TestPutDirectUploadRefusesRedirects(t *testing.T) {
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(target.Close)

	path := writeMediaFixture(t, "cover.jpg", jpegFixtureContents())
	media, err := describeSingleProductMedia(requestedProductMedia{Kind: productMediaCover, Path: path})
	if err != nil {
		t.Fatalf("describeSingleProductMedia: %v", err)
	}

	for _, status := range []int{http.StatusFound, http.StatusTemporaryRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var sourceHits atomic.Int32
			source := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sourceHits.Add(1)
				http.Redirect(w, r, target.URL+"/upload", status)
			}))
			t.Cleanup(source.Close)

			prev := s3HTTPClientForTesting
			s3HTTPClientForTesting = source.Client()
			t.Cleanup(func() { s3HTTPClientForTesting = prev })

			err := putDirectUpload(testutil.TestOptions(), media, source.URL+"/upload", nil)
			if err == nil || !strings.Contains(err.Error(), http.StatusText(status)) {
				t.Fatalf("err = %v, want HTTP %d %s", err, status, http.StatusText(status))
			}
			if got := sourceHits.Load(); got != 1 {
				t.Fatalf("source hits = %d, want 1", got)
			}
		})
	}

	if got := targetHits.Load(); got != 0 {
		t.Fatalf("redirect target received %d hits, want 0", got)
	}
}

func TestPutDirectUploadRetriesTransientFailureWithFullBody(t *testing.T) {
	var calls atomic.Int32
	var mu sync.Mutex
	var bodySizes []int

	s3 := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodySizes = append(bodySizes, len(body))
		mu.Unlock()
		if n < productMediaDirectUploadMaxAttempts {
			http.Error(w, "try again", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(s3.Close)

	prev := s3HTTPClientForTesting
	s3HTTPClientForTesting = s3.Client()
	t.Cleanup(func() { s3HTTPClientForTesting = prev })

	contents := jpegFixtureContents()
	path := writeMediaFixture(t, "cover.jpg", contents)
	media, err := describeSingleProductMedia(requestedProductMedia{Kind: productMediaCover, Path: path})
	if err != nil {
		t.Fatalf("describeSingleProductMedia: %v", err)
	}

	if err := putDirectUpload(testutil.TestOptions(), media, s3.URL+"/upload", nil); err != nil {
		t.Fatalf("putDirectUpload: %v", err)
	}
	if got := calls.Load(); got != productMediaDirectUploadMaxAttempts {
		t.Fatalf("S3 calls = %d, want %d", got, productMediaDirectUploadMaxAttempts)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodySizes) != productMediaDirectUploadMaxAttempts {
		t.Fatalf("body sizes = %v, want %d attempts", bodySizes, productMediaDirectUploadMaxAttempts)
	}
	for i, size := range bodySizes {
		if size != len(contents) {
			t.Fatalf("attempt %d body size = %d, want %d", i+1, size, len(contents))
		}
	}
}

func TestPutDirectUploadTimesOutEachAttemptAndRetries(t *testing.T) {
	var calls atomic.Int32
	prevClient := s3HTTPClientForTesting
	s3HTTPClientForTesting = &http.Client{Transport: productMediaRoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		<-r.Context().Done()
		return nil, r.Context().Err()
	})}
	t.Cleanup(func() { s3HTTPClientForTesting = prevClient })

	prevTimeout := productMediaDirectUploadAttemptTimeout
	productMediaDirectUploadAttemptTimeout = 10 * time.Millisecond
	t.Cleanup(func() { productMediaDirectUploadAttemptTimeout = prevTimeout })

	path := writeMediaFixture(t, "cover.jpg", jpegFixtureContents())
	media, err := describeSingleProductMedia(requestedProductMedia{Kind: productMediaCover, Path: path})
	if err != nil {
		t.Fatalf("describeSingleProductMedia: %v", err)
	}

	err = putDirectUpload(cmdutil.Options{Context: context.Background()}, media, "https://example.com/upload?X-Amz-Signature=do-not-log", nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if strings.Contains(err.Error(), "do-not-log") {
		t.Fatalf("error leaked presigned query parameter: %q", err.Error())
	}
	if got := calls.Load(); got != productMediaDirectUploadMaxAttempts {
		t.Fatalf("S3 calls = %d, want %d", got, productMediaDirectUploadMaxAttempts)
	}
}

func TestPutDirectUploadDoesNotRetryPermanentErrors(t *testing.T) {
	path := writeMediaFixture(t, "cover.jpg", jpegFixtureContents())
	media, err := describeSingleProductMedia(requestedProductMedia{Kind: productMediaCover, Path: path})
	if err != nil {
		t.Fatalf("describeSingleProductMedia: %v", err)
	}

	t.Run("403 forbidden", func(t *testing.T) {
		var calls atomic.Int32
		s3 := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			http.Error(w, "signature expired", http.StatusForbidden)
		}))
		t.Cleanup(s3.Close)

		prev := s3HTTPClientForTesting
		s3HTTPClientForTesting = s3.Client()
		t.Cleanup(func() { s3HTTPClientForTesting = prev })

		err := putDirectUpload(testutil.TestOptions(), media, s3.URL+"/upload", nil)
		if err == nil || !strings.Contains(err.Error(), "signature expired") {
			t.Fatalf("err = %v, want HTTP 403 error", err)
		}
		if got := calls.Load(); got != 1 {
			t.Fatalf("S3 calls = %d, want 1", got)
		}
	})

	t.Run("certificate error", func(t *testing.T) {
		var calls atomic.Int32
		prev := s3HTTPClientForTesting
		s3HTTPClientForTesting = &http.Client{Transport: productMediaRoundTripperFunc(func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			return nil, x509.UnknownAuthorityError{}
		})}
		t.Cleanup(func() { s3HTTPClientForTesting = prev })

		err := putDirectUpload(testutil.TestOptions(), media, "https://example.com/upload?X-Amz-Signature=do-not-log", nil)
		if err == nil {
			t.Fatal("expected certificate error")
		}
		if strings.Contains(err.Error(), "do-not-log") {
			t.Fatalf("error leaked presigned query parameter: %q", err.Error())
		}
		if got := calls.Load(); got != 1 {
			t.Fatalf("S3 calls = %d, want 1", got)
		}
	})
}

func TestPutDirectUploadAcceptsNilContext(t *testing.T) {
	s3 := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(s3.Close)

	prev := s3HTTPClientForTesting
	s3HTTPClientForTesting = s3.Client()
	t.Cleanup(func() { s3HTTPClientForTesting = prev })

	path := writeMediaFixture(t, "cover.jpg", jpegFixtureContents())
	media, err := describeSingleProductMedia(requestedProductMedia{Kind: productMediaCover, Path: path})
	if err != nil {
		t.Fatalf("describeSingleProductMedia: %v", err)
	}

	if err := putDirectUpload(cmdutil.Options{}, media, s3.URL+"/upload", nil); err != nil {
		t.Fatalf("putDirectUpload with nil context: %v", err)
	}
}

func TestPutDirectUploadCanceledContextMakesNoRequest(t *testing.T) {
	var calls atomic.Int32
	s3 := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(s3.Close)

	prev := s3HTTPClientForTesting
	s3HTTPClientForTesting = s3.Client()
	t.Cleanup(func() { s3HTTPClientForTesting = prev })

	path := writeMediaFixture(t, "cover.jpg", jpegFixtureContents())
	media, err := describeSingleProductMedia(requestedProductMedia{Kind: productMediaCover, Path: path})
	if err != nil {
		t.Fatalf("describeSingleProductMedia: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = putDirectUpload(cmdutil.Options{Context: ctx}, media, s3.URL+"/upload", nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("S3 calls = %d, want 0", got)
	}
}

func TestProductMediaDirectUploadTransportErrorRedactsPresignedURL(t *testing.T) {
	presignedURL := "https://example.com/upload?X-Amz-Signature=do-not-log"
	err := &productMediaUploadTransportError{Cause: &url.Error{Op: http.MethodPut, URL: presignedURL, Err: context.DeadlineExceeded}}
	if strings.Contains(err.Error(), presignedURL) || strings.Contains(err.Error(), "do-not-log") {
		t.Fatalf("error leaked presigned URL: %q", err.Error())
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error lost cause: %v", err)
	}

	plainErr := &productMediaUploadTransportError{Cause: errors.New("broken pipe")}
	if !strings.Contains(plainErr.Error(), "broken pipe") {
		t.Fatalf("unexpected error: %q", plainErr.Error())
	}
}

func TestProductMediaDirectUploadHTTPClientUsesAttemptTimeout(t *testing.T) {
	prev := s3HTTPClientForTesting
	s3HTTPClientForTesting = nil
	t.Cleanup(func() { s3HTTPClientForTesting = prev })

	client := productMediaDirectUploadHTTPClient()
	if client.Timeout != productMediaDirectUploadAttemptTimeout {
		t.Fatalf("client timeout = %s, want %s", client.Timeout, productMediaDirectUploadAttemptTimeout)
	}
	if client.CheckRedirect == nil || !errors.Is(client.CheckRedirect(nil, nil), http.ErrUseLastResponse) {
		t.Fatal("client must refuse redirects with http.ErrUseLastResponse")
	}
}

func TestProductMediaUploadRetryPolicyAndCancelWait(t *testing.T) {
	if isRetryableProductMediaUploadError(errors.New("plain error")) {
		t.Fatal("plain errors must not be retried")
	}
	if !isRetryableProductMediaUploadError(&productMediaUploadTransportError{Cause: &net.DNSError{IsTimeout: true}}) {
		t.Fatal("transient network errors must be retried")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := waitForProductMediaUploadRetry(ctx, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}
