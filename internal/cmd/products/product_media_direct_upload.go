package products

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/antiwork/gumroad-cli/internal/api"
	"github.com/antiwork/gumroad-cli/internal/cmdutil"
)

const (
	productMediaDirectUploadMaxAttempts       = 3
	productMediaDirectUploadInitialRetryDelay = 100 * time.Millisecond
	productMediaDirectUploadMaxRetryDelay     = 500 * time.Millisecond
)

var productMediaDirectUploadAttemptTimeout = 2 * time.Minute

type productMediaUploadStatusError struct {
	StatusCode int
	Message    string
}

type productMediaUploadTransportError struct {
	Cause error
}

func (e *productMediaUploadStatusError) Error() string {
	return fmt.Sprintf("direct upload failed with HTTP %d: %s", e.StatusCode, e.Message)
}

func (e *productMediaUploadTransportError) Error() string {
	var urlErr *url.Error
	if errors.As(e.Cause, &urlErr) {
		return fmt.Sprintf("direct upload failed during %s: %v", urlErr.Op, urlErr.Err)
	}
	return "direct upload failed: " + e.Cause.Error()
}

func (e *productMediaUploadTransportError) Unwrap() error {
	return e.Cause
}

func directUploadProductMedia(opts cmdutil.Options, client *api.Client, media plannedProductMedia) (string, error) {
	params := url.Values{}
	params.Set("blob[filename]", media.Filename)
	params.Set("blob[byte_size]", strconv.FormatInt(media.Size, 10))
	params.Set("blob[checksum]", media.Checksum)
	params.Set("blob[content_type]", media.ContentType)

	data, err := client.Post("/direct_uploads", params)
	if err != nil {
		return "", err
	}
	resp, err := cmdutil.DecodeJSON[directUploadResponse](data)
	if err != nil {
		return "", err
	}
	if resp.SignedID == "" {
		return "", fmt.Errorf("direct upload response did not include signed_id")
	}
	if resp.DirectUpload.URL == "" {
		return "", fmt.Errorf("direct upload response did not include upload URL")
	}
	if err := validateProductMediaDirectUploadURL(resp.DirectUpload.URL); err != nil {
		return "", err
	}
	if err := putDirectUpload(opts, media, resp.DirectUpload.URL, resp.DirectUpload.Headers); err != nil {
		return "", err
	}
	return resp.SignedID, nil
}

func validateProductMediaDirectUploadURL(rawURL string) error {
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" {
		return fmt.Errorf("direct upload response did not include a valid HTTPS upload URL")
	}
	return nil
}

func productMediaDirectUploadHTTPClient() *http.Client {
	var client *http.Client
	if s3HTTPClientForTesting != nil {
		clone := *s3HTTPClientForTesting
		client = &clone
	} else {
		client = &http.Client{Timeout: productMediaDirectUploadAttemptTimeout}
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return client
}

func putDirectUpload(opts cmdutil.Options, media plannedProductMedia, uploadURL string, headers map[string]string) error {
	ctx := opts.Context
	if ctx == nil {
		ctx = context.Background()
	}
	client := productMediaDirectUploadHTTPClient()
	var lastErr error

	for attempt := 0; attempt < productMediaDirectUploadMaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := putDirectUploadAttempt(ctx, client, media, uploadURL, headers)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return err
		}
		if !isRetryableProductMediaUploadError(err) {
			return err
		}
		lastErr = err
		if attempt+1 < productMediaDirectUploadMaxAttempts {
			if err := waitForProductMediaUploadRetry(ctx, attempt); err != nil {
				return err
			}
		}
	}

	return fmt.Errorf("direct upload failed after %d attempts: %w", productMediaDirectUploadMaxAttempts, lastErr)
}

func putDirectUploadAttempt(ctx context.Context, client *http.Client, media plannedProductMedia, uploadURL string, headers map[string]string) error {
	attemptCtx, cancel := context.WithTimeout(ctx, productMediaDirectUploadAttemptTimeout)
	defer cancel()

	file, err := os.Open(media.Path)
	if err != nil {
		return fmt.Errorf("could not open %s: %w", productMediaNoun(media.requestedProductMedia), err)
	}
	defer func() { _ = file.Close() }()

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodPut, uploadURL, file)
	if err != nil {
		return fmt.Errorf("could not create direct upload request: %w", err)
	}
	req.ContentLength = media.Size
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", media.ContentType)
	}
	if req.Header.Get("Content-MD5") == "" {
		req.Header.Set("Content-MD5", media.Checksum)
	}

	resp, err := client.Do(req)
	if err != nil {
		return &productMediaUploadTransportError{Cause: err}
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}

	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxDirectUploadErrorBody))
	message := strings.TrimSpace(string(body))
	if message == "" {
		message = http.StatusText(resp.StatusCode)
	}
	if message == "" {
		message = "request rejected"
	}
	return &productMediaUploadStatusError{StatusCode: resp.StatusCode, Message: message}
}

func isRetryableProductMediaUploadError(err error) bool {
	var statusErr *productMediaUploadStatusError
	if errors.As(err, &statusErr) {
		return statusErr.StatusCode == http.StatusRequestTimeout ||
			statusErr.StatusCode == http.StatusConflict ||
			statusErr.StatusCode == http.StatusTooEarly ||
			statusErr.StatusCode == http.StatusTooManyRequests ||
			statusErr.StatusCode >= 500
	}
	var transportErr *productMediaUploadTransportError
	if !errors.As(err, &transportErr) {
		return false
	}
	if errors.Is(transportErr.Cause, context.DeadlineExceeded) {
		return true
	}
	var unknownAuthority x509.UnknownAuthorityError
	var hostnameError x509.HostnameError
	var certificateError x509.CertificateInvalidError
	if errors.As(transportErr.Cause, &unknownAuthority) ||
		errors.As(transportErr.Cause, &hostnameError) ||
		errors.As(transportErr.Cause, &certificateError) {
		return false
	}
	var networkErr net.Error
	return errors.As(transportErr.Cause, &networkErr)
}

func waitForProductMediaUploadRetry(ctx context.Context, attempt int) error {
	delay := productMediaDirectUploadInitialRetryDelay << attempt
	if delay > productMediaDirectUploadMaxRetryDelay {
		delay = productMediaDirectUploadMaxRetryDelay
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
