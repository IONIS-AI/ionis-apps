package common

import (
	"errors"
	"fmt"
	"net/http"
	"time"
)

// HTTPSClient is the client every downloader uses (IONIS-AI/ionis-apps#82). Go's default client
// follows a redirect from https to plain http without a word, and nothing checked the scheme of a
// URL given by flag: a plaintext response would have been kept in the raw history and loaded into
// bronze. This one refuses any request that is not https, the first or a redirect, before a
// connection is made. A redirect off https is not followed: the caller receives the 3xx response
// and fails on its status, as it does for any status but 200.
func HTTPSClient(timeout time.Duration) *http.Client {
	return httpsClient(timeout, http.DefaultTransport)
}

func httpsClient(timeout time.Duration, next http.RoundTripper) *http.Client {
	return &http.Client{
		Timeout:   timeout,
		Transport: httpsOnly{next},
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if req.URL.Scheme != "https" {
				// Not followed: the caller gets the redirect response itself and fails on its
				// status. Returning an error here would put the Location, which can carry a
				// token, into the *url.Error every caller logs.
				return http.ErrUseLastResponse
			}
			if len(via) >= 10 {
				return errors.New("stopped after 10 redirects")
			}
			return nil
		},
	}
}

// httpsOnly refuses a request that is not https. It is the check that holds whatever the caller
// does: the first request, every redirect, and any later request made with the same client.
type httpsOnly struct{ next http.RoundTripper }

func (h httpsOnly) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Scheme != "https" {
		if r.Body != nil {
			_ = r.Body.Close() // a RoundTripper closes the body, even on error
		}
		return nil, fmt.Errorf("refusing %s://%s: HTTPS only", r.URL.Scheme, r.URL.Host)
	}
	return h.next.RoundTrip(r)
}
