package polytransit

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

var safeTokenRE = regexp.MustCompile(`^[\x21-\x7e]+$`)

// TokenFunc returns the registry bearer token. It is asked before every request, so a rotated token is picked up without a
// restart. The token is never logged or put in an error message.
type TokenFunc func(ctx context.Context) (string, error)

type registryContract struct {
	Name          string          `json:"name"`
	Version       string          `json:"version"`
	SchemaType    string          `json:"schemaType"`
	SchemaVersion string          `json:"schemaVersion"`
	Schema        json.RawMessage `json:"schema"`
	Hash          string          `json:"hash"`
}

type registryClient struct {
	base  string
	http  *http.Client
	token TokenFunc
}

func newRegistryClient(baseURL string, token TokenFunc) *registryClient {
	return &registryClient{base: strings.TrimRight(baseURL, "/"), http: &http.Client{Timeout: 10 * time.Second}, token: token}
}

// get fetches one contract (protocol section 8). Used at startup and by runtime refresh, never per message. Its errors are
// *StartupError values; NotFound and Rejected say what a refresh should report.
func (r *registryClient) get(ctx context.Context, id ContractIdentity) (*registryContract, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/contracts/%s/%s", r.base, url.PathEscape(id.Name), url.PathEscape(id.Version)), nil)
	if err != nil {
		return nil, &StartupError{Message: fmt.Sprintf("invalid registry URL: %v", err)}
	}
	if r.token != nil {
		token, err := r.token(ctx)
		if err != nil {
			return nil, &StartupError{Message: "the registry token could not be obtained: " + err.Error()}
		}
		if token = strings.TrimSpace(token); token != "" { // a mounted secret usually ends in a newline
			if !safeTokenRE.MatchString(token) {
				// Checked here so the HTTP library never sees (and reports) a bad value: the message must not contain the token.
				return nil, &StartupError{Message: "the configured registry token contains whitespace or non-ASCII characters and is not a valid bearer token"}
			}
			req.Header.Set("Authorization", "Bearer "+token)
		}
	}
	resp, err := r.http.Do(req)
	if err != nil {
		return nil, &StartupError{Message: fmt.Sprintf("contract registry unreachable while loading %s: %v", id, scrub(err)), Cause: err, Transient: true}
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return nil, &StartupError{Message: fmt.Sprintf("contract %s is not registered in the contract registry", id), NotFound: true}
	case http.StatusUnauthorized:
		return nil, &StartupError{Message: fmt.Sprintf("contract registry rejected the credentials for %s (HTTP 401): the token is missing, expired or not valid for the registry. Set RegistryToken", id)}
	case http.StatusForbidden:
		return nil, &StartupError{Message: fmt.Sprintf("contract registry refused access to %s (HTTP 403): the token needs the contracts:read scope and the contract's namespace", id)}
	default:
		// A gateway error or an overloaded registry (a rollout, a restart) is worth retrying; any other status is not.
		transient := resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusRequestTimeout
		return nil, &StartupError{Message: fmt.Sprintf("contract registry returned %d for %s", resp.StatusCode, id), Transient: transient}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, &StartupError{Message: fmt.Sprintf("contract registry unreachable while loading %s: %v", id, scrub(err)), Cause: err, Transient: true}
	}
	var c registryContract
	if err := json.Unmarshal(body, &c); err != nil || len(c.Schema) == 0 {
		return nil, &StartupError{Message: fmt.Sprintf("contract registry returned a malformed contract for %s", id), Rejected: true}
	}
	if c.SchemaType != "json-schema" || c.SchemaVersion != "2020-12" {
		return nil, &StartupError{Message: fmt.Sprintf("contract %s uses unsupported schema %s/%s", id, c.SchemaType, c.SchemaVersion), Rejected: true}
	}
	return &c, nil
}

// scrub returns the error text without the request URL that net/http adds (it can carry credentials in a userinfo part).
func scrub(err error) string {
	if ue, ok := err.(*url.Error); ok {
		return ue.Err.Error()
	}
	return err.Error()
}
