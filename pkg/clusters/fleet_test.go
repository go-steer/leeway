// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clusters

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"golang.org/x/oauth2"
	container "google.golang.org/api/container/v1"
	gkehub "google.golang.org/api/gkehub/v1"
	"google.golang.org/api/googleapi"
)

func gkeMembership(link string) *gkehub.Membership {
	return &gkehub.Membership{
		Endpoint: &gkehub.MembershipEndpoint{
			GkeCluster: &gkehub.GkeCluster{ResourceLink: link},
		},
	}
}

func dnsCluster(name, location, dns string, autopilot bool) *container.Cluster {
	c := &container.Cluster{
		Name:     name,
		Location: location,
		ControlPlaneEndpointsConfig: &container.ControlPlaneEndpointsConfig{
			DnsEndpointConfig: &container.DNSEndpointConfig{
				Endpoint:             dns,
				AllowExternalTraffic: true,
			},
		},
	}
	if autopilot {
		c.Autopilot = &container.Autopilot{Enabled: true}
	}
	return c
}

func TestParseClusterRef_RejectsFleetPrefix(t *testing.T) {
	t.Parallel()
	if id, ok := ParseClusterRef("fleet:host-proj/us-central1/prod"); ok {
		t.Fatalf("ParseClusterRef(fleet:...) = (%+v, true), want false", id)
	}
}

func TestResolve_FleetScope_MultiProjectAndFiltering(t *testing.T) {
	t.Setenv(CredentialProxyURLEnv, "")
	t.Setenv(BrokerURLEnv, "")

	var (
		mu            sync.Mutex
		listedParents []string
		gotHubParent  string
	)
	members := []*gkehub.Membership{
		gkeMembership("//container.googleapis.com/projects/proj-b/zones/us-east1-b/clusters/beta"),
		gkeMembership("//container.googleapis.com/projects/proj-a/locations/us-central1/clusters/alpha"),
		{Endpoint: &gkehub.MembershipEndpoint{}}, // non-GKE / attached cluster
		{Endpoint: &gkehub.MembershipEndpoint{GkeCluster: &gkehub.GkeCluster{
			ResourceLink:   "//container.googleapis.com/projects/proj-a/locations/us-west1/clusters/gone",
			ClusterMissing: true,
		}}},
		gkeMembership("not-a-valid-resource-link"),
		gkeMembership("//container.googleapis.com/projects/../escape/locations/us-central1/clusters/bad"),
	}

	listGKE := func(_ context.Context, parent string) ([]*container.Cluster, error) {
		mu.Lock()
		listedParents = append(listedParents, parent)
		mu.Unlock()
		switch parent {
		case "projects/proj-a/locations/-":
			return []*container.Cluster{
				dnsCluster("alpha", "us-central1", "alpha.gke.goog", true),
				dnsCluster("not-in-fleet", "us-central1", "other.gke.goog", false),
			}, nil
		case "projects/proj-b/locations/-":
			return []*container.Cluster{
				dnsCluster("beta", "us-east1-b", "beta.gke.goog", false),
			}, nil
		default:
			return nil, nil
		}
	}
	staticTS := func(context.Context) (oauth2.TokenSource, error) {
		return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "tok"}), nil
	}

	got, err := Resolve(context.Background(), Options{
		ClustersFrom: "fleet:host-proj",
		ListFleetMemberships: func(_ context.Context, parent string) ([]*gkehub.Membership, error) {
			gotHubParent = parent
			return members, nil
		},
		ListGKE:     listGKE,
		TokenSource: staticTS,
	})
	if err != nil {
		t.Fatalf("Resolve(fleet:host-proj): %v", err)
	}
	if gotHubParent != "projects/host-proj/locations/-" {
		t.Errorf("hub parent = %q, want projects/host-proj/locations/-", gotHubParent)
	}
	if len(got) != 2 {
		t.Fatalf("got %d clusters, want 2: %+v", len(got), got)
	}
	if got[0].Identity.String() != "proj-a/us-central1/alpha" || !got[0].Autopilot {
		t.Errorf("cluster[0] = %+v, want proj-a/us-central1/alpha (autopilot=true)", got[0])
	}
	if got[1].Identity.String() != "proj-b/us-east1-b/beta" || got[1].Autopilot {
		t.Errorf("cluster[1] = %+v, want proj-b/us-east1-b/beta (autopilot=false)", got[1])
	}
	slices.Sort(listedParents)
	wantParents := []string{"projects/proj-a/locations/-", "projects/proj-b/locations/-"}
	if !slices.Equal(listedParents, wantParents) {
		t.Errorf("listedParents = %v, want %v", listedParents, wantParents)
	}

	// Filtering with --clusters must filter memberships before listing irrelevant projects.
	listedParents = nil
	filtered, err := Resolve(context.Background(), Options{
		ClustersFrom: "fleet:host-proj",
		Clusters:     "beta",
		ListFleetMemberships: func(_ context.Context, _ string) ([]*gkehub.Membership, error) {
			return members, nil
		},
		ListGKE:     listGKE,
		TokenSource: staticTS,
	})
	if err != nil {
		t.Fatalf("Resolve(fleet:host-proj, filter=beta): %v", err)
	}
	if len(filtered) != 1 || filtered[0].Identity.String() != "proj-b/us-east1-b/beta" {
		t.Fatalf("filtered = %+v, want [proj-b/us-east1-b/beta]", filtered)
	}
	if !slices.Equal(listedParents, []string{"projects/proj-b/locations/-"}) {
		t.Errorf("filtered listedParents = %v, want only proj-b", listedParents)
	}

	// Combining fleet:host-proj and proj-a deduplicates alpha and includes not-in-fleet.
	combined, err := Resolve(context.Background(), Options{
		ClustersFrom: "fleet:host-proj,proj-a",
		ListFleetMemberships: func(_ context.Context, _ string) ([]*gkehub.Membership, error) {
			return members, nil
		},
		ListGKE:     listGKE,
		TokenSource: staticTS,
	})
	if err != nil {
		t.Fatalf("Resolve(fleet:host-proj,proj-a): %v", err)
	}
	if len(combined) != 3 {
		t.Fatalf("combined got %d clusters, want 3 (deduplicated): %+v", len(combined), combined)
	}
}

func TestResolve_FleetScope_InvalidAndErrorCases(t *testing.T) {
	t.Setenv(CredentialProxyURLEnv, "")
	t.Setenv(BrokerURLEnv, "")

	for _, bad := range []string{
		"fleet:",
		"fleet:   ",
		"fleet:host-proj/us-central1",
		"fleet:../escape",
		"fleet:bad:proj",
	} {
		t.Run("invalid_"+bad, func(t *testing.T) {
			_, err := Resolve(context.Background(), Options{ClustersFrom: bad})
			if err == nil {
				t.Fatalf("Resolve(%q) succeeded, want error", bad)
			}
		})
	}

	// Legacy domain-scoped host project must be accepted.
	var gotParent string
	got, err := Resolve(context.Background(), Options{
		ClustersFrom: "fleet:example.com:host-proj",
		ListFleetMemberships: func(_ context.Context, parent string) ([]*gkehub.Membership, error) {
			gotParent = parent
			return []*gkehub.Membership{
				gkeMembership("//container.googleapis.com/projects/example.com:host-proj/locations/us-central1/clusters/prod"),
			}, nil
		},
		ListGKE: func(_ context.Context, _ string) ([]*container.Cluster, error) {
			return []*container.Cluster{dnsCluster("prod", "us-central1", "prod.gke.goog", false)}, nil
		},
		TokenSource: func(context.Context) (oauth2.TokenSource, error) {
			return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "tok"}), nil
		},
	})
	if err != nil {
		t.Fatalf("domain-scoped fleet host failed: %v", err)
	}
	if gotParent != "projects/example.com:host-proj/locations/-" || len(got) != 1 {
		t.Fatalf("gotParent=%q len=%d", gotParent, len(got))
	}

	// Hub 403 refusal fails the fleet scope clearly.
	_, err = Resolve(context.Background(), Options{
		ClustersFrom: "fleet:denied-host",
		ListFleetMemberships: func(_ context.Context, _ string) ([]*gkehub.Membership, error) {
			return nil, &googleapi.Error{Code: http.StatusForbidden, Message: "gkehub.memberships.list denied"}
		},
	})
	if err == nil || !strings.Contains(err.Error(), "list fleet memberships") {
		t.Fatalf("hub 403 err = %v, want list fleet memberships error", err)
	}

	// Partial member-project 403 skips denied project and returns reachable members.
	var skipped []string
	partial, err := Resolve(context.Background(), Options{
		ClustersFrom: "fleet:host-proj",
		ListFleetMemberships: func(_ context.Context, _ string) ([]*gkehub.Membership, error) {
			return []*gkehub.Membership{
				gkeMembership("//container.googleapis.com/projects/proj-ok/locations/us-central1/clusters/good"),
				gkeMembership("//container.googleapis.com/projects/proj-denied/locations/us-east1/clusters/secret"),
			}, nil
		},
		ListGKE: func(_ context.Context, parent string) ([]*container.Cluster, error) {
			if strings.Contains(parent, "proj-denied") {
				return nil, &googleapi.Error{Code: http.StatusForbidden, Message: "API disabled"}
			}
			return []*container.Cluster{dnsCluster("good", "us-central1", "good.gke.goog", false)}, nil
		},
		TokenSource: func(context.Context) (oauth2.TokenSource, error) {
			return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "tok"}), nil
		},
		OnSkip: func(source string, _ error) {
			skipped = append(skipped, source)
		},
	})
	if err != nil {
		t.Fatalf("partial member-project 403 failed: %v", err)
	}
	if len(partial) != 1 || partial[0].Name() != "good" {
		t.Fatalf("partial = %+v, want [good]", partial)
	}
	if !slices.Equal(skipped, []string{"proj-denied"}) {
		t.Errorf("skipped = %v, want [proj-denied]", skipped)
	}

	// When EVERY member project fails, return an error instead of empty success.
	_, err = Resolve(context.Background(), Options{
		ClustersFrom: "fleet:host-proj",
		ListFleetMemberships: func(_ context.Context, _ string) ([]*gkehub.Membership, error) {
			return []*gkehub.Membership{
				gkeMembership("//container.googleapis.com/projects/proj-denied/locations/us-east1/clusters/secret"),
			}, nil
		},
		ListGKE: func(_ context.Context, _ string) ([]*container.Cluster, error) {
			return nil, &googleapi.Error{Code: http.StatusForbidden, Message: "permission denied"}
		},
	})
	if err == nil {
		t.Fatal("expected error when every fleet member project fails")
	}

	// Empty fleet in single-scope mode returns an error.
	_, err = Resolve(context.Background(), Options{
		ClustersFrom: "fleet:empty-host",
		ListFleetMemberships: func(_ context.Context, _ string) ([]*gkehub.Membership, error) {
			return nil, nil
		},
	})
	if err == nil {
		t.Fatal("expected error when fleet has zero GKE members")
	}

	// Multi-scope with KeepFailedScopes preserves failed fleet scope as an error row.
	mixed, err := Resolve(context.Background(), Options{
		ClustersFrom:     "fleet:denied-host,proj-ok",
		KeepFailedScopes: true,
		ListFleetMemberships: func(_ context.Context, _ string) ([]*gkehub.Membership, error) {
			return nil, errors.New("hub unavailable")
		},
		ListGKE: func(_ context.Context, _ string) ([]*container.Cluster, error) {
			return []*container.Cluster{dnsCluster("ok-c", "us-central1", "ok.gke.goog", false)}, nil
		},
		TokenSource: func(context.Context) (oauth2.TokenSource, error) {
			return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "tok"}), nil
		},
	})
	if err != nil {
		t.Fatalf("multi-scope partial failure: %v", err)
	}
	if len(mixed) != 2 {
		t.Fatalf("mixed len = %d, want 2: %+v", len(mixed), mixed)
	}
	if mixed[0].ResolveError == nil || mixed[0].Profile != "fleet:denied-host" {
		t.Errorf("mixed[0] = %+v, want ResolveError with Profile=fleet:denied-host", mixed[0])
	}
	if mixed[1].ResolveError != nil || mixed[1].Name() != "ok-c" {
		t.Errorf("mixed[1] = %+v, want ok-c without error", mixed[1])
	}
}

func TestResolve_FleetScope_InjectedGoogleAuthAndPagination(t *testing.T) {
	t.Setenv(CredentialProxyURLEnv, "")
	t.Setenv(BrokerURLEnv, "")

	var (
		mu       sync.Mutex
		hubAuths []string
		gkeAuths []string
	)
	hubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hubAuths = append(hubAuths, r.Header.Get("Authorization"))
		mu.Unlock()
		if r.URL.Path != "/v1/projects/host-proj/locations/-/memberships" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("pageToken") == "" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"resources": []map[string]any{
					{"endpoint": map[string]any{"gkeCluster": map[string]any{
						"resourceLink": "//container.googleapis.com/projects/proj-a/locations/us-central1/clusters/alpha",
					}}},
				},
				"nextPageToken": "page-2",
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"resources": []map[string]any{
				{"endpoint": map[string]any{"gkeCluster": map[string]any{
					"resourceLink": "//container.googleapis.com/projects/proj-b/locations/us-east1/clusters/beta",
				}}},
			},
		})
	}))
	defer hubSrv.Close()

	gkeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gkeAuths = append(gkeAuths, r.Header.Get("Authorization"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/projects/proj-a/locations/-/clusters":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clusters": []*container.Cluster{dnsCluster("alpha", "us-central1", "alpha.gke.goog", false)},
			})
		case "/v1/projects/proj-b/locations/-/clusters":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clusters": []*container.Cluster{dnsCluster("beta", "us-east1", "beta.gke.goog", true)},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer gkeSrv.Close()

	got, err := Resolve(context.Background(), Options{
		ClustersFrom:   "fleet:host-proj",
		GoogleAuth:     GoogleAuthInjected,
		GKEHubEndpoint: hubSrv.URL,
		GKEEndpoint:    gkeSrv.URL,
	})
	if err != nil {
		t.Fatalf("Resolve(fleet injected auth): %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d clusters across 2 pages, want 2: %+v", len(got), got)
	}
	if len(hubAuths) != 2 {
		t.Fatalf("expected 2 paginated hub requests, got %d", len(hubAuths))
	}
	for _, a := range append(hubAuths, gkeAuths...) {
		if a != "Bearer "+InjectedTokenValue {
			t.Errorf("Authorization = %q, want %q", a, "Bearer "+InjectedTokenValue)
		}
	}
}

func TestResolve_FleetScope_CredentialProxyAndWatcherBroker(t *testing.T) {
	tokFile := filepath.Join(t.TempDir(), "proxy-tok")
	if err := os.WriteFile(tokFile, []byte("proxy-secret-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var (
		mu    sync.Mutex
		paths []string
	)
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer proxy-secret-token" {
			http.Error(w, "missing bearer", http.StatusUnauthorized)
			return
		}
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/gcp/gkehub.googleapis.com/v1/projects/host-proj/locations/-/memberships",
			"/v1/watcher/gcp/gkehub.googleapis.com/v1/projects/host-proj/locations/-/memberships":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"resources": []map[string]any{
					{"endpoint": map[string]any{"gkeCluster": map[string]any{
						"resourceLink": "//container.googleapis.com/projects/member-proj/locations/us-central1/clusters/prod",
					}}},
				},
			})
		case "/v1/gcp/container.googleapis.com/v1/projects/member-proj/locations/-/clusters",
			"/v1/watcher/gcp/container.googleapis.com/v1/projects/member-proj/locations/-/clusters":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clusters": []*container.Cluster{dnsCluster("prod", "us-central1", "prod.gke.goog", true)},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer proxySrv.Close()

	// 1. Native client-go CREDENTIAL_PROXY_URL path.
	t.Run("credential_proxy_client_go", func(t *testing.T) {
		mu.Lock()
		paths = nil
		mu.Unlock()
		got, err := Resolve(context.Background(), Options{
			ClustersFrom: "fleet:host-proj",
			Getenv: func(k string) string {
				switch k {
				case CredentialProxyURLEnv:
					return proxySrv.URL
				case CredentialProxyTokenFileEnv:
					return tokFile
				case CredentialProxyModeEnv:
					return "client-go"
				default:
					return ""
				}
			},
		})
		if err != nil {
			t.Fatalf("Resolve(credential proxy): %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("got %d clusters, want 1", len(got))
		}
		wantHost := proxySrv.URL + "/v1/k8s/member-proj/us-central1/prod"
		if got[0].Config == nil || got[0].Config.Host != wantHost {
			t.Errorf("Config = %+v, want Host=%q", got[0].Config, wantHost)
		}
		if !slices.Contains(paths, "/v1/gcp/gkehub.googleapis.com/v1/projects/host-proj/locations/-/memberships") {
			t.Errorf("expected /v1/gcp/gkehub.googleapis.com path, got %v", paths)
		}
	})

	// 2. ShellMode CREDENTIAL_PROXY_URL path.
	t.Run("credential_proxy_shell_mode", func(t *testing.T) {
		got, err := Resolve(context.Background(), Options{
			ClustersFrom: "fleet:host-proj",
			Getenv: func(k string) string {
				switch k {
				case CredentialProxyURLEnv:
					return proxySrv.URL
				case CredentialProxyTokenFileEnv:
					return tokFile
				case CredentialProxyModeEnv:
					return "kubectl"
				default:
					return ""
				}
			},
		})
		if err != nil {
			t.Fatalf("Resolve(shell mode): %v", err)
		}
		if len(got) != 1 || got[0].Config != nil || got[0].Context != "gke_member-proj_us-central1_prod" {
			t.Fatalf("shell mode cluster = %+v, want Config=nil Context=gke_member-proj_us-central1_prod", got)
		}
	})

	// 3. WATCHER_BROKER_URL path.
	t.Run("watcher_broker", func(t *testing.T) {
		mu.Lock()
		paths = nil
		mu.Unlock()
		got, err := Resolve(context.Background(), Options{
			ClustersFrom: "fleet:host-proj",
			Getenv: func(k string) string {
				switch k {
				case BrokerURLEnv:
					return proxySrv.URL
				case BrokerTokenFileEnv:
					return tokFile
				default:
					return ""
				}
			},
		})
		if err != nil {
			t.Fatalf("Resolve(watcher broker): %v", err)
		}
		if len(got) != 1 || got[0].Config == nil {
			t.Fatalf("watcher broker got %+v", got)
		}
		if !slices.Contains(paths, "/v1/watcher/gcp/gkehub.googleapis.com/v1/projects/host-proj/locations/-/memberships") {
			t.Errorf("expected /v1/watcher/gcp/gkehub.googleapis.com path, got %v", paths)
		}
	})
}

func TestResolve_FleetScope_CancellationAndBrokerOwnFailureDoNotTruncate(t *testing.T) {
	t.Setenv(CredentialProxyURLEnv, "")
	t.Setenv(BrokerURLEnv, "")

	t.Run("context_cancelled_mid_fanout_returns_error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		_, err := Resolve(ctx, Options{
			ClustersFrom: "fleet:host-proj",
			ListFleetMemberships: func(_ context.Context, _ string) ([]*gkehub.Membership, error) {
				return []*gkehub.Membership{
					gkeMembership("//container.googleapis.com/projects/proj-a/locations/us-central1/clusters/alpha"),
					gkeMembership("//container.googleapis.com/projects/proj-b/locations/us-east1/clusters/beta"),
				}, nil
			},
			ListGKE: func(callCtx context.Context, parent string) ([]*container.Cluster, error) {
				if strings.Contains(parent, "proj-a") {
					cancel()
					return []*container.Cluster{dnsCluster("alpha", "us-central1", "alpha.gke.goog", false)}, nil
				}
				<-callCtx.Done()
				return nil, callCtx.Err()
			},
			TokenSource: func(context.Context) (oauth2.TokenSource, error) {
				return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "tok"}), nil
			},
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})

	t.Run("broker_own_failure_mid_fanout_returns_error", func(t *testing.T) {
		_, err := Resolve(context.Background(), Options{
			ClustersFrom: "fleet:host-proj",
			Broker:       &Broker{URL: "http://127.0.0.1:18080", CredentialProxy: true},
			ListFleetMemberships: func(_ context.Context, _ string) ([]*gkehub.Membership, error) {
				return []*gkehub.Membership{
					gkeMembership("//container.googleapis.com/projects/proj-a/locations/us-central1/clusters/alpha"),
					gkeMembership("//container.googleapis.com/projects/proj-b/locations/us-east1/clusters/beta"),
				}, nil
			},
			ListGKE: func(_ context.Context, parent string) ([]*container.Cluster, error) {
				if strings.Contains(parent, "proj-a") {
					return []*container.Cluster{dnsCluster("alpha", "us-central1", "alpha.gke.goog", false)}, nil
				}
				return nil, &googleapi.Error{
					Code: http.StatusServiceUnavailable,
					Body: `{"error":"upstream down","code":"UPSTREAM_UNAVAILABLE"}`,
				}
			},
		})
		if err == nil || !strings.Contains(err.Error(), "UPSTREAM_UNAVAILABLE") {
			t.Fatalf("err = %v, want broker UPSTREAM_UNAVAILABLE error", err)
		}
	})

	t.Run("non_skippable_member_project_5xx_fails_or_emits_error_row", func(t *testing.T) {
		members := []*gkehub.Membership{
			gkeMembership("//container.googleapis.com/projects/proj-a/locations/us-central1/clusters/alpha"),
			gkeMembership("//container.googleapis.com/projects/proj-b/locations/us-east1/clusters/beta"),
		}
		listGKE := func(_ context.Context, parent string) ([]*container.Cluster, error) {
			if strings.Contains(parent, "proj-a") {
				return []*container.Cluster{dnsCluster("alpha", "us-central1", "alpha.gke.goog", false)}, nil
			}
			return nil, &googleapi.Error{Code: http.StatusServiceUnavailable, Message: "backend timeout"}
		}
		staticTS := func(context.Context) (oauth2.TokenSource, error) {
			return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "tok"}), nil
		}

		// KeepFailedScopes=false: must fail rather than silently truncating the fleet.
		_, err := Resolve(context.Background(), Options{
			ClustersFrom: "fleet:host-proj",
			ListFleetMemberships: func(_ context.Context, _ string) ([]*gkehub.Membership, error) {
				return members, nil
			},
			ListGKE:     listGKE,
			TokenSource: staticTS,
		})
		if err == nil || !strings.Contains(err.Error(), "proj-b") {
			t.Fatalf("KeepFailedScopes=false err = %v, want error naming proj-b", err)
		}

		// KeepFailedScopes=true: preserves reachable proj-a cluster AND emits ResolveError row for proj-b.
		got, err := Resolve(context.Background(), Options{
			ClustersFrom:     "fleet:host-proj",
			KeepFailedScopes: true,
			ListFleetMemberships: func(_ context.Context, _ string) ([]*gkehub.Membership, error) {
				return members, nil
			},
			ListGKE:     listGKE,
			TokenSource: staticTS,
		})
		if err != nil {
			t.Fatalf("KeepFailedScopes=true unexpected err: %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("KeepFailedScopes=true got %d entries, want 2: %+v", len(got), got)
		}
		var okCount, errCount int
		for _, c := range got {
			if c.ResolveError != nil {
				errCount++
				if c.Profile != "fleet:host-proj:proj-b" {
					t.Errorf("error row Profile = %q, want fleet:host-proj:proj-b", c.Profile)
				}
			} else {
				okCount++
			}
		}
		if okCount != 1 || errCount != 1 {
			t.Fatalf("got okCount=%d errCount=%d, want 1 and 1", okCount, errCount)
		}
	})

	t.Run("hub_unreachable_locations_fail_or_emit_error_row", func(t *testing.T) {
		hubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"resources": []map[string]any{
					{"endpoint": map[string]any{"gkeCluster": map[string]any{
						"resourceLink": "//container.googleapis.com/projects/proj-a/locations/us-central1/clusters/alpha",
					}}},
				},
				"unreachable": []string{"projects/host-proj/locations/europe-west1"},
			})
		}))
		defer hubSrv.Close()

		// KeepFailedScopes=false: fails loudly naming the unreachable location.
		_, err := Resolve(context.Background(), Options{
			ClustersFrom:   "fleet:host-proj",
			GoogleAuth:     GoogleAuthInjected,
			GKEHubEndpoint: hubSrv.URL,
		})
		if err == nil || !strings.Contains(err.Error(), "unreachable") || !strings.Contains(err.Error(), "europe-west1") {
			t.Fatalf("KeepFailedScopes=false err = %v, want unreachable location error naming europe-west1", err)
		}

		// KeepFailedScopes=true: preserves reachable clusters AND emits a ResolveError row for the unreachable region.
		got, err := Resolve(context.Background(), Options{
			ClustersFrom:     "fleet:host-proj",
			KeepFailedScopes: true,
			GoogleAuth:       GoogleAuthInjected,
			GKEHubEndpoint:   hubSrv.URL,
			ListGKE: func(_ context.Context, _ string) ([]*container.Cluster, error) {
				return []*container.Cluster{dnsCluster("alpha", "us-central1", "alpha.gke.goog", false)}, nil
			},
		})
		if err != nil {
			t.Fatalf("KeepFailedScopes=true unexpected err: %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("KeepFailedScopes=true got %d entries, want 2: %+v", len(got), got)
		}
		var okCount, errCount int
		for _, c := range got {
			if c.ResolveError != nil {
				errCount++
				if c.Profile != "fleet:host-proj:unreachable" || !strings.Contains(c.ResolveError.Error(), "europe-west1") {
					t.Errorf("error row = %+v, want Profile=fleet:host-proj:unreachable mentioning europe-west1", c)
				}
			} else {
				okCount++
			}
		}
		if okCount != 1 || errCount != 1 {
			t.Fatalf("got okCount=%d errCount=%d, want 1 and 1", okCount, errCount)
		}
	})
}
