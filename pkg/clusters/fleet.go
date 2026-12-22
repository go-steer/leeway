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
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"

	"golang.org/x/oauth2"
	container "google.golang.org/api/container/v1"
	gkehub "google.golang.org/api/gkehub/v1"
	"google.golang.org/api/googleapi"
)

const (
	fleetPrefix          = "fleet:"
	fleetListConcurrency = 8
)

// resolveFleetScope discovers GKE clusters registered as Hub memberships in
// sc.project (the fleet host project). Non-GKE memberships and memberships
// whose backing GKE cluster is marked missing are skipped. Each member's
// control-plane addressing comes from container.clusters.list in its member
// project, filtered strictly to the registered fleet members.
func resolveFleetScope(
	ctx context.Context,
	sc parsedScope,
	multiScope bool,
	filterSpecs []string,
	opts Options,
	disc Discoverer,
	googleAuthMode string,
) ([]Cluster, error) {
	hubParent := fmt.Sprintf("projects/%s/locations/-", sc.project)

	var ts oauth2.TokenSource
	needInitialTS := disc.Broker == nil &&
		(googleAuthMode == GoogleAuthInjected || disc.TokenSource != nil ||
			strings.TrimSpace(opts.GKEHubEndpoint) != "" || strings.TrimSpace(disc.GKEEndpoint) != "")
	if needInitialTS && (opts.ListFleetMemberships == nil || opts.ListGKE == nil) {
		var err error
		ts, err = disc.tokenSource(ctx)
		if err != nil {
			return nil, fmt.Errorf("credentials for %s: %w", sc.display, err)
		}
	}

	members, unreachable, err := listFleetMemberships(ctx, hubParent, opts.ListFleetMemberships, disc.Broker, ts, googleAuthMode, opts.GKEHubEndpoint)
	if err != nil {
		return nil, fmt.Errorf("list fleet memberships under %s: %w", hubParent, err)
	}
	var unreachErr error
	if len(unreachable) > 0 {
		slices.Sort(unreachable)
		unreachable = slices.Compact(unreachable)
		unreachErr = fmt.Errorf("fleet locations unreachable while listing %s: %s", hubParent, strings.Join(unreachable, ", "))
		if opts.OnSkip != nil {
			opts.OnSkip(sc.display, unreachErr)
		}
		if !opts.KeepFailedScopes {
			return nil, unreachErr
		}
	}

	want, projects := filterFleetMemberships(members, filterSpecs)
	if len(projects) == 0 {
		if unreachErr != nil {
			return nil, unreachErr
		}
		if !multiScope {
			return nil, fmt.Errorf("no reachable GKE clusters found in %s", sc.display)
		}
		return nil, nil
	}

	perProjectClusters, perProjectErrs := listFleetProjectsConcurrently(ctx, projects, opts.ListGKE, disc, ts, googleAuthMode)
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("list fleet member projects for %s: %w", sc.display, err)
	}

	var (
		out         []Cluster
		firstErr    error
		lastSkipErr error
		matchedAny  bool
	)
	for i, project := range projects {
		if listErr := perProjectErrs[i]; listErr != nil {
			if disc.Broker != nil {
				var transport *url.Error
				if errors.As(listErr, &transport) {
					return nil, fmt.Errorf("credential proxy %s unreachable while listing fleet member project %s: %w", disc.Broker.URL, project, listErr)
				}
				if why, own := brokerOwnFailure(listErr); own {
					return nil, fmt.Errorf("credential proxy %s answered %s while listing fleet member project %s: %w", disc.Broker.URL, why, project, listErr)
				}
			}
			wrappedErr := fmt.Errorf("list GKE clusters in fleet member project %s: %w", project, listErr)
			if opts.OnSkip != nil {
				opts.OnSkip(project, wrappedErr)
			}
			lastSkipErr = listErr
			if !isFleetSkippableProjectErr(listErr) {
				if firstErr == nil {
					firstErr = wrappedErr
				}
				if opts.KeepFailedScopes {
					out = append(out, Cluster{
						Identity:     Identity{Cluster: sc.display + ":" + project, Project: project},
						Profile:      sc.display + ":" + project,
						ResolveError: wrappedErr,
					})
				}
			}
			continue
		}
		for _, gc := range perProjectClusters[i] {
			if gc == nil {
				continue
			}
			id := Identity{
				Project:  project,
				Location: gc.Location,
				Cluster:  gc.Name,
			}
			if !want[id.String()] {
				continue
			}
			matchedAny = true
			if disc.Broker == nil && ts == nil {
				ts, err = disc.tokenSource(ctx)
				if err != nil {
					lastSkipErr = err
					if opts.OnSkip != nil {
						opts.OnSkip(id.String(), err)
					}
					continue
				}
			}
			cfg, err := disc.clientConfig(id, gc, ts)
			if err != nil {
				lastSkipErr = err
				if opts.OnSkip != nil {
					opts.OnSkip(id.String(), err)
				}
				continue
			}
			c := Cluster{
				Identity:  id,
				Profile:   "gke:" + id.String(),
				Config:    cfg,
				Autopilot: gc.Autopilot != nil && gc.Autopilot.Enabled,
			}
			if disc.Broker != nil && disc.Broker.ShellMode {
				c.Context = id.ContextName()
			}
			out = append(out, c)
		}
	}

	if unreachErr != nil && opts.KeepFailedScopes {
		out = append(out, Cluster{
			Identity:     Identity{Cluster: sc.display + ":unreachable", Project: sc.project},
			Profile:      sc.display + ":unreachable",
			ResolveError: unreachErr,
		})
	}

	slices.SortFunc(out, func(a, b Cluster) int {
		return strings.Compare(a.Identity.String(), b.Identity.String())
	})

	runnable := 0
	for _, c := range out {
		if c.ResolveError == nil {
			runnable++
		}
	}

	if firstErr != nil {
		if runnable == 0 {
			return nil, fmt.Errorf("no reachable GKE clusters in %s: %w", sc.display, firstErr)
		}
		if !opts.KeepFailedScopes {
			return nil, fmt.Errorf("list fleet member projects for %s: %w", sc.display, firstErr)
		}
	}
	if runnable == 0 {
		if unreachErr != nil {
			return nil, unreachErr
		}
		if lastSkipErr != nil {
			return nil, fmt.Errorf("no reachable GKE clusters in %s: %w", sc.display, lastSkipErr)
		}
		if !multiScope || matchedAny {
			return nil, fmt.Errorf("no reachable GKE clusters found in %s", sc.display)
		}
	}
	return out, nil
}

func filterFleetMemberships(members []*gkehub.Membership, filterSpecs []string) (map[string]bool, []string) {
	want := make(map[string]bool)
	var projects []string
	seenProjects := make(map[string]bool)
	for _, m := range members {
		if m == nil || m.Endpoint == nil || m.Endpoint.GkeCluster == nil || m.Endpoint.GkeCluster.ClusterMissing {
			continue
		}
		id, ok := parseFleetClusterResourceLink(m.Endpoint.GkeCluster.ResourceLink)
		if !ok {
			continue
		}
		if len(filterSpecs) > 0 && !matchesFilter(id, "", filterSpecs) {
			continue
		}
		want[id.String()] = true
		if !seenProjects[id.Project] {
			seenProjects[id.Project] = true
			projects = append(projects, id.Project)
		}
	}
	slices.Sort(projects)
	return want, projects
}

func listFleetProjectsConcurrently(
	ctx context.Context,
	projects []string,
	customList func(ctx context.Context, parent string) ([]*container.Cluster, error),
	disc Discoverer,
	ts oauth2.TokenSource,
	googleAuthMode string,
) ([][]*container.Cluster, []error) {
	perProjectClusters := make([][]*container.Cluster, len(projects))
	perProjectErrs := make([]error, len(projects))
	slots := make(chan struct{}, fleetListConcurrency)
	var wg sync.WaitGroup
dispatch:
	for i, project := range projects {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			break dispatch
		}
		wg.Add(1)
		go func(idx int, proj string) {
			defer wg.Done()
			defer func() { <-slots }()
			parent := fmt.Sprintf("projects/%s/locations/-", proj)
			perProjectClusters[idx], perProjectErrs[idx] = listGKEClusters(ctx, parent, customList, disc.Broker, ts, googleAuthMode, disc.GKEEndpoint)
		}(i, project)
	}
	wg.Wait()
	return perProjectClusters, perProjectErrs
}

// parseFleetClusterResourceLink parses a GKE Hub membership's GKE resourceLink:
// //container.googleapis.com/projects/<p>/locations/<l>/clusters/<c> (or zones/<l>).
func parseFleetClusterResourceLink(link string) (Identity, bool) {
	rest, found := strings.CutPrefix(strings.TrimSpace(link), "//container.googleapis.com/")
	if !found {
		return Identity{}, false
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 6 || parts[0] != "projects" || (parts[2] != "locations" && parts[2] != "zones") || parts[4] != "clusters" {
		return Identity{}, false
	}
	id := Identity{Project: parts[1], Location: parts[3], Cluster: parts[5]}
	if !id.complete() || id.brokerSafe() != nil {
		return Identity{}, false
	}
	return id, true
}

// isFleetSkippableProjectErr reports a per-project Container API error that
// should skip that member project while allowing other reachable fleet member
// projects to succeed (403 Forbidden / API disabled, or 404 Not Found).
func isFleetSkippableProjectErr(err error) bool {
	var gerr *googleapi.Error
	if !errors.As(err, &gerr) {
		return false
	}
	return gerr.Code == http.StatusForbidden || gerr.Code == http.StatusNotFound
}

func listFleetMemberships(
	ctx context.Context,
	parent string,
	custom func(ctx context.Context, parent string) ([]*gkehub.Membership, error),
	broker *Broker,
	ts oauth2.TokenSource,
	googleAuthMode string,
	gkeHubEndpoint string,
) ([]*gkehub.Membership, []string, error) {
	if custom != nil {
		members, err := custom(ctx, parent)
		return members, nil, err
	}
	var (
		svc *gkehub.Service
		err error
	)
	switch {
	case broker != nil:
		svc, err = gkehub.NewService(ctx, broker.GoogleAPIOptions(GKEHubAPIHost)...)
	case ts != nil || googleAuthMode == GoogleAuthInjected || strings.TrimSpace(gkeHubEndpoint) != "":
		if ts == nil {
			ts = InjectedTokenSource()
		}
		svc, err = gkehub.NewService(ctx, googleAPIOptionsForTokenSource(ts, gkeHubEndpoint)...)
	default:
		svc, err = gkehub.NewService(ctx)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("GKE Hub API client: %w", err)
	}
	var (
		out         []*gkehub.Membership
		unreachable []string
	)
	err = svc.Projects.Locations.Memberships.List(parent).Pages(ctx, func(r *gkehub.ListMembershipsResponse) error {
		out = append(out, r.Resources...)
		unreachable = append(unreachable, r.Unreachable...)
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return out, unreachable, nil
}
