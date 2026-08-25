/*
 * Teleport
 * Copyright (C) 2025  Gravitational, Inc.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package mongodb

import (
	"context"
	"fmt"
	"net"
	"testing"

	"github.com/gravitational/trace"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/mongo/address"
	"go.mongodb.org/mongo-driver/mongo/description"
	"go.mongodb.org/mongo-driver/tag"
	"go.mongodb.org/mongo-driver/x/mongo/driver/dns"
)

func TestGetServerSelector(t *testing.T) {
	const (
		primaryAddr   = "mongo-primary:27017"
		secondaryAddr = "mongo-secondary:27017"
		analyticsAddr = "mongo-analytics:27017"
		mongosAddr    = "mongos:27017"
	)

	replicaSet := description.Topology{
		Kind: description.ReplicaSetWithPrimary,
		Servers: []description.Server{
			{
				Addr: address.Address(primaryAddr),
				Kind: description.RSPrimary,
			},
			{
				Addr: address.Address(secondaryAddr),
				Kind: description.RSSecondary,
			},
			{
				Addr: address.Address(analyticsAddr),
				Kind: description.RSSecondary,
				Tags: tag.Set{{Name: "nodeType", Value: "ANALYTICS"}},
			},
		},
	}
	sharded := description.Topology{
		Kind: description.Sharded,
		Servers: []description.Server{
			{
				Addr: address.Address(mongosAddr),
				Kind: description.Mongos,
			},
		},
	}

	tests := []struct {
		desc      string
		uri       string
		topology  description.Topology
		wantAddrs []string
	}{
		{
			desc:      "no read preference defaults to primary",
			uri:       "mongodb://mongo1:27017",
			topology:  replicaSet,
			wantAddrs: []string{primaryAddr},
		},
		{
			desc:      "secondary without tags selects any secondary",
			uri:       "mongodb://mongo1:27017/?readPreference=secondary",
			topology:  replicaSet,
			wantAddrs: []string{secondaryAddr, analyticsAddr},
		},
		{
			desc:      "read preference tags select the tagged member",
			uri:       "mongodb://mongo1:27017/?readPreference=secondary&readPreferenceTags=nodeType:ANALYTICS",
			topology:  replicaSet,
			wantAddrs: []string{analyticsAddr},
		},
		{
			desc:      "unmatched read preference tags select nothing",
			uri:       "mongodb://mongo1:27017/?readPreference=secondary&readPreferenceTags=nodeType:NONE",
			topology:  replicaSet,
			wantAddrs: nil,
		},
		{
			desc:      "empty trailing tag set falls back to any secondary",
			uri:       "mongodb://mongo1:27017/?readPreference=secondary&readPreferenceTags=nodeType:NONE&readPreferenceTags=",
			topology:  replicaSet,
			wantAddrs: []string{secondaryAddr, analyticsAddr},
		},
		{
			desc:      "nearest with tags selects the tagged member",
			uri:       "mongodb://mongo1:27017/?readPreference=nearest&readPreferenceTags=nodeType:ANALYTICS",
			topology:  replicaSet,
			wantAddrs: []string{analyticsAddr},
		},
		{
			desc:      "read preference tags are ignored for sharded topologies",
			uri:       "mongodb://mongo1:27017/?readPreference=secondary&readPreferenceTags=nodeType:ANALYTICS",
			topology:  sharded,
			wantAddrs: []string{mongosAddr},
		},
	}
	for _, test := range tests {
		t.Run(test.desc, func(t *testing.T) {
			clientCfg, err := makeClientOptionsFromDatabaseURI(test.uri)
			require.NoError(t, err)

			selector, err := getServerSelector(clientCfg)
			require.NoError(t, err)

			selected, err := selector.SelectServer(test.topology, test.topology.Servers)
			require.NoError(t, err)

			var gotAddrs []string
			for _, server := range selected {
				gotAddrs = append(gotAddrs, string(server.Addr))
			}
			require.ElementsMatch(t, test.wantAddrs, gotAddrs)
		})
	}
}

func setDefaultDNSResolver(t *testing.T, resolver *dns.Resolver) {
	t.Helper()
	// prevent parallel tests from running with the modified DNS resolver.
	t.Setenv("withDefaultDNSResolverDisallowsParallelTests", "1")
	original := dns.DefaultResolver
	t.Cleanup(func() {
		dns.DefaultResolver = original
	})
	dns.DefaultResolver = resolver
}
func TestNewEndpointsResolver(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	tests := []struct {
		desc          string
		uri           string
		dnsResolver   *dns.Resolver
		wantEndpoints []string
		wantErr       string
	}{
		{
			desc:          "simple host and port",
			uri:           "mongo1:27017",
			wantEndpoints: []string{"mongo1:27017"},
		},
		{
			desc:          "host without port",
			uri:           "mongo1",
			wantEndpoints: []string{"mongo1:27017"},
		},
		{
			desc:          "host with scheme",
			uri:           "mongodb://mongo1:27017",
			wantEndpoints: []string{"mongo1:27017"},
		},
		{
			desc:          "host without scheme",
			uri:           "mongo1:27017",
			wantEndpoints: []string{"mongo1:27017"},
		},
		{
			desc:          "replicaset",
			uri:           "mongodb://mongo1:27017,mongo2:27017/?replicaSet=rs0",
			wantEndpoints: []string{"mongo1:27017", "mongo2:27017"},
		},
		{
			desc:          "unresolvable SRV record error",
			uri:           "mongodb+srv://mongo1.invalid",
			wantEndpoints: []string{"mongo1:27017", "mongo2:27017"},
			wantErr:       "no such host",
		},
		{
			desc: "resolvable SRV record",
			uri:  "mongodb+srv://example.com",
			// fake the SRV record lookup for unit test.
			// I based the construction of these fake values by doing a real SRV
			// record lookup with the real default resolver
			dnsResolver: &dns.Resolver{
				LookupSRV: func(svc string, proto string, name string) (string, []*net.SRV, error) {
					target := fmt.Sprintf("_%v._%v.%v", svc, proto, name)
					records := []*net.SRV{
						{
							Target: "foo.com.",
							Port:   123,
						},
						{
							Target: "bar.com.",
							Port:   456,
						},
						{
							Target: "baz.com.",
							Port:   789,
						},
					}
					return target, records, nil
				},
				LookupTXT: func(string) ([]string, error) {
					// TXT record failures must not break seed list resolution
					return nil, trace.Errorf("some error")
				},
			},
			wantEndpoints: []string{"foo.com:123", "bar.com:456", "baz.com:789"},
		},
	}
	for _, test := range tests {
		t.Run(test.desc, func(t *testing.T) {
			if test.dnsResolver != nil {
				setDefaultDNSResolver(t, test.dnsResolver)
			}
			resolver := newEndpointsResolver(test.uri)
			got, err := resolver.Resolve(ctx)
			if test.wantErr != "" {
				require.ErrorContains(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, test.wantEndpoints, got)
		})
	}
}
