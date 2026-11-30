// Command tombstones lists the delete tombstones and the write intents a
// running cluster still holds, for a shell harness that has to see the reaper
// settle one rather than infer it from disk use. It reads both tombstone
// prefixes the reaper sweeps, and the intent table.
//
//	go run ./scripts/bench/tombstones -config c.toml -ca server.pem
//
// One line per row, then a count of each kind:
//
//	prefix=deleted: bucket=b key=k epoch=7
//	rows=1
//	intent state=pending bucket=b key=k epoch=0000000000000009
//	intents=1
//
// -leader reads every row from a leader that has applied everything committed,
// and -replicas limits the replicas asked, so a caller can leave out a frozen
// host rather than wait on it.
//
// The exit status is 1 when the scan could not be answered or a row does not
// decode, so "no rows" and "could not read every row" are never the same output.
package main

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/gob"
	"flag"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mulgadc/predastore"
	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/handlers"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/meta"
	"github.com/mulgadc/predastore/internal/rpc"
	"github.com/mulgadc/predastore/internal/transport"
)

// scanner is the slice of the meta client a listing needs.
type scanner interface {
	ScanFrom(ctx context.Context, prefix, after string, limit int) ([]meta.Item, error)
}

var _ scanner = (*meta.Client)(nil)

// leaderScanner answers each page from a leader that has applied everything
// committed, where a plain scan may be answered by any replica.
type leaderScanner struct{ c *meta.Client }

func (l leaderScanner) ScanFrom(ctx context.Context, prefix, after string, limit int) ([]meta.Item, error) {
	return l.c.LeaderScanFrom(ctx, prefix, after, limit)
}

var _ scanner = leaderScanner{}

// parseReplicas reads a comma-separated list of meta node ids, each of which
// the profile must declare.
func parseReplicas(list string, declared []config.NodeID) ([]config.NodeID, error) {
	var ids []config.NodeID
	for field := range strings.SplitSeq(list, ",") {
		n, err := strconv.ParseUint(strings.TrimSpace(field), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("replica %q: %w", field, err)
		}
		id := config.NodeID(n)
		if !slices.Contains(declared, id) {
			return nil, fmt.Errorf("replica %d is not a meta node of the profile", id)
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// tombstone is one decoded row, under the prefix it was found at.
type tombstone struct {
	Prefix string
	Info   handlers.DeletedObjectInfo
}

func (t tombstone) String() string {
	return fmt.Sprintf("prefix=%s bucket=%s key=%s epoch=%d",
		t.Prefix, t.Info.Bucket, t.Info.Key, t.Info.WriteEpoch)
}

// listTombstones pages through every tombstone prefix the reaper reads. A row
// that does not decode fails the listing, because it can be the row a caller
// looks for, and its absence from the output would read as a reclaim.
func listTombstones(ctx context.Context, s scanner, pageSize int) ([]tombstone, error) {
	var out []tombstone
	for _, rowPrefix := range []string{handlers.DeletedObjectPrefix, handlers.DeletedEpochPrefix} {
		prefix := handlers.TableKey(model.TableObjects, rowPrefix)
		cursor := ""
		for {
			items, err := s.ScanFrom(ctx, prefix, cursor, pageSize)
			if err != nil {
				return nil, fmt.Errorf("scan %s: %w", rowPrefix, err)
			}
			for _, item := range items {
				cursor = item.Key
				var info handlers.DeletedObjectInfo
				if err := gob.NewDecoder(bytes.NewReader(item.Value)).Decode(&info); err != nil {
					return nil, fmt.Errorf("undecodable tombstone key=%q: %w", item.Key, err)
				}
				out = append(out, tombstone{Prefix: rowPrefix, Info: info})
			}
			if len(items) < pageSize {
				break
			}
		}
	}

	return out, nil
}

// intentRow is one decoded write intent and the epoch its key names.
type intentRow struct {
	Epoch  uint64
	Intent handlers.Intent
}

func (r intentRow) String() string {
	return fmt.Sprintf("intent state=%s bucket=%s key=%s epoch=%016x",
		r.Intent.State, r.Intent.Bucket, r.Intent.Key, r.Epoch)
}

// listIntents pages through the intent table. A row that does not parse fails
// the listing, so a caller never reads an unreadable row as an empty table.
func listIntents(ctx context.Context, s scanner, pageSize int) ([]intentRow, error) {
	var out []intentRow
	cursor := ""
	for {
		items, err := s.ScanFrom(ctx, handlers.IntentPrefix, cursor, pageSize)
		if err != nil {
			return nil, fmt.Errorf("scan intents: %w", err)
		}
		for _, item := range items {
			cursor = item.Key
			id, ok := handlers.ParseIntentKey(item.Key)
			if !ok {
				return nil, fmt.Errorf("unparsable intent key=%x", item.Key)
			}
			in, err := handlers.DecodeIntent(item.Value)
			if err != nil {
				return nil, fmt.Errorf("undecodable intent epoch=%016x: %w", id.Epoch, err)
			}
			out = append(out, intentRow{Epoch: id.Epoch, Intent: in})
		}
		if len(items) < pageSize {
			return out, nil
		}
	}
}

// metaReplicas is every meta node the profile declares.
func metaReplicas(cfg *predastore.Config) []config.NodeID {
	var ids []config.NodeID
	for _, h := range cfg.Hosts {
		for _, n := range h.Nodes {
			if n.Role == config.RoleMeta {
				ids = append(ids, n.ID)
			}
		}
	}

	return ids
}

func run(ctx context.Context, cfg *predastore.Config, roots *x509.CertPool, leader bool, only string) error {
	replicas := metaReplicas(cfg)
	if len(replicas) == 0 {
		return fmt.Errorf("config has no meta node")
	}
	if only != "" {
		var err error
		if replicas, err = parseReplicas(only, replicas); err != nil {
			return err
		}
	}

	quic, err := transport.NewQUICDialTransport("", 0, transport.WithRootCAs(roots))
	if err != nil {
		return fmt.Errorf("create transport: %w", err)
	}
	defer quic.Close()

	res, err := rpc.NewRemoteResolver(cfg, quic)
	if err != nil {
		return fmt.Errorf("build resolver: %w", err)
	}
	pool := rpc.NewConnPool(replicas[0], res)
	defer pool.Close()

	cli, err := meta.NewClient(meta.ClientConfig{Client: rpc.NewClient(pool), Replicas: replicas})
	if err != nil {
		return fmt.Errorf("create meta client: %w", err)
	}

	var s scanner = cli
	if leader {
		s = leaderScanner{c: cli}
	}

	rows, err := listTombstones(ctx, s, 256)
	if err != nil {
		return err
	}
	for _, r := range rows {
		fmt.Println(r)
	}
	fmt.Printf("rows=%d\n", len(rows))

	intents, err := listIntents(ctx, s, 256)
	if err != nil {
		return err
	}
	for _, r := range intents {
		fmt.Println(r)
	}
	fmt.Printf("intents=%d\n", len(intents))

	return nil
}

func main() {
	configPath := flag.String("config", "", "cluster config file")
	caPath := flag.String("ca", "", "PEM holding the cluster's trust anchor")
	timeout := flag.Duration("timeout", 20*time.Second, "deadline for the whole listing")
	leader := flag.Bool("leader", false, "read every row from a leader that has applied everything committed")
	only := flag.String("replicas", "", "comma-separated meta node ids to ask (default every meta node)")
	flag.Parse()

	if *configPath == "" || *caPath == "" {
		fmt.Fprintln(os.Stderr, "usage: tombstones -config <file> -ca <file>")
		os.Exit(2)
	}

	cfg, err := predastore.LoadConfig(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "load config: %v\n", err)
		os.Exit(2)
	}

	pem, err := os.ReadFile(*caPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read ca: %v\n", err)
		os.Exit(2)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		fmt.Fprintf(os.Stderr, "no certificate in %s\n", *caPath)
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	err = run(ctx, cfg, roots, *leader, *only)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(1)
	}
}
