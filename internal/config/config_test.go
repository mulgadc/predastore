package config

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoad_InvalidBucketNamesAreDropped(t *testing.T) {
	cfg, err := Load(filepath.Join("testdata", "invalid.toml"))

	require.NoError(t, err, "Should read config without error")
	assert.Equal(t, 1, cfg.Version, "Config version should match")
	assert.Equal(t, "ap-southeast-2", cfg.Region, "Region should match")

	// All bucket names are invalid — none should survive validation
	assert.Empty(t, cfg.Buckets)
}

func TestLoad_AuthMissingAccountIDIsHardError(t *testing.T) {
	_, err := Load(filepath.Join("testdata", "missing_auth_account_id.toml"))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing account_id")
}

func TestLoad_BucketMissingAccountIDIsHardError(t *testing.T) {
	_, err := Load(filepath.Join("testdata", "missing_bucket_account_id.toml"))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing account_id")
}

// TestLoad_MissingFile pins the error on the read step: an operator who
// mistypes -config must be told the path is unreadable, not handed a config of
// zero values.
func TestLoad_MissingFile(t *testing.T) {
	_, err := Load(filepath.Join(t.TempDir(), "no-such.toml"))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "read ")
}

// TestNodeBindAddr covers the resolution a multi-homed host depends on: the
// gate may name the public interface while the cluster plane stays on the
// private one, and a host that names neither binds one address for both.
func TestNodeBindAddr(t *testing.T) {
	tests := []struct {
		name     string
		host     Host
		node     Node
		expected string
	}{
		{
			name:     "gate binds its own address",
			host:     Host{Addr: "10.0.0.1", BindAddr: "10.0.0.1"},
			node:     Node{Role: RoleGate, BindAddr: "0.0.0.0"},
			expected: "0.0.0.0",
		},
		{
			name:     "gate without one follows the host bind",
			host:     Host{Addr: "10.0.0.1", BindAddr: "0.0.0.0"},
			node:     Node{Role: RoleGate},
			expected: "0.0.0.0",
		},
		{
			name:     "a host that binds nothing falls back to its dialable address",
			host:     Host{Addr: "10.0.0.1"},
			node:     Node{Role: RoleGate},
			expected: "10.0.0.1",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, NodeBindAddr(tt.host, tt.node))
		})
	}
}

// TestHostBindAddr pins the fallback the cluster plane depends on. An empty
// address is a wildcard once it reaches the network stack, so a host that
// names no bind_addr must resolve to the address its peers dial rather than
// publishing raft and blob traffic to every interface.
func TestHostBindAddr(t *testing.T) {
	assert.Equal(t, "10.0.0.1", HostBindAddr(Host{Addr: "10.0.0.1"}))
	assert.Equal(t, "192.168.1.1", HostBindAddr(Host{Addr: "10.0.0.1", BindAddr: "192.168.1.1"}))
	assert.Equal(t, "0.0.0.0", HostBindAddr(Host{Addr: "10.0.0.1", BindAddr: "0.0.0.0"}), "a wildcard is still the operator's to ask for")
}

// TestValidate_NodeBindAddr pins the two ways a bind_addr under [[host.node]]
// is a mistake: on a role with no listener of its own, and carrying a port
// that belongs to the node's own field.
func TestValidate_NodeBindAddr(t *testing.T) {
	cfg := func(n Node) *Config {
		return &Config{
			Version: Version,
			Region:  "ap-southeast-2",
			RS:      RS{Data: 1, Parity: 0},
			Hosts: []Host{{
				ID:   1,
				Addr: "10.0.0.1",
				Nodes: []Node{
					{ID: 1, Role: RoleGate, Port: 8443},
					{ID: 2, Role: RoleBlob, Port: 9991, DataDir: "/var/lib/predastore/blob"},
					n,
				},
			}},
		}
	}

	t.Run("rejected on a blob node", func(t *testing.T) {
		err := cfg(Node{ID: 3, Role: RoleBlob, Port: 9992, DataDir: "/var/lib/predastore/blob2", BindAddr: "0.0.0.0"}).Validate()

		require.Error(t, err)
		assert.Contains(t, err.Error(), "must not set bind_addr")
	})

	t.Run("rejected on a meta node", func(t *testing.T) {
		err := cfg(Node{ID: 3, Role: RoleMeta, Port: 6660, DataDir: "/var/lib/predastore/meta", BindAddr: "10.0.0.1"}).Validate()

		require.Error(t, err)
		assert.Contains(t, err.Error(), "must not set bind_addr")
	})

	t.Run("rejected when it carries a port", func(t *testing.T) {
		c := cfg(Node{ID: 3, Role: RoleMeta, Port: 6660, DataDir: "/var/lib/predastore/meta"})
		c.Hosts[0].Nodes[0].BindAddr = "0.0.0.0:8443"

		err := c.Validate()

		require.Error(t, err)
		assert.Contains(t, err.Error(), "must not carry a port")
	})

	t.Run("accepted on a gate", func(t *testing.T) {
		c := cfg(Node{ID: 3, Role: RoleMeta, Port: 6660, DataDir: "/var/lib/predastore/meta"})
		c.Hosts[0].Nodes[0].BindAddr = "0.0.0.0"

		require.NoError(t, c.Validate())
	})
}

// TestLoad_RepairTable proves the sweep's settings survive the file, and that a
// file saying nothing about repair leaves it off.
func TestLoad_CompactionPacing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s3d.toml")
	const base = "version = 1\nregion = \"ap-southeast-2\"\n\n[rs]\ndata = 2\nparity = 1\n"
	require.NoError(t, os.WriteFile(path, []byte(base+`
[compaction]
interval_seconds = 300
max_bytes_per_sec = 16777216
yield_latency_ms = 25
max_yield_seconds = 30
`), 0o600))
	cfg, err := Load(path)
	require.NoError(t, err)
	assert.Equal(t, int64(16<<20), cfg.Compaction.MaxBytesPerSec)
	assert.Equal(t, 25, cfg.Compaction.YieldLatencyMs)
	assert.Equal(t, 30, cfg.Compaction.MaxYieldSeconds)

	// Absent keys are zero, which the store reads as its defaults: the cap at
	// its default and the yield off.
	require.NoError(t, os.WriteFile(path, []byte(base), 0o600))
	cfg, err = Load(path)
	require.NoError(t, err)
	assert.Zero(t, cfg.Compaction.MaxBytesPerSec)
	assert.Zero(t, cfg.Compaction.YieldLatencyMs)
}

func TestLoad_RepairTable(t *testing.T) {
	write := func(t *testing.T, body string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "s3d.toml")
		require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
		return path
	}
	const base = "version = 1\nregion = \"ap-southeast-2\"\n\n[rs]\ndata = 2\nparity = 1\n"

	t.Run("set", func(t *testing.T) {
		cfg, err := Load(write(t, base+`
[repair]
enabled = true
workers = 4
page_size = 256
interval_seconds = 120
`))
		require.NoError(t, err)
		assert.True(t, cfg.Repair.IsEnabled())
		assert.Equal(t, 4, cfg.Repair.Workers)
		assert.Equal(t, 256, cfg.Repair.PageSize)
		assert.Equal(t, 120, cfg.Repair.IntervalSeconds)
	})

	// Absent means on, while the tunables still fall back to the sweep's own
	// defaults. The two are separate questions: whether to sweep, and how hard.
	t.Run("absent runs the sweep", func(t *testing.T) {
		cfg, err := Load(write(t, base))
		require.NoError(t, err)
		assert.True(t, cfg.Repair.IsEnabled(), "repair runs unless it is turned off")
		assert.Zero(t, cfg.Repair.Workers, "an absent tunable takes the sweep's default")
	})

	// Explicitly off is what a fault scenario needs to observe damage without
	// the sweep repairing it underneath the observation.
	t.Run("explicitly off", func(t *testing.T) {
		cfg, err := Load(write(t, base+"\n[repair]\nenabled = false\n"))
		require.NoError(t, err)
		assert.False(t, cfg.Repair.IsEnabled())
	})

	// The retention boundary decides whether a returning node replays the log
	// or takes a whole snapshot. A profile that says nothing has to keep taking
	// the replica's defaults, or every existing cluster changes behaviour on
	// upgrade; a profile that pins it small is how a test reaches the snapshot
	// path in a dozen writes rather than five thousand.
	t.Run("meta table", func(t *testing.T) {
		cfg, err := Load(write(t, base+`
[meta]
snapshot_interval_seconds = 1
snapshot_threshold = 4
trailing_logs = 8
`))
		require.NoError(t, err)
		assert.Equal(t, Meta{SnapshotIntervalSeconds: 1, SnapshotThreshold: 4, TrailingLogs: 8}, cfg.Meta)

		absent, err := Load(write(t, base))
		require.NoError(t, err)
		assert.Equal(t, Meta{}, absent.Meta, "an absent [meta] leaves every knob at the replica's default")
	})

	// Absent, true and false are three distinct states here, which is why the
	// fields are pointers: a cluster stays writable through a node loss unless
	// the operator has decided it should not.
	t.Run("rs availability settings", func(t *testing.T) {
		on, err := Load(write(t, base+"degraded_writes = true\nhinted_handoff = true\n"))
		require.NoError(t, err)
		assert.True(t, on.RS.DegradedWritesEnabled())
		assert.True(t, on.RS.HintedHandoffEnabled())

		off, err := Load(write(t, base+"degraded_writes = false\nhinted_handoff = false\n"))
		require.NoError(t, err)
		assert.False(t, off.RS.DegradedWritesEnabled(), "an operator can still refuse the window")
		assert.False(t, off.RS.HintedHandoffEnabled())

		absent, err := Load(write(t, base))
		require.NoError(t, err)
		assert.True(t, absent.RS.DegradedWritesEnabled(), "absent means on")
		assert.True(t, absent.RS.HintedHandoffEnabled(), "absent means on")
	})

	t.Run("stream range reads", func(t *testing.T) {
		on, err := Load(write(t, base+"stream_range_reads = true\n"))
		require.NoError(t, err)
		assert.True(t, on.RS.StreamRangeReadsEnabled())

		absent, err := Load(write(t, base))
		require.NoError(t, err)
		assert.False(t, absent.RS.StreamRangeReadsEnabled(), "absent means off")
	})
}

// TestValidate_AdminPort covers the admin listener's port: it shares the host's
// cluster plane with the nodes, so it collides with theirs the same way, and a
// host that names none simply runs no listener.
func TestValidate_AdminPort(t *testing.T) {
	cfg := func(port int) *Config {
		return &Config{
			Version: Version,
			Region:  "ap-southeast-2",
			RS:      RS{Data: 1, Parity: 0},
			Hosts: []Host{{
				ID:        1,
				Addr:      "10.0.0.1",
				AdminPort: port,
				Nodes: []Node{
					{ID: 1, Role: RoleGate, Port: 8443},
					{ID: 2, Role: RoleBlob, Port: 9991, DataDir: "/var/lib/predastore/blob"},
				},
			}},
		}
	}

	t.Run("absent runs no listener", func(t *testing.T) {
		require.NoError(t, cfg(0).Validate())
	})

	t.Run("accepted on a free port", func(t *testing.T) {
		require.NoError(t, cfg(9100).Validate())
	})

	t.Run("rejected on a node's port", func(t *testing.T) {
		err := cfg(9991).Validate()

		require.Error(t, err)
		assert.Contains(t, err.Error(), "already used by node 2")
	})

	// The S3 port is the one it must never take: answering health there would
	// put it on the public interface, which is the whole reason it is separate.
	t.Run("rejected on the gate's S3 port", func(t *testing.T) {
		err := cfg(8443).Validate()

		require.Error(t, err)
		assert.Contains(t, err.Error(), "already used by node 1")
	})

	t.Run("rejected when it is not a port", func(t *testing.T) {
		for _, port := range []int{-1, 70000} {
			err := cfg(port).Validate()

			require.Error(t, err)
			assert.Contains(t, err.Error(), "is not a port")
		}
	})
}

// The endpoint listener is a gate's, sits beside the host's other ports, and
// verifies node certificates against tls_ca, so a gate without one is refused.
func TestValidate_EndpointPort(t *testing.T) {
	cfg := func(gateEndpoint, blobEndpoint int, ca string) *Config {
		return &Config{
			Version: Version,
			Region:  "ap-southeast-2",
			RS:      RS{Data: 1, Parity: 0},
			Hosts: []Host{{
				ID:        1,
				Addr:      "10.0.0.1",
				AdminPort: 9100,
				TLSCA:     ca,
				Nodes: []Node{
					{ID: 1, Role: RoleGate, Port: 8443, EndpointPort: gateEndpoint},
					{ID: 2, Role: RoleBlob, Port: 9991, DataDir: "/var/lib/predastore/blob", EndpointPort: blobEndpoint},
				},
			}},
		}
	}
	const ca = "/etc/spinifex/ca.pem"

	require.NoError(t, cfg(0, 0, "").Validate(), "absent runs no listener and needs no CA")
	require.NoError(t, cfg(8474, 0, ca).Validate())

	for name, tc := range map[string]struct {
		c    *Config
		want string
	}{
		"without tls_ca":           {cfg(8474, 0, ""), "has no tls_ca"},
		"relative tls_ca":          {cfg(8474, 0, "ca.pem"), "must be absolute"},
		"on a blob node":           {cfg(0, 8474, ca), "must not set endpoint_port"},
		"not a port":               {cfg(70000, 0, ca), "is not a port"},
		"on the gate's S3 port":    {cfg(8443, 0, ca), "already used by node 1"},
		"on a blob node's port":    {cfg(9991, 0, ca), "already used by node 2"},
		"on the host's admin port": {cfg(9100, 0, ca), "admin_port"},
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorContains(t, tc.c.Validate(), tc.want)
		})
	}
}

// The OTel bridge stringifies a named integer it has no case for, so an id that
// stopped resolving to a plain integer could no longer be grouped by in the sink.
func TestIDsResolveToIntegerLogValues(t *testing.T) {
	for _, v := range []any{NodeID(4), HostID(2)} {
		got := slog.AnyValue(v).Resolve()
		require.Equal(t, slog.KindUint64, got.Kind(), "%T", v)
	}
	assert.Equal(t, uint64(4), slog.AnyValue(NodeID(4)).Resolve().Uint64())
}
