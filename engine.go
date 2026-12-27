// Package engine is the storage engine of VDB for Postgres: it reads the Source,
// answers vdb.so, carries vdb-core's storage requests out in VDB's own
// PostgreSQL, and stands between the clients and that server.
package engine

import (
	"bufio"
	"crypto/tls"
	"errors"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	core "github.com/virtual-db/vdb-core"
)

// An engine serves one App per process, so these are package variables.
var (
	config Config
	api    core.DriverAPI
	ids    atomic.Uint64
	debug  bool
)

// Config is what the engine needs to run. A zero number means "no limit" or
// "off", except where said; DefaultConfig has the values the product starts from.
type Config struct {
	Socket string // Unix socket on which vdb.so reaches the engine
	Server string // the socket of VDB's PostgreSQL, which clients must not reach themselves

	// SourceDSN is the libpq keywords of the Source's service account, without dbname.
	SourceDSN string
	// ClientTLS is offered to clients that ask for TLS; nil: no TLS.
	ClientTLS *tls.Config
	// Login decides whether a client may log in, before PostgreSQL hears of it.
	// It talks to the client over conn and in, and returns an error when the
	// client has been refused (and told so). nil: PostgreSQL's own rules.
	Login func(conn net.Conn, in *bufio.Reader, secure bool, params map[string]string) error

	IdentityLimit int  // Source rows one transaction locks singly before it asks for one lock on all
	Debug         bool // log every request
	PluginDir     string

	// The same settings as VDB for MySQL.
	BatchRows  int  // rows per page read from the Source; 0: everything at once
	BatchBytes int  // a page and a batch of writes shrink to about this
	WriteBatch int  // rows of one statement vdb.so sends per message; 0: one by one
	ReadAhead  bool // fetch the next page while the last one is used

	SnapshotIdle    time.Duration // a snapshot nobody reads from is closed after it
	SnapshotMaxAge  time.Duration // no statement starts on an older one
	SnapshotRelaxed bool          // take a new one instead of failing
	DeltaMaxBytes   uint64        // what VDB may store
	MemoryReserve   float64       // the share of the memory that stays free
}

// DefaultConfig returns the settings VDB starts from.
func DefaultConfig() Config {
	return Config{IdentityLimit: 5000, BatchRows: 4096, BatchBytes: 512 << 10, WriteBatch: 1000, ReadAhead: true,
		SnapshotIdle: time.Minute, SnapshotMaxAge: 15 * time.Minute}
}

// CoreConfig is the part of the settings that belongs to vdb-core.
func (c Config) CoreConfig() core.Config {
	return core.Config{PluginDir: c.PluginDir, DeltaMaxBytes: c.DeltaMaxBytes, MemoryReserve: c.MemoryReserve}
}

// Driver serves vdb.so, one connection per PostgreSQL session, and, once
// ServeClients is called, the clients.
type Driver struct {
	l net.Listener

	mu      sync.Mutex
	clients []net.Listener
	stopped bool
}

// NewDriver opens the socket for vdb.so. vdb-core runs and stops the driver.
func NewDriver(c Config, a core.DriverAPI) (*Driver, error) {
	if c.Socket == "" || c.SourceDSN == "" || c.Server == "" {
		return nil, errors.New("engine: Socket, SourceDSN and Server must be set")
	}
	if c.IdentityLimit < 1 {
		c.IdentityLimit = DefaultConfig().IdentityLimit
	}
	config, api, debug = c, a, c.Debug
	l, err := listen(c.Socket, 0o700)
	if err != nil {
		return nil, err
	}
	return &Driver{l: l}, nil
}

// ServeClients accepts clients at a path or host:port until Stop. The product
// calls it once the environment is complete, so an open port means ready.
func (d *Driver) ServeClients(at string) error {
	l, err := listen(at, 0o777)
	if err != nil {
		return err
	}
	d.mu.Lock()
	if d.stopped {
		d.mu.Unlock()
		return l.Close()
	}
	d.clients = append(d.clients, l)
	d.mu.Unlock()
	return acceptClients(l)
}

func listen(at string, mode os.FileMode) (net.Listener, error) {
	if !strings.HasPrefix(at, "/") {
		return net.Listen("tcp", at)
	}
	_ = os.Remove(at)
	l, err := net.Listen("unix", at)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(at, mode); err != nil {
		_ = l.Close()
		return nil, err
	}
	return l, nil
}

// Source gives vdb-core the reader of the Source.
func (d *Driver) Source() core.Source { return source{} }

// Storage tells vdb-core to keep changed rows in VDB's own PostgreSQL.
func (d *Driver) Storage() core.Storage { return storage{} }

// Stop closes the sockets, which ends Run.
func (d *Driver) Stop() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.stopped = true
	var errs []error
	for _, l := range d.clients {
		errs = append(errs, l.Close())
	}
	return errors.Join(append(errs, d.l.Close())...)
}

// Run accepts the sessions of vdb.so until Stop.
func (d *Driver) Run() error {
	stop := make(chan struct{})
	defer close(stop)
	go releaseMemory(stop)
	for {
		c, err := d.l.Accept()
		if errors.Is(err, net.ErrClosed) {
			return nil
		}
		if err != nil {
			log.Print(err)
			return err
		}
		go serve(c)
	}
}

// sourceDSN is the Source's connection string for one database.
func sourceDSN(db string) string {
	return config.SourceDSN + " dbname='" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(db) + "'"
}
