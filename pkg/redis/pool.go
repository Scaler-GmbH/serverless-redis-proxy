package redis

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"serverless-redis-proxy/pkg/discovery"
	"serverless-redis-proxy/pkg/telemetry"

	"github.com/redis/go-redis/v9"
)

type Mode string

const (
	ModeStandalone Mode = "standalone"
	ModeEmulated   Mode = "emulated"
	ModeCluster    Mode = "cluster"
)

// ConnectionPool owns all backend clients for the lifetime of the process.
type ConnectionPool struct {
	mode          Mode
	password      string
	cluster       *redis.ClusterClient
	standalone    map[int]*redis.Client
	nodeClients   map[string]*redis.Client
	standaloneOpt *redis.Options
	nodeOpt       *redis.Options
	mu            sync.RWMutex
	reloadMu      sync.Mutex
	knownMasters  map[string]struct{}
	breakers      map[string]*nodeBreaker
	slotOwners    [slotCount]string
	scriptBodies  map[string]string
	topologyGen   atomic.Uint64
	topologyReady atomic.Bool
	ready         atomic.Bool
	lastHealthy   atomic.Int64
	draining      atomic.Bool
	stop          chan struct{}
	wg            sync.WaitGroup

	rideThrough       time.Duration
	requestTimeout    time.Duration
	maxPipeline       int
	maxInFlight       int
	inflight          chan struct{}
	queue             chan struct{}
	queueTimeout      time.Duration
	stateFile         string
	collapseDatabases bool
	prefixDatabases   bool
}

// NewConnectionPool creates and validates a process-lifetime backend.
func NewConnectionPool() (*ConnectionPool, error) {
	mode := Mode(strings.ToLower(env("REDIS_MODE", string(ModeStandalone))))
	switch mode {
	case ModeStandalone, ModeEmulated, ModeCluster:
	default:
		return nil, fmt.Errorf("invalid REDIS_MODE %q", mode)
	}

	collapseDatabases, err := envBool("CLUSTER_COLLAPSE_DATABASES", true)
	if err != nil {
		return nil, err
	}
	prefixDatabases, err := envBool("CLUSTER_PREFIX_DATABASES", false)
	if err != nil {
		return nil, err
	}

	p := &ConnectionPool{
		mode:              mode,
		password:          os.Getenv("REDIS_PASSWORD"),
		standalone:        make(map[int]*redis.Client),
		nodeClients:       make(map[string]*redis.Client),
		knownMasters:      make(map[string]struct{}),
		breakers:          make(map[string]*nodeBreaker),
		scriptBodies:      make(map[string]string),
		stop:              make(chan struct{}),
		rideThrough:       envDuration("RIDE_THROUGH_SECONDS", 90*time.Second),
		requestTimeout:    envDuration("REDIS_REQUEST_TIMEOUT_SECONDS", 45*time.Second),
		maxPipeline:       envInt("MAX_PIPELINE_COMMANDS", 1000),
		maxInFlight:       envInt("MAX_INFLIGHT", 1024),
		queueTimeout:      time.Duration(envInt("BACKPRESSURE_QUEUE_TIMEOUT_MS", 250)) * time.Millisecond,
		stateFile:         env("REDIS_TOPOLOGY_CACHE", ""),
		collapseDatabases: collapseDatabases,
		prefixDatabases:   prefixDatabases,
	}
	p.inflight = make(chan struct{}, p.maxInFlight)
	p.queue = make(chan struct{}, envInt("MAX_QUEUE", 256))
	if err := p.loadScriptRegistry(os.Getenv("REDIS_SCRIPT_DIR")); err != nil {
		return nil, err
	}

	tlsConfig, err := backendTLSConfig()
	if err != nil {
		return nil, err
	}
	base := &redis.Options{
		Password:     p.password,
		Protocol:     2,
		PoolSize:     max(10, p.maxInFlight/4),
		MinIdleConns: 2,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  p.requestTimeout,
		WriteTimeout: p.requestTimeout,
		PoolTimeout:  10 * time.Second,
		MaxRetries:   -1,
		TLSConfig:    tlsConfig,
	}
	nodeOpt := *base
	p.nodeOpt = &nodeOpt

	if mode == ModeCluster {
		seeds, err := discovery.LoadSeeds(context.Background(), discovery.Config{
			Static:    env("REDIS_SEEDS", legacySeed()),
			StateFile: p.stateFile,
		})
		if err != nil {
			return nil, err
		}
		cpSeeds, cpPassword, cpErr := discovery.ControlPlaneSeeds(context.Background(),
			os.Getenv("CONTROL_PLANE_URL"), os.Getenv("CLUSTER_ID"),
			os.Getenv("CONTROL_PLANE_TOKEN"), env("NETWORK_EXPOSURE", "private"))
		if cpErr != nil && len(seeds) == 0 {
			return nil, fmt.Errorf("control-plane bootstrap: %w", cpErr)
		}
		seeds = append(seeds, cpSeeds...)
		if base.Password == "" && cpPassword != "" {
			base.Password = cpPassword
			p.password = cpPassword
		}
		if len(seeds) == 0 {
			return nil, fmt.Errorf("REDIS_SEEDS must contain at least one cluster seed")
		}
		for _, seed := range seeds {
			p.knownMasters[seed] = struct{}{}
		}
		p.cluster = redis.NewClusterClient(&redis.ClusterOptions{
			Addrs:    seeds,
			Password: base.Password,
			Protocol: 2,
			// -1 becomes zero retries in go-redis. Its redirect loop also
			// retries ambiguous transport failures, so the proxy owns all retry
			// decisions and executes validated MOVED targets explicitly.
			MaxRedirects:   -1,
			ReadOnly:       false,
			RouteRandomly:  false,
			RouteByLatency: false,
			MaxRetries:     -1,
			PoolSize:       base.PoolSize,
			MinIdleConns:   base.MinIdleConns,
			DialTimeout:    base.DialTimeout,
			ReadTimeout:    base.ReadTimeout,
			WriteTimeout:   base.WriteTimeout,
			PoolTimeout:    base.PoolTimeout,
			TLSConfig:      tlsConfig,
			Dialer:         p.secureDial,
		})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := p.refreshTopology(ctx); err != nil {
			_ = p.cluster.Close()
			return nil, fmt.Errorf("load Dragonfly cluster topology: %w", err)
		}
		if err := p.ValidateSlotHash(ctx); err != nil {
			_ = p.cluster.Close()
			return nil, err
		}
		p.preloadScripts(ctx)
		p.probeMasterRoles(ctx)
		if p.lastHealthy.Load() == 0 {
			_ = p.cluster.Close()
			return nil, fmt.Errorf("not all Dragonfly masters are reachable and writable")
		}
		p.ready.Store(true)
		p.wg.Add(1)
		go p.topologyLoop()
		return p, nil
	}

	base.Addr = legacySeed()
	p.standaloneOpt = base
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := p.GetClient(0).Ping(ctx).Err(); err != nil {
		_ = p.GetClient(0).Close()
		return nil, fmt.Errorf("connect to Dragonfly/Redis at %s: %w", base.Addr, err)
	}
	role, err := p.GetClient(0).Do(ctx, "ROLE").Slice()
	if err != nil || len(role) == 0 || !strings.EqualFold(fmt.Sprint(role[0]), "master") {
		_ = p.GetClient(0).Close()
		return nil, fmt.Errorf("backend at %s is not a writable master", base.Addr)
	}
	p.lastHealthy.Store(time.Now().UnixNano())
	p.ready.Store(true)
	p.wg.Add(1)
	go p.standaloneHealthLoop()
	return p, nil
}

type untrustedRedirectError struct{ addr string }
type nodeCircuitError struct{ addr string }

func (e *untrustedRedirectError) Error() string {
	return "refusing unknown Dragonfly redirect target " + e.addr
}
func (e *nodeCircuitError) Error() string { return "Dragonfly node circuit is open for " + e.addr }

func (p *ConnectionPool) secureDial(ctx context.Context, network, addr string) (net.Conn, error) {
	if p.topologyReady.Load() && !p.KnownMaster(addr) {
		return nil, &untrustedRedirectError{addr: addr}
	}
	if p.breakerOpen(addr) {
		return nil, &nodeCircuitError{addr: addr}
	}
	conn, err := (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext(ctx, network, addr)
	p.recordDial(addr, err)
	return conn, err
}

type nodeBreaker struct {
	failures int
	openTill time.Time
}

func (p *ConnectionPool) breakerOpen(addr string) bool {
	p.mu.RLock()
	breaker := p.breakers[addr]
	p.mu.RUnlock()
	return breaker != nil && time.Now().Before(breaker.openTill)
}

func (p *ConnectionPool) recordDial(addr string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	breaker := p.breakers[addr]
	if breaker == nil {
		breaker = &nodeBreaker{}
		p.breakers[addr] = breaker
	}
	if err == nil {
		breaker.failures = 0
		breaker.openTill = time.Time{}
		return
	}
	breaker.failures++
	if breaker.failures >= 3 {
		breaker.openTill = time.Now().Add(2 * time.Second)
	}
}

func legacySeed() string {
	return net.JoinHostPort(env("REDIS_HOST", "127.0.0.1"), env("REDIS_PORT", "6379"))
}

// GetClient is retained for local helper compatibility. Cluster callers must use
// ExecuteCommand/ExecutePipeline so slot routing remains centralized.
func (p *ConnectionPool) GetClient(dbNumber int) *redis.Client {
	p.mu.Lock()
	defer p.mu.Unlock()
	if client := p.standalone[dbNumber]; client != nil {
		return client
	}
	opts := *p.standaloneOpt
	opts.DB = dbNumber
	client := redis.NewClient(&opts)
	p.standalone[dbNumber] = client
	return client
}

func (p *ConnectionPool) Close() error {
	if p.draining.Swap(true) {
		return nil
	}
	close(p.stop)
	p.wg.Wait()
	p.ready.Store(false)
	if p.cluster != nil {
		return p.cluster.Close()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	var first error
	for _, client := range p.standalone {
		if err := client.Close(); err != nil && first == nil {
			first = err
		}
	}
	for _, client := range p.nodeClients {
		if err := client.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (p *ConnectionPool) directNodeClient(addr string) *redis.Client {
	p.mu.Lock()
	defer p.mu.Unlock()
	if client := p.nodeClients[addr]; client != nil {
		return client
	}
	options := *p.nodeOpt
	options.Addr = addr
	options.DB = 0
	options.Dialer = p.secureDial
	client := redis.NewClient(&options)
	p.nodeClients[addr] = client
	return client
}

func (p *ConnectionPool) SlotOwner(slot int) string {
	if slot < 0 || slot >= slotCount {
		return ""
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.slotOwners[slot]
}

func (p *ConnectionPool) Mode() Mode      { return p.mode }
func (p *ConnectionPool) IsCluster() bool { return p.mode == ModeCluster }
func (p *ConnectionPool) Ready() bool {
	last := p.lastHealthy.Load()
	return p.ready.Load() && !p.draining.Load() && last > 0 &&
		time.Since(time.Unix(0, last)) <= p.rideThrough
}
func (p *ConnectionPool) SetDraining(v bool)            { p.draining.Store(v) }
func (p *ConnectionPool) RequestTimeout() time.Duration { return p.requestTimeout }
func (p *ConnectionPool) MaxPipeline() int              { return p.maxPipeline }

func (p *ConnectionPool) Acquire(ctx context.Context) bool {
	if p.draining.Load() {
		return false
	}
	select {
	case p.queue <- struct{}{}:
		defer func() { <-p.queue }()
	default:
		return false
	}
	timer := time.NewTimer(p.queueTimeout)
	defer timer.Stop()
	select {
	case p.inflight <- struct{}{}:
		if p.draining.Load() {
			<-p.inflight
			return false
		}
		return true
	case <-ctx.Done():
		return false
	case <-timer.C:
		return false
	}
}

func (p *ConnectionPool) Release() { <-p.inflight }

func (p *ConnectionPool) topologyLoop() {
	defer p.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-p.stop:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = p.refreshTopology(ctx)
			p.probeMasterRoles(ctx)
			cancel()
		}
	}
}

func (p *ConnectionPool) standaloneHealthLoop() {
	defer p.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-p.stop:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			role, err := p.GetClient(0).Do(ctx, "ROLE").Slice()
			cancel()
			if err == nil && len(role) > 0 && strings.EqualFold(fmt.Sprint(role[0]), "master") {
				p.lastHealthy.Store(time.Now().UnixNano())
			}
		}
	}
}

func (p *ConnectionPool) probeMasterRoles(ctx context.Context) {
	if p.cluster == nil {
		return
	}
	roleChanged := false
	allHealthy := true
	err := p.cluster.ForEachMaster(ctx, func(ctx context.Context, client *redis.Client) error {
		role, err := client.Do(ctx, "ROLE").Slice()
		if err != nil {
			telemetry.TrackError("master_role_probe")
			telemetry.TrackMasterProbe(client.Options().Addr, false)
			allHealthy = false
			return nil
		}
		if len(role) == 0 || !strings.EqualFold(fmt.Sprint(role[0]), "master") {
			telemetry.TrackMasterProbe(client.Options().Addr, false)
			roleChanged = true
			allHealthy = false
		} else {
			telemetry.TrackMasterProbe(client.Options().Addr, true)
		}
		return nil
	})
	if err != nil {
		allHealthy = false
	}
	if allHealthy {
		p.lastHealthy.Store(time.Now().UnixNano())
	}
	if roleChanged {
		_ = p.refreshTopology(ctx)
	}
}

func (p *ConnectionPool) refreshTopology(ctx context.Context) error {
	if p.cluster == nil {
		return nil
	}
	p.reloadMu.Lock()
	defer p.reloadMu.Unlock()
	p.cluster.ReloadState(ctx)
	slots, err := p.cluster.ClusterSlots(ctx).Result()
	if err != nil {
		telemetry.TrackTopologyReload(false)
		return err
	}
	masters := make(map[string]struct{})
	var owners [slotCount]string
	for _, slot := range slots {
		if len(slot.Nodes) > 0 {
			addr := slot.Nodes[0].Addr
			masters[addr] = struct{}{}
			for index := slot.Start; index <= slot.End && index < slotCount; index++ {
				owners[index] = addr
			}
		}
	}
	if len(masters) == 0 {
		telemetry.TrackTopologyReload(false)
		return fmt.Errorf("Dragonfly returned no masters")
	}
	p.mu.Lock()
	changed := !sameSet(p.knownMasters, masters)
	p.knownMasters = masters
	p.slotOwners = owners
	var staleClients []*redis.Client
	for addr, client := range p.nodeClients {
		if _, exists := masters[addr]; !exists {
			staleClients = append(staleClients, client)
			delete(p.nodeClients, addr)
		}
	}
	if changed {
		p.topologyGen.Add(1)
	}
	p.mu.Unlock()
	for _, client := range staleClients {
		_ = client.Close()
	}
	p.topologyReady.Store(true)
	p.ready.Store(true)
	if p.stateFile != "" {
		addrs := make([]string, 0, len(masters))
		for addr := range masters {
			addrs = append(addrs, addr)
		}
		_ = discovery.SaveSeeds(p.stateFile, addrs)
	}
	if changed {
		p.preloadScripts(ctx)
	}
	telemetry.TrackTopologyReload(true)
	return nil
}

func (p *ConnectionPool) RefreshTopology(ctx context.Context) error {
	return p.refreshTopology(ctx)
}

func (p *ConnectionPool) KnownMaster(addr string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	_, ok := p.knownMasters[addr]
	return ok
}

func sameSet(a, b map[string]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for key := range a {
		if _, ok := b[key]; !ok {
			return false
		}
	}
	return true
}

func env(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func envInt(key string, fallback int) int {
	value, err := strconv.Atoi(env(key, strconv.Itoa(fallback)))
	if err != nil || value <= 0 {
		return fallback
	}
	return value
}

func envBool(key string, fallback bool) (bool, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean: %w", key, err)
	}
	return parsed, nil
}

// resolveDatabase maps a requested logical database to the effective backend
// database, reporting whether it was collapsed and which key prefix (if any)
// must be applied to namespace it.
func (p *ConnectionPool) resolveDatabase(db int) (int, bool, string, *CommandResult) {
	if !p.IsCluster() || db == 0 {
		return db, false, "", nil
	}
	if p.prefixDatabases {
		return 0, false, databasePrefix(db), nil
	}
	if p.collapseDatabases {
		return 0, true, "", nil
	}
	return db, false, "", failure(
		"Dragonfly cluster mode supports database 0 only; set CLUSTER_COLLAPSE_DATABASES=true to map non-zero databases to database 0",
		http.StatusBadRequest,
	)
}

// CollapseDatabases reports whether non-zero databases share database 0's
// keyspace. Prefixing supersedes collapsing because prefixed databases keep
// logical separation.
func (p *ConnectionPool) CollapseDatabases() bool {
	return p.IsCluster() && p.collapseDatabases && !p.prefixDatabases
}

// PrefixDatabases reports whether non-zero databases are namespaced onto
// database 0 with a db<N>: key prefix.
func (p *ConnectionPool) PrefixDatabases() bool {
	return p.IsCluster() && p.prefixDatabases
}

func databasePrefix(db int) string {
	if db == 0 {
		return ""
	}
	return fmt.Sprintf("db%d:", db)
}

func envDuration(key string, fallback time.Duration) time.Duration {
	return time.Duration(envInt(key, int(fallback/time.Second))) * time.Second
}

func backendTLSConfig() (*tls.Config, error) {
	if !strings.EqualFold(os.Getenv("REDIS_TLS"), "true") {
		return nil, nil
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: os.Getenv("REDIS_TLS_SERVER_NAME")}
	if caFile := os.Getenv("REDIS_TLS_CA_FILE"); caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("read REDIS_TLS_CA_FILE: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("REDIS_TLS_CA_FILE contains no certificates")
		}
		config.RootCAs = pool
	}
	certFile, keyFile := os.Getenv("REDIS_TLS_CERT_FILE"), os.Getenv("REDIS_TLS_KEY_FILE")
	if certFile != "" || keyFile != "" {
		if certFile == "" || keyFile == "" {
			return nil, fmt.Errorf("both REDIS_TLS_CERT_FILE and REDIS_TLS_KEY_FILE are required")
		}
		certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("load Redis client certificate: %w", err)
		}
		config.Certificates = []tls.Certificate{certificate}
	}
	return config, nil
}

var BannedCommands = map[string]bool{
	"flushdb":           true,
	"flushall":          true,
	"dump":              true,
	"configset":         true,
	"config":            true,
	"slaveof":           true,
	"slaveofnoone":      true,
	"replicaof":         true,
	"replicaofnoone":    true,
	"modulelist":        true,
	"moduleload":        true,
	"moduleunload":      true,
	"monitor":           true,
	"memorydoctor":      true,
	"memoryhelp":        true,
	"memorymallocstats": true,
	"memorypurge":       true,
	"memorystats":       true,
	"memoryusage":       true,
	"shutdown":          true,
	"save":              true,
	"slowlog":           true,
	"sync":              true,
	"scriptdebug":       true,
	"scriptflush":       true,
	"scriptkill":        true,
	"scriptload":        true,
	"scriptexists":      true,
	"bgsave":            true,
	"bgrewriteaof":      true,
	"keys":              true,
	"subscribe":         true,
	"psubscribe":        true,
	"ssubscribe":        true,
	"unsubscribe":       true,
	"punsubscribe":      true,
	"sunsubscribe":      true,
	"blpop":             true,
	"brpop":             true,
	"blmove":            true,
	"bzpopmin":          true,
	"bzpopmax":          true,
	"wait":              true,
	"move":              true,
	"swapdb":            true,
	"failover":          true,
	"migrate":           true,
	"reset":             true,
	"debug":             true,
	"dfly":              true,
	"dflycluster":       true,
	"dflymigrate":       true,
	"eval":              true,
}

func IsCommandBanned(command string) bool {
	return BannedCommands[strings.ToLower(command)]
}

func IsCommandAllowed(command string, args []interface{}) bool {
	name := strings.ToLower(command)
	if IsCommandBanned(name) {
		return false
	}
	if name == "cluster" {
		return len(args) > 0 && strings.EqualFold(fmt.Sprint(args[0]), "keyslot")
	}
	if name == "client" && len(args) > 0 {
		switch strings.ToLower(fmt.Sprint(args[0])) {
		case "pause", "unpause", "kill", "migrate":
			return false
		}
	}
	if name == "xread" {
		for _, arg := range args {
			if strings.EqualFold(fmt.Sprint(arg), "block") {
				return false
			}
		}
	}
	return true
}
