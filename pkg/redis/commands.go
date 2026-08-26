package redis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"serverless-redis-proxy/pkg/telemetry"

	goredis "github.com/redis/go-redis/v9"
)

type CommandResult struct {
	Success           bool        `json:"success"`
	Result            interface{} `json:"result"`
	Error             string      `json:"error,omitempty"`
	Status            int         `json:"status"`
	Retries           int         `json:"-"`
	Slot              int         `json:"-"`
	Outcome           string      `json:"-"`
	DatabaseCollapsed bool        `json:"-"`
	DatabasePrefixed  bool        `json:"-"`
}

type PipelineCommand struct {
	Command string        `json:"command"`
	Args    []interface{} `json:"args"`
}

type TransactionRequest struct {
	Watch    []string          `json:"watch,omitempty"`
	Commands []PipelineCommand `json:"commands"`
}

type retryPolicyKey struct{}

func WithAtLeastOnce(ctx context.Context) context.Context {
	return context.WithValue(ctx, retryPolicyKey{}, true)
}

func atLeastOnce(ctx context.Context) bool {
	value, _ := ctx.Value(retryPolicyKey{}).(bool)
	return value
}

func (p *ConnectionPool) ExecuteCommand(ctx context.Context, command string, dbNumber int, args ...interface{}) *CommandResult {
	effectiveDB, collapsed, prefix, rejection := p.resolveDatabase(dbNumber)
	if rejection != nil {
		return rejection
	}
	result := p.executeCommand(ctx, command, effectiveDB, prefix, args...)
	result.DatabaseCollapsed = collapsed
	result.DatabasePrefixed = prefix != ""
	if collapsed {
		telemetry.TrackDatabaseCollapse(command)
	}
	if prefix != "" {
		telemetry.TrackDatabasePrefix(command)
	}
	return result
}

func (p *ConnectionPool) executeCommand(ctx context.Context, command string, dbNumber int, prefix string, args ...interface{}) *CommandResult {
	if !IsCommandAllowed(command, args) {
		return failure("Command not allowed.", http.StatusForbidden)
	}
	name := strings.ToLower(command)
	if prefix != "" {
		rewritten, err := prefixCommandArgs(name, args, prefix)
		if err != nil {
			return failure(err.Error(), http.StatusBadRequest)
		}
		args = rewritten
	}
	if p.IsCluster() {
		if name == "publish" {
			return failure("Dragonfly cluster mode supports sharded SPUBLISH, not global PUBLISH", http.StatusForbidden)
		}
		if name == "select" {
			if !p.CollapseDatabases() && !p.PrefixDatabases() {
				return failure(command+" is not supported in Dragonfly cluster mode", http.StatusForbidden)
			}
			if len(args) != 1 {
				return failure("SELECT requires exactly one database number", http.StatusBadRequest)
			}
			database, err := strconv.Atoi(fmt.Sprint(args[0]))
			if err != nil || database < 0 {
				return failure("SELECT requires a non-negative database number", http.StatusBadRequest)
			}
			return &CommandResult{Success: true, Result: map[string]interface{}{}, Status: http.StatusOK, Slot: -1}
		}
		if name == "readwrite" {
			return failure(command+" is not supported in Dragonfly cluster mode", http.StatusForbidden)
		}
		switch name {
		case "mget", "mset", "del", "unlink", "exists", "touch":
			return p.executeFanout(ctx, name, args)
		case "scan":
			return p.executeClusterScan(ctx, prefix, args)
		case "dbsize":
			return p.executeOnMasters(ctx, "dbsize", args, reduceSum)
		case "info":
			return p.executeOnMasters(ctx, "info", args, reduceInfo)
		case "randomkey":
			return p.executeClusterRandomKey(ctx, prefix)
		case "script":
			return failure("SCRIPT is operator-managed; use registered EVALSHA scripts", http.StatusForbidden)
		}
	}
	return p.executeOne(ctx, command, dbNumber, args...)
}

func (p *ConnectionPool) executeOne(ctx context.Context, command string, dbNumber int, args ...interface{}) *CommandResult {
	cmdArgs := append([]interface{}{command}, args...)
	slot := commandSlot(command, args)
	deadline := time.Now().Add(p.rideThrough)
	idempotent := IsIdempotent(command)
	retries := 0
	directAddr := ""

	for {
		var cmd *goredis.Cmd
		err := telemetry.WithRedisAttempt(ctx, command, slot, retries, func(attemptCtx context.Context) error {
			cmd = goredis.NewCmd(attemptCtx, cmdArgs...)
			if directAddr != "" {
				return p.directNodeClient(directAddr).Process(attemptCtx, cmd)
			}
			if p.cluster != nil {
				return p.cluster.Process(attemptCtx, cmd)
			}
			return p.GetClient(dbNumber).Process(attemptCtx, cmd)
		})
		if err == nil {
			value := cmd.Val()
			if value == "OK" {
				value = map[string]interface{}{}
			}
			return &CommandResult{Success: true, Result: value, Status: http.StatusOK, Retries: retries, Slot: slot}
		}
		if errors.Is(err, goredis.Nil) {
			return &CommandResult{Success: true, Result: nil, Status: http.StatusOK, Retries: retries, Slot: slot}
		}
		if !p.IsCluster() {
			result := failure(formatError(err), statusForError(err))
			result.Slot = slot
			return result
		}

		class := classifyError(err)
		if class == errorFatal || time.Now().After(deadline) || ctx.Err() != nil {
			result := failure(formatError(err), statusForError(err))
			result.Retries, result.Slot = retries, slot
			return result
		}
		if class == errorUnknown && !idempotent && !atLeastOnce(ctx) {
			telemetry.TrackUnknownOutcome(command)
			result := failure("backend outcome is unknown; non-idempotent command was not retried", http.StatusGatewayTimeout)
			result.Retries, result.Slot, result.Outcome = retries, slot, "unknown"
			return result
		}
		retries++
		telemetry.TrackRetry(command, errorClassName(class))
		if p.cluster != nil && (class == errorRedirect || class == errorRoleChanged || class == errorLoading) {
			refreshErr := p.RefreshTopology(ctx)
			if class == errorRedirect {
				movedSlot, addr, parseErr := parseMoved(err)
				if parseErr != nil {
					return failure(parseErr.Error(), http.StatusBadGateway)
				}
				if refreshErr != nil || !p.KnownMaster(addr) || p.SlotOwner(movedSlot) != addr {
					telemetry.TrackError("untrusted_moved")
					return failure("refusing MOVED target not present in authoritative Dragonfly topology", http.StatusBadGateway)
				}
				directAddr = addr
			} else {
				directAddr = ""
			}
		}
		if class != errorRedirect {
			delay := time.Duration(min(1000, 25*(1<<min(retries, 5)))) * time.Millisecond
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return failure(ctx.Err().Error(), http.StatusGatewayTimeout)
			}
		}
	}
}

func parseMoved(err error) (int, string, error) {
	parts := strings.Fields(err.Error())
	if len(parts) != 3 || parts[0] != "MOVED" {
		return -1, "", fmt.Errorf("invalid Dragonfly MOVED reply")
	}
	slot, parseErr := strconv.Atoi(parts[1])
	if parseErr != nil || slot < 0 || slot >= slotCount {
		return -1, "", fmt.Errorf("invalid Dragonfly MOVED slot")
	}
	if parts[2] == "" {
		return -1, "", fmt.Errorf("invalid Dragonfly MOVED target")
	}
	return slot, parts[2], nil
}

func (p *ConnectionPool) ExecutePipeline(ctx context.Context, dbNumber int, commands []PipelineCommand) *CommandResult {
	effectiveDB, collapsed, prefix, rejection := p.resolveDatabase(dbNumber)
	if rejection != nil {
		return rejection
	}
	result := p.executePipeline(ctx, effectiveDB, prefix, commands)
	result.DatabaseCollapsed = collapsed
	result.DatabasePrefixed = prefix != ""
	if collapsed {
		telemetry.TrackDatabaseCollapse("pipeline")
	}
	if prefix != "" {
		telemetry.TrackDatabasePrefix("pipeline")
	}
	return result
}

func (p *ConnectionPool) executePipeline(ctx context.Context, dbNumber int, prefix string, commands []PipelineCommand) *CommandResult {
	if len(commands) > p.maxPipeline {
		return failure(fmt.Sprintf("pipeline exceeds MAX_PIPELINE_COMMANDS (%d)", p.maxPipeline), http.StatusRequestEntityTooLarge)
	}
	results := make([]interface{}, len(commands))
	for index, command := range commands {
		result := p.executeCommand(ctx, command.Command, dbNumber, prefix, command.Args...)
		if result.Success {
			results[index] = map[string]interface{}{"result": result.Result}
		} else {
			results[index] = map[string]interface{}{"error": result.Error, "status": result.Status}
		}
	}
	return &CommandResult{Success: true, Result: results, Status: http.StatusOK, Slot: -1}
}

func (p *ConnectionPool) ExecuteTransaction(ctx context.Context, dbNumber int, request TransactionRequest) *CommandResult {
	effectiveDB, collapsed, prefix, rejection := p.resolveDatabase(dbNumber)
	if rejection != nil {
		return rejection
	}
	result := p.executeTransaction(ctx, effectiveDB, prefix, request)
	result.DatabaseCollapsed = collapsed
	result.DatabasePrefixed = prefix != ""
	if collapsed {
		telemetry.TrackDatabaseCollapse("transaction")
	}
	if prefix != "" {
		telemetry.TrackDatabasePrefix("transaction")
	}
	return result
}

func (p *ConnectionPool) executeTransaction(ctx context.Context, dbNumber int, prefix string, request TransactionRequest) *CommandResult {
	if !p.IsCluster() {
		return p.executeStandaloneTransaction(ctx, dbNumber, request)
	}
	if len(request.Commands) == 0 {
		return failure("transaction requires at least one command", http.StatusBadRequest)
	}
	if prefix != "" {
		watch := make([]string, len(request.Watch))
		for i, key := range request.Watch {
			watch[i] = prefix + key
		}
		request.Watch = watch
		commands := make([]PipelineCommand, len(request.Commands))
		for i, command := range request.Commands {
			rewritten, err := prefixCommandArgs(strings.ToLower(command.Command), command.Args, prefix)
			if err != nil {
				return failure(err.Error(), http.StatusBadRequest)
			}
			commands[i] = PipelineCommand{Command: command.Command, Args: rewritten}
		}
		request.Commands = commands
	}
	keys := append([]string(nil), request.Watch...)
	for _, command := range request.Commands {
		if !transactionCommandAllowed(command.Command) || !IsCommandAllowed(command.Command, command.Args) {
			return failure(fmt.Sprintf("%s is not allowed in an atomic transaction", command.Command), http.StatusForbidden)
		}
		extracted, err := commandKeys(command.Command, command.Args)
		if err != nil {
			return failure(err.Error(), http.StatusBadRequest)
		}
		keys = append(keys, extracted...)
	}
	if _, err := uniqueSlot(keys); err != nil {
		return failure(err.Error(), http.StatusBadRequest)
	}
	master, err := p.cluster.MasterForKey(ctx, keys[0])
	if err != nil {
		return failure(formatError(err), statusForError(err))
	}
	var commands []goredis.Cmder
	err = master.Watch(ctx, func(tx *goredis.Tx) error {
		var txErr error
		commands, txErr = tx.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
			for _, item := range request.Commands {
				pipe.Process(ctx, goredis.NewCmd(ctx, append([]interface{}{item.Command}, item.Args...)...))
			}
			return nil
		})
		return txErr
	}, request.Watch...)
	if err != nil {
		status := statusForError(err)
		if errors.Is(err, goredis.TxFailedErr) {
			status = http.StatusConflict
		}
		return failure(formatError(err), status)
	}
	result := make([]interface{}, len(commands))
	for i, command := range commands {
		if command.Err() != nil {
			result[i] = map[string]interface{}{"error": formatError(command.Err())}
		} else {
			result[i] = map[string]interface{}{"result": command.(*goredis.Cmd).Val()}
		}
	}
	return &CommandResult{Success: true, Result: result, Status: http.StatusOK, Slot: KeySlot(keys[0])}
}

func (p *ConnectionPool) executeStandaloneTransaction(ctx context.Context, db int, request TransactionRequest) *CommandResult {
	client := p.GetClient(db)
	var commands []goredis.Cmder
	err := client.Watch(ctx, func(tx *goredis.Tx) error {
		var txErr error
		commands, txErr = tx.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
			for _, item := range request.Commands {
				pipe.Process(ctx, goredis.NewCmd(ctx, append([]interface{}{item.Command}, item.Args...)...))
			}
			return nil
		})
		return txErr
	}, request.Watch...)
	if err != nil {
		return failure(formatError(err), statusForError(err))
	}
	values := make([]interface{}, len(commands))
	for i, command := range commands {
		values[i] = map[string]interface{}{"result": command.(*goredis.Cmd).Val()}
	}
	return &CommandResult{Success: true, Result: values, Status: http.StatusOK, Slot: -1}
}

func (p *ConnectionPool) executeFanout(ctx context.Context, command string, args []interface{}) *CommandResult {
	if command == "mset" && len(args)%2 != 0 {
		return failure("MSET requires key/value pairs", http.StatusBadRequest)
	}
	if len(args) == 0 {
		return failure(command+" requires keys", http.StatusBadRequest)
	}
	type group struct {
		args    []interface{}
		indexes []int
	}
	groups := map[int]*group{}
	step := 1
	if command == "mset" {
		step = 2
	}
	for i := 0; i < len(args); i += step {
		key := fmt.Sprint(args[i])
		slot := KeySlot(key)
		entry := groups[slot]
		if entry == nil {
			entry = &group{}
			groups[slot] = entry
		}
		entry.args = append(entry.args, args[i])
		if step == 2 {
			entry.args = append(entry.args, args[i+1])
		}
		entry.indexes = append(entry.indexes, i/step)
	}
	if len(groups) == 1 {
		return p.executeOne(ctx, command, 0, args...)
	}
	telemetry.TrackFanout(command, len(groups))

	var wg sync.WaitGroup
	var mu sync.Mutex
	results := make([]interface{}, len(args)/step)
	total := int64(0)
	var first *CommandResult
	for _, item := range groups {
		wg.Add(1)
		go func(item *group) {
			defer wg.Done()
			result := p.executeOne(ctx, command, 0, item.args...)
			mu.Lock()
			defer mu.Unlock()
			if !result.Success && first == nil {
				first = result
				return
			}
			if command == "mget" {
				values, _ := result.Result.([]interface{})
				for i, index := range item.indexes {
					if i < len(values) {
						results[index] = values[i]
					}
				}
			} else if value, ok := asInt64(result.Result); ok {
				total += value
			}
		}(item)
	}
	wg.Wait()
	if first != nil {
		return first
	}
	if command == "mget" {
		return &CommandResult{Success: true, Result: results, Status: http.StatusOK, Slot: -1}
	}
	if command == "mset" {
		return &CommandResult{Success: true, Result: map[string]interface{}{}, Status: http.StatusOK, Slot: -1}
	}
	return &CommandResult{Success: true, Result: total, Status: http.StatusOK, Slot: -1}
}

type scanCursor struct {
	Generation uint64            `json:"g"`
	Nodes      []string          `json:"n"`
	Cursors    map[string]uint64 `json:"c"`
	Index      int               `json:"i"`
}

func (p *ConnectionPool) executeClusterScan(ctx context.Context, prefix string, args []interface{}) *CommandResult {
	cursor := scanCursor{Generation: p.topologyGen.Load(), Cursors: map[string]uint64{}}
	raw := "0"
	if len(args) > 0 {
		raw = fmt.Sprint(args[0])
	}
	if raw != "0" {
		data, err := base64.RawURLEncoding.DecodeString(raw)
		if err != nil || json.Unmarshal(data, &cursor) != nil {
			return failure("invalid cluster SCAN cursor", http.StatusBadRequest)
		}
		if cursor.Generation != p.topologyGen.Load() {
			return failure("cluster topology changed; restart SCAN with cursor 0", http.StatusConflict)
		}
	}
	if len(cursor.Nodes) == 0 {
		var nodes []string
		err := p.cluster.ForEachMaster(ctx, func(ctx context.Context, client *goredis.Client) error {
			nodes = append(nodes, client.Options().Addr)
			return nil
		})
		if err != nil {
			return failure(formatError(err), statusForError(err))
		}
		sort.Strings(nodes)
		cursor.Nodes = nodes
	}
	var optionArgs []interface{}
	if len(args) > 1 {
		optionArgs = args[1:]
	}
	options := scanOptions(optionArgs)
	if prefix != "" {
		options.match = prefix + options.match
	}
	var keys []string
	for cursor.Index < len(cursor.Nodes) && len(keys) < options.count {
		addr := cursor.Nodes[cursor.Index]
		client, err := p.masterClient(addr)
		if err != nil {
			return failure(err.Error(), http.StatusServiceUnavailable)
		}
		var (
			page    []string
			next    uint64
			scanErr error
		)
		if options.kind == "" {
			page, next, scanErr = client.Scan(ctx, cursor.Cursors[addr], options.match, int64(options.count)).Result()
		} else {
			page, next, scanErr = client.ScanType(ctx, cursor.Cursors[addr], options.match, int64(options.count), options.kind).Result()
		}
		if scanErr != nil {
			return failure(formatError(scanErr), statusForError(scanErr))
		}
		for _, key := range page {
			if !p.slotOwnedBy(ctx, key, addr) {
				continue
			}
			if prefix != "" {
				keys = append(keys, strings.TrimPrefix(key, prefix))
				continue
			}
			// In prefix mode, database 0 is the unprefixed namespace: hide
			// other databases' prefixed keys from its scans.
			if p.PrefixDatabases() && hasDatabasePrefix(key) {
				continue
			}
			keys = append(keys, key)
		}
		cursor.Cursors[addr] = next
		if next == 0 {
			cursor.Index++
		}
		if len(keys) >= options.count || next != 0 {
			break
		}
	}
	nextCursor := "0"
	if cursor.Index < len(cursor.Nodes) {
		data, _ := json.Marshal(cursor)
		nextCursor = base64.RawURLEncoding.EncodeToString(data)
	}
	return &CommandResult{Success: true, Result: []interface{}{nextCursor, keys}, Status: http.StatusOK, Slot: -1}
}

type parsedScanOptions struct {
	match string
	count int
	kind  string
}

func scanOptions(args []interface{}) parsedScanOptions {
	result := parsedScanOptions{match: "*", count: 10}
	for i := 0; i+1 < len(args); i += 2 {
		switch strings.ToLower(fmt.Sprint(args[i])) {
		case "match":
			result.match = fmt.Sprint(args[i+1])
		case "count":
			if value, err := strconv.Atoi(fmt.Sprint(args[i+1])); err == nil && value > 0 {
				result.count = value
			}
		case "type":
			result.kind = fmt.Sprint(args[i+1])
		}
	}
	return result
}

func (p *ConnectionPool) slotOwnedBy(ctx context.Context, key, addr string) bool {
	_ = ctx
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.slotOwners[KeySlot(key)] == addr
}

func (p *ConnectionPool) masterClient(addr string) (*goredis.Client, error) {
	var found *goredis.Client
	err := p.cluster.ForEachMaster(context.Background(), func(_ context.Context, client *goredis.Client) error {
		if client.Options().Addr == addr {
			found = client
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if found == nil {
		return nil, fmt.Errorf("master %s is no longer present", addr)
	}
	return found, nil
}

type reducer func(map[string]interface{}) (interface{}, error)

func (p *ConnectionPool) executeOnMasters(ctx context.Context, command string, args []interface{}, reduce reducer) *CommandResult {
	values := map[string]interface{}{}
	var mu sync.Mutex
	err := p.cluster.ForEachMaster(ctx, func(ctx context.Context, client *goredis.Client) error {
		cmd := goredis.NewCmd(ctx, append([]interface{}{command}, args...)...)
		if err := client.Process(ctx, cmd); err != nil {
			return err
		}
		mu.Lock()
		values[client.Options().Addr] = cmd.Val()
		mu.Unlock()
		return nil
	})
	if err != nil {
		return failure(formatError(err), statusForError(err))
	}
	value, err := reduce(values)
	if err != nil {
		return failure(err.Error(), http.StatusBadGateway)
	}
	return &CommandResult{Success: true, Result: value, Status: http.StatusOK, Slot: -1}
}

func reduceSum(values map[string]interface{}) (interface{}, error) {
	var total int64
	for _, value := range values {
		number, ok := asInt64(value)
		if !ok {
			return nil, fmt.Errorf("unexpected numeric reply %T", value)
		}
		total += number
	}
	return total, nil
}

func reduceInfo(values map[string]interface{}) (interface{}, error) {
	var result strings.Builder
	addresses := make([]string, 0, len(values))
	for addr := range values {
		addresses = append(addresses, addr)
	}
	sort.Strings(addresses)
	for _, addr := range addresses {
		fmt.Fprintf(&result, "# Node %s\n%s\n", addr, fmt.Sprint(values[addr]))
	}
	return result.String(), nil
}

func (p *ConnectionPool) executeClusterRandomKey(ctx context.Context, prefix string) *CommandResult {
	var nodes []*goredis.Client
	_ = p.cluster.ForEachMaster(ctx, func(_ context.Context, client *goredis.Client) error {
		nodes = append(nodes, client)
		return nil
	})
	for _, client := range nodes {
		key, err := client.RandomKey(ctx).Result()
		if err != nil || key == "" || !p.slotOwnedBy(ctx, key, client.Options().Addr) {
			continue
		}
		if prefix != "" {
			if !strings.HasPrefix(key, prefix) {
				continue
			}
			return &CommandResult{Success: true, Result: strings.TrimPrefix(key, prefix), Status: http.StatusOK, Slot: KeySlot(key)}
		}
		if p.PrefixDatabases() && hasDatabasePrefix(key) {
			continue
		}
		return &CommandResult{Success: true, Result: key, Status: http.StatusOK, Slot: KeySlot(key)}
	}
	return &CommandResult{Success: true, Result: nil, Status: http.StatusOK, Slot: -1}
}

type errorClass int

const (
	errorFatal errorClass = iota
	errorRedirect
	errorRoleChanged
	errorLoading
	errorUnknown
)

func classifyError(err error) errorClass {
	if err == nil {
		return errorFatal
	}
	message := err.Error()
	var untrusted *untrustedRedirectError
	var circuit *nodeCircuitError
	switch {
	case errors.As(err, &untrusted):
		return errorRedirect
	case errors.As(err, &circuit):
		return errorLoading
	case strings.HasPrefix(message, "MOVED "):
		return errorRedirect
	case strings.HasPrefix(message, "READONLY "):
		return errorRoleChanged
	case strings.HasPrefix(message, "LOADING "), strings.Contains(message, "Cluster is not yet configured"):
		return errorLoading
	case isNetworkError(err):
		return errorUnknown
	default:
		return errorFatal
	}
}

func errorClassName(class errorClass) string {
	switch class {
	case errorRedirect:
		return "moved"
	case errorRoleChanged:
		return "readonly"
	case errorLoading:
		return "loading"
	case errorUnknown:
		return "unknown"
	default:
		return "fatal"
	}
}

func isNetworkError(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func statusForError(err error) int {
	if err == nil {
		return http.StatusOK
	}
	message := err.Error()
	switch {
	case strings.HasPrefix(message, "CROSSSLOT "), strings.Contains(message, "wrong number of arguments"):
		return http.StatusBadRequest
	case strings.HasPrefix(message, "NOAUTH "), strings.HasPrefix(message, "WRONGPASS "):
		return http.StatusBadGateway
	case strings.HasPrefix(message, "LOADING "), strings.HasPrefix(message, "READONLY "),
		strings.HasPrefix(message, "MOVED "), strings.Contains(message, "Cluster is not yet configured"):
		return http.StatusServiceUnavailable
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	default:
		return http.StatusBadRequest
	}
}

func IsIdempotent(command string) bool {
	switch strings.ToLower(command) {
	case "get", "mget", "set", "setex", "psetex", "hset", "hmset", "del", "unlink",
		"expire", "pexpire", "expireat", "pexpireat", "persist", "touch", "exists", "ttl",
		"pttl", "type", "scan", "dbsize", "info", "randomkey", "sismember", "smismember",
		"lrange", "hget", "hmget", "hgetall", "zrange", "zscore", "scard", "spublish", "ping":
		return true
	default:
		return false
	}
}

func transactionCommandAllowed(command string) bool {
	switch strings.ToLower(command) {
	case "multi", "exec", "discard", "watch", "unwatch", "select", "eval", "evalsha",
		"script", "cluster", "client", "config", "info", "dbsize", "randomkey", "flushall", "flushdb":
		return false
	default:
		return true
	}
}

func commandKeys(command string, args []interface{}) ([]string, error) {
	name := strings.ToLower(command)
	if len(args) == 0 {
		return nil, fmt.Errorf("%s requires a key", command)
	}
	switch name {
	case "mget", "del", "unlink", "exists", "touch":
		keys := make([]string, len(args))
		for i, arg := range args {
			keys[i] = fmt.Sprint(arg)
		}
		return keys, nil
	case "mset", "msetnx":
		if len(args)%2 != 0 {
			return nil, fmt.Errorf("%s requires key/value pairs", command)
		}
		keys := make([]string, 0, len(args)/2)
		for i := 0; i < len(args); i += 2 {
			keys = append(keys, fmt.Sprint(args[i]))
		}
		return keys, nil
	case "rename", "renamenx", "copy", "smove":
		if len(args) < 2 {
			return nil, fmt.Errorf("%s requires source and destination keys", command)
		}
		return []string{fmt.Sprint(args[0]), fmt.Sprint(args[1])}, nil
	case "sinterstore", "sunionstore", "sdiffstore", "zunionstore", "zinterstore":
		keys := make([]string, len(args))
		for i, arg := range args {
			keys[i] = fmt.Sprint(arg)
		}
		return keys, nil
	default:
		return []string{fmt.Sprint(args[0])}, nil
	}
}

// keylessCommands never receive a key prefix: they either take no key
// arguments, are database-global, use subcommand syntax where args[0] is not a
// key, or (SCAN/RANDOMKEY/EVALSHA) get dedicated prefix handling elsewhere.
var keylessCommands = map[string]bool{
	"ping": true, "echo": true, "select": true, "auth": true, "hello": true,
	"info": true, "dbsize": true, "scan": true, "randomkey": true,
	"eval": true, "evalsha": true, "script": true,
	"publish": true, "spublish": true,
	"cluster": true, "client": true, "config": true, "command": true,
	"time": true, "wait": true, "readonly": true, "readwrite": true,
	"flushdb": true, "flushall": true,
	"object": true, "xinfo": true, "xgroup": true, "memory": true,
	"latency": true, "slowlog": true, "acl": true, "debug": true,
}

// prefixCommandArgs returns a copy of args with prefix applied to every key
// position of the command. Keyless commands pass through unchanged.
func prefixCommandArgs(command string, args []interface{}, prefix string) ([]interface{}, error) {
	if prefix == "" || len(args) == 0 {
		return args, nil
	}
	name := strings.ToLower(command)
	if keylessCommands[name] {
		return args, nil
	}
	out := append([]interface{}(nil), args...)
	prefixAt := func(i int) { out[i] = prefix + fmt.Sprint(out[i]) }
	switch name {
	case "mget", "del", "unlink", "exists", "touch",
		"sinter", "sunion", "sdiff", "sinterstore", "sunionstore", "sdiffstore",
		"pfcount", "pfmerge", "watch":
		for i := range out {
			prefixAt(i)
		}
	case "mset", "msetnx":
		if len(out)%2 != 0 {
			return nil, fmt.Errorf("%s requires key/value pairs", command)
		}
		for i := 0; i < len(out); i += 2 {
			prefixAt(i)
		}
	case "rename", "renamenx", "copy", "smove", "lmove", "rpoplpush", "zrangestore", "lcs":
		if len(out) < 2 {
			return nil, fmt.Errorf("%s requires source and destination keys", command)
		}
		prefixAt(0)
		prefixAt(1)
	case "zunionstore", "zinterstore", "zdiffstore":
		// destination numkeys key [key ...] [WEIGHTS ...] [AGGREGATE ...]
		numKeys, err := parseNumKeys(out, 1)
		if err != nil {
			return nil, fmt.Errorf("%s requires a valid numkeys argument", command)
		}
		prefixAt(0)
		for i := 0; i < numKeys; i++ {
			prefixAt(2 + i)
		}
	case "zunion", "zinter", "zdiff", "sintercard", "lmpop", "zmpop":
		// numkeys key [key ...] [options ...]
		numKeys, err := parseNumKeys(out, 0)
		if err != nil {
			return nil, fmt.Errorf("%s requires a valid numkeys argument", command)
		}
		for i := 0; i < numKeys; i++ {
			prefixAt(1 + i)
		}
	case "xread":
		// [COUNT n] STREAMS key [key ...] id [id ...]
		streams := -1
		for i, arg := range out {
			if strings.EqualFold(fmt.Sprint(arg), "streams") {
				streams = i
				break
			}
		}
		if streams < 0 || (len(out)-streams-1)%2 != 0 {
			return nil, fmt.Errorf("%s requires STREAMS followed by matching keys and ids", command)
		}
		for i := streams + 1; i <= streams+(len(out)-streams-1)/2; i++ {
			prefixAt(i)
		}
	default:
		prefixAt(0)
	}
	return out, nil
}

func parseNumKeys(args []interface{}, position int) (int, error) {
	if len(args) <= position {
		return 0, fmt.Errorf("missing numkeys")
	}
	numKeys, err := strconv.Atoi(fmt.Sprint(args[position]))
	if err != nil || numKeys <= 0 || len(args) < position+1+numKeys {
		return 0, fmt.Errorf("invalid numkeys")
	}
	return numKeys, nil
}

// hasDatabasePrefix reports whether key carries any db<N>: namespace prefix.
func hasDatabasePrefix(key string) bool {
	rest, ok := strings.CutPrefix(key, "db")
	if !ok {
		return false
	}
	digits := 0
	for digits < len(rest) && rest[digits] >= '0' && rest[digits] <= '9' {
		digits++
	}
	return digits > 0 && digits < len(rest) && rest[digits] == ':'
}

func commandSlot(command string, args []interface{}) int {
	keys, err := commandKeys(command, args)
	if err != nil || len(keys) == 0 {
		return -1
	}
	return KeySlot(keys[0])
}

func failure(message string, status int) *CommandResult {
	return &CommandResult{Success: false, Error: message, Status: status, Slot: -1}
}

func asInt64(value interface{}) (int64, bool) {
	switch number := value.(type) {
	case int:
		return int64(number), true
	case int64:
		return number, true
	case uint64:
		return int64(number), true
	case string:
		parsed, err := strconv.ParseInt(number, 10, 64)
		return parsed, err == nil
	default:
		return 0, false
	}
}

func formatError(err error) string {
	if err == nil {
		return ""
	}
	message := strings.Split(err.Error(), "\n")[0]
	message = strings.ReplaceAll(message, "\r", "")
	message = strings.TrimPrefix(message, "Error: ")
	message = strings.TrimPrefix(message, "-ERR ")
	return message
}

func IsNumeric(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if (r < '0' || r > '9') && r != '.' && r != '-' && r != '+' {
			return false
		}
	}
	return true
}

func TransformArrayToObject(cmdName string, result interface{}) interface{} {
	arr, ok := result.([]interface{})
	if !ok || len(arr) == 0 || len(arr)%2 != 0 || strings.EqualFold(cmdName, "hmget") {
		return result
	}
	keys := make([]string, len(arr)/2)
	values := make([]interface{}, len(arr)/2)
	for i := 0; i < len(arr); i += 2 {
		key, ok := arr[i].(string)
		if !ok {
			return result
		}
		keys[i/2], values[i/2] = key, arr[i+1]
	}
	allNumeric, differs := true, false
	for i, key := range keys {
		value, ok := values[i].(string)
		if !IsNumeric(key) || !ok || !IsNumeric(value) {
			allNumeric = false
		}
		if ok && key != value {
			differs = true
		}
	}
	if !differs || allNumeric {
		return result
	}
	object := make(map[string]interface{}, len(keys))
	for i, key := range keys {
		object[key] = values[i]
	}
	return object
}
