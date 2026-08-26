package redis

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"serverless-redis-proxy/pkg/telemetry"

	goredis "github.com/redis/go-redis/v9"
)

func (p *ConnectionPool) loadScriptRegistry(directory string) error {
	if directory == "" {
		return nil
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		return fmt.Errorf("read REDIS_SCRIPT_DIR: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".lua") {
			continue
		}
		body, err := os.ReadFile(filepath.Join(directory, entry.Name()))
		if err != nil {
			return err
		}
		text := string(body)
		lower := strings.ToLower(text)
		if strings.Contains(lower, "allow-undeclared-keys") {
			return fmt.Errorf("script %s uses forbidden allow-undeclared-keys", entry.Name())
		}
		sum := sha1.Sum(body) // Redis/Dragonfly EVALSHA contract requires SHA-1.
		p.scriptBodies[hex.EncodeToString(sum[:])] = text
	}
	return nil
}

func (p *ConnectionPool) preloadScripts(ctx context.Context) {
	if p.cluster == nil || len(p.scriptBodies) == 0 {
		return
	}
	_ = p.cluster.ForEachMaster(ctx, func(ctx context.Context, client *goredis.Client) error {
		for sha, body := range p.scriptBodies {
			loaded, err := client.ScriptLoad(ctx, body).Result()
			if err != nil {
				return err
			}
			if loaded != sha {
				return fmt.Errorf("Dragonfly loaded script with unexpected SHA %s", loaded)
			}
		}
		return nil
	})
}

// ExecuteRegisteredScript runs only operator-provisioned scripts. Arbitrary EVAL
// is forbidden because Dragonfly allows Lua to forge MOVED error replies.
func (p *ConnectionPool) ExecuteRegisteredScript(ctx context.Context, db int, args []interface{}) *CommandResult {
	effectiveDB, collapsed, prefix, rejection := p.resolveDatabase(db)
	if rejection != nil {
		return rejection
	}
	result := p.executeRegisteredScript(ctx, effectiveDB, prefix, args)
	result.DatabaseCollapsed = collapsed
	result.DatabasePrefixed = prefix != ""
	if collapsed {
		telemetry.TrackDatabaseCollapse("evalsha")
	}
	if prefix != "" {
		telemetry.TrackDatabasePrefix("evalsha")
	}
	return result
}

func (p *ConnectionPool) executeRegisteredScript(ctx context.Context, db int, prefix string, args []interface{}) *CommandResult {
	if len(args) < 3 {
		return failure("EVALSHA requires sha, numkeys, and at least one key", http.StatusBadRequest)
	}
	sha := strings.ToLower(fmt.Sprint(args[0]))
	body, ok := p.scriptBodies[sha]
	if !ok {
		return failure("script is not registered", http.StatusForbidden)
	}
	numKeys, err := strconv.Atoi(fmt.Sprint(args[1]))
	if err != nil || numKeys <= 0 || len(args) < 2+numKeys {
		return failure("registered scripts require numkeys > 0 and declared keys", http.StatusBadRequest)
	}
	if prefix != "" {
		args = append([]interface{}(nil), args...)
		for i := range numKeys {
			args[2+i] = prefix + fmt.Sprint(args[2+i])
		}
	}
	keys := make([]string, numKeys)
	for i := range numKeys {
		keys[i] = fmt.Sprint(args[2+i])
	}
	if _, err := uniqueSlot(keys); err != nil {
		return failure(err.Error(), http.StatusBadRequest)
	}
	result := p.executeOne(ctx, "evalsha", db, args...)
	if result.Success || !strings.HasPrefix(result.Error, "NOSCRIPT ") {
		return result
	}
	if p.cluster != nil {
		master, err := p.cluster.MasterForKey(ctx, keys[0])
		if err != nil {
			return failure(formatError(err), statusForError(err))
		}
		if _, err := master.ScriptLoad(ctx, body).Result(); err != nil {
			return failure(formatError(err), statusForError(err))
		}
	} else if _, err := p.GetClient(db).ScriptLoad(ctx, body).Result(); err != nil {
		return failure(formatError(err), statusForError(err))
	}
	return p.executeOne(ctx, "evalsha", db, args...)
}
