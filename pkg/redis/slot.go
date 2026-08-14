package redis

import (
	"context"
	"fmt"
)

const slotCount = 16384

// KeySlot matches Dragonfly's default CRC16/hash-tag implementation.
func KeySlot(key string) int {
	tag := hashTag([]byte(key))
	return int(crc16(tag) & 0x3fff)
}

func hashTag(key []byte) []byte {
	for start := 0; start < len(key); start++ {
		if key[start] != '{' {
			continue
		}
		for end := start + 1; end < len(key); end++ {
			if key[end] == '}' {
				if end == start+1 {
					return key
				}
				return key[start+1 : end]
			}
		}
		return key
	}
	return key
}

func crc16(data []byte) uint16 {
	var crc uint16
	for _, b := range data {
		crc ^= uint16(b) << 8
		for range 8 {
			if crc&0x8000 != 0 {
				crc = (crc << 1) ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}

func (p *ConnectionPool) ValidateSlotHash(ctx context.Context) error {
	if !p.IsCluster() {
		return nil
	}
	probes := []string{
		"plain", "{tag}", "prefix{tag}suffix", "empty{}tag", "open{tag",
		"}before{tag}", "{{nested}", "{first}{second}", "binary\x00{tag}\xff",
	}
	for _, key := range probes {
		got, err := p.cluster.ClusterKeySlot(ctx, key).Result()
		if err != nil {
			return fmt.Errorf("validate CLUSTER KEYSLOT: %w", err)
		}
		want := int64(KeySlot(key))
		if got != want {
			return fmt.Errorf("Dragonfly slot hashing is incompatible for probe %q: proxy=%d server=%d; remove non-default --locktag_* flags", key, want, got)
		}
	}
	return nil
}

func uniqueSlot(keys []string) (int, error) {
	if len(keys) == 0 {
		return -1, fmt.Errorf("at least one key is required")
	}
	slot := KeySlot(keys[0])
	for _, key := range keys[1:] {
		if other := KeySlot(key); other != slot {
			return -1, fmt.Errorf("CROSSSLOT keys %q (%d) and %q (%d) do not hash to the same slot", keys[0], slot, key, other)
		}
	}
	return slot, nil
}
