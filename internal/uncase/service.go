package uncase

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

var (
	identRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	intRe   = regexp.MustCompile(`^-?\d+$`)
	floatRe = regexp.MustCompile(`^-?(?:\d+\.?\d*|\d*\.\d+)(?:[eE][+-]?\d+)?$`)
)

func IsSafeIdent(s string) bool { return identRe.MatchString(s) }

// DetectType приводит входное значение к пригодному для ClickHouse типу.
//   - float64/float32 из JSON → если целое — в int64; иначе float64
//   - "true"/"false" (string) → bool
//   - числовые строки → int64/float64
//   - []byte → string
//   - []any/map[string]any → рекурсивно нормализуем
func DetectType(v any) any {
	switch x := v.(type) {
	case nil:
		return nil

	case bool:
		return x

	case float64:
		if !math.IsNaN(x) && !math.IsInf(x, 0) && x == float64(int64(x)) {
			return int64(x)
		}
		return x

	case float32:
		f := float64(x)
		if !math.IsNaN(f) && !math.IsInf(f, 0) && f == float64(int64(f)) {
			return int64(f)
		}
		return f

	case int, int8, int16, int32, int64:
		return toInt64(x)

	case uint, uint8, uint16, uint32, uint64:
		return toUint64(x)

	case string:
		s := strings.TrimSpace(x)
		l := strings.ToLower(s)
		if l == "true" || l == "false" {
			return l == "true"
		}
		if intRe.MatchString(s) {
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				return n
			}
		}
		if floatRe.MatchString(s) {
			if f, err := strconv.ParseFloat(s, 64); err == nil {
				return f
			}
		}
		return x

	case []byte:
		return string(x)

	case []any:
		if len(x) > 0 {
			if firstMap, ok := x[0].(map[string]any); ok {
				keys := make([]string, 0, len(firstMap))
				for k := range firstMap {
					keys = append(keys, k)
				}
				sort.Strings(keys)

				result := make(map[string]any, len(keys))
				for _, k := range keys {
					result["items."+k] = make([]any, 0, len(x))
				}

				for _, elem := range x {
					if m, ok := elem.(map[string]any); ok {
						for _, k := range keys {
							col := "items." + k
							result[col] = append(result[col].([]any), DetectType(m[k]))
						}
					}
				}
				return result
			}
		}
		out := make([]any, len(x))
		for i := range x {
			out[i] = DetectType(x[i])
		}
		return out

	case map[string]any:
		for k, v2 := range x {
			x[k] = DetectType(v2)
		}
		return x

	default:
		return v
	}
}

func toInt64(v any) int64 {
	switch t := v.(type) {
	case int:
		return int64(t)
	case int8:
		return int64(t)
	case int16:
		return int64(t)
	case int32:
		return int64(t)
	case int64:
		return t
	default:
		return 0
	}
}

func ToCHType(v any) string {
	v = DetectTypeSafe(v)
	switch v := v.(type) {
	case nil:
		return "Nullable(String)"
	case bool:
		return "Nullable(Bool)"
	case int, int8, int16, int32, int64:
		return "Nullable(Int64)"
	case uint, uint8, uint16, uint32, uint64:
		return "Nullable(UInt64)"
	case float32, float64:
		return "Nullable(Float64)"
	case time.Time:
		return "Nullable(DateTime64(3))"
	case []byte:
		return "Nullable(String)"
	case string:
		return "Nullable(String)"
	case []any:
		if len(v) > 0 {
			if firstMap, ok := v[0].(map[string]any); ok {
				cols := make([]string, 0, len(firstMap))
				for k, fv := range firstMap {
					cols = append(cols, fmt.Sprintf("%s %s", k, toBaseCHType(DetectTypeSafe(fv))))
				}
				sort.Strings(cols)
				return "Nested(" + strings.Join(cols, ", ") + ")"
			}
		}
		inner := arrayInnerType(v)
		return "Array(" + inner + ")"
	case map[string]any:
		return "Nullable(JSON)"

	default:
		return "Nullable(String)"
	}
}
func arrayInnerType(arr []any) string {
	if len(arr) == 0 {
		return "String"
	}
	var common string
	for _, el := range arr {
		t := toBaseCHType(DetectTypeSafe(el))
		if common == "" {
			common = t
			continue
		}
		if t != common {
			return "String"
		}
	}
	return common
}

func toBaseCHType(v any) string {
	switch v.(type) {
	case bool:
		return "Bool"
	case int, int8, int16, int32, int64:
		return "Int64"
	case uint, uint8, uint16, uint32, uint64:
		return "UInt64"
	case float32, float64:
		return "Float64"
	case time.Time:
		return "DateTime64(3)"
	case []byte, string:
		return "String"
	case map[string]any:
		return "JSON"
	default:
		return "String"
	}
}
func DetectTypeSafe(v any) any { return DetectType(v) }

func toUint64(v any) uint64 {
	switch t := v.(type) {
	case uint:
		return uint64(t)
	case uint8:
		return uint64(t)
	case uint16:
		return uint64(t)
	case uint32:
		return uint64(t)
	case uint64:
		return t
	default:
		return 0
	}
}

func ComposeFullTable(db, tbl string) (string, error) {
	if tbl == "" {
		return "", fmt.Errorf("empty table")
	}
	if !IsSafeIdent(tbl) {
		return "", fmt.Errorf("unsafe table name: %q", tbl)
	}
	if db == "" {
		return tbl, nil
	}
	if !IsSafeIdent(db) {
		return "", fmt.Errorf("unsafe database name: %q", db)
	}
	return db + "." + tbl, nil
}
