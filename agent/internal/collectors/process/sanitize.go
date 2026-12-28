package process

import (
	"encoding/json"
	"net/url"
	"path/filepath"
	"strings"
	"unicode/utf8"
)

const (
	// MaxCommandLineBytes bounds the serialized JSON command_line metadata
	// so oversized process arguments cannot exceed the 1 MiB server ingest limit.
	MaxCommandLineBytes = 16 * 1024
	redactedPlaceholder = "[REDACTED]"
)

var secretFlagNames = map[string]struct{}{
	"password":          {},
	"passwd":            {},
	"pass":              {},
	"token":             {},
	"api-key":           {},
	"apikey":            {},
	"api_key":           {},
	"secret":            {},
	"auth":              {},
	"bearer":            {},
	"credentials":       {},
	"private-key":       {},
	"private_key":       {},
	"dsn":               {},
	"connection-string": {},
	"connection_string": {},
	"database-url":      {},
	"database_url":      {},
	"pgpassword":        {},
	"access-token":      {},
	"access_token":      {},
	"client-secret":     {},
	"client_secret":     {},
}

var secretKeySubstrings = []string{
	"PASSWORD",
	"PASSWD",
	"TOKEN",
	"API_KEY",
	"APIKEY",
	"SECRET",
	"PGPASSWORD",
	"DATABASE_URL",
	"CONNECTION_STRING",
	"PRIVATE_KEY",
}

// passwordShortPExecutables are executables where `-p <val>` or `-p<val>`
// supplies a password rather than a port, PID, or path.
var passwordShortPExecutables = map[string]struct{}{
	"mysql":     {},
	"mariadb":   {},
	"mysqldump": {},
	"7z":        {},
	"unzip":     {},
	"zip":       {},
}

func isPasswordShortPExecutable(exe string) bool {
	base := strings.ToLower(filepath.Base(exe))
	_, ok := passwordShortPExecutables[base]
	return ok
}

// SanitizeCommandLineArgs redacts sensitive credentials from argv slices and
// bounds the serialized JSON length to MaxCommandLineBytes.
func SanitizeCommandLineArgs(args []string) (sanitized []string, redacted bool, truncated bool, originalBytes int) {
	if len(args) == 0 {
		return nil, false, false, 0
	}
	if raw, err := json.Marshal(args); err == nil {
		originalBytes = len(raw)
	}

	out := make([]string, len(args))
	copy(out, args)
	isPwdShortP := isPasswordShortPExecutable(out[0])

	for i := 0; i < len(out); i++ {
		arg := out[i]

		// 0. Executable-aware `-p` / `-p<password>` handling
		if isPwdShortP {
			if arg == "-p" && i+1 < len(out) {
				out[i+1] = redactedPlaceholder
				redacted = true
				i++
				continue
			}
			if strings.HasPrefix(arg, "-p") && len(arg) > 2 && arg[2] != '=' {
				out[i] = "-p" + redactedPlaceholder
				redacted = true
				continue
			}
		}

		// 1. URI with embedded credentials: scheme://user:pass@host
		if strings.Contains(arg, "://") && strings.Contains(arg, "@") {
			if u, err := url.Parse(arg); err == nil && u.User != nil {
				if _, hasPass := u.User.Password(); hasPass {
					u.User = url.UserPassword(u.User.Username(), redactedPlaceholder)
					out[i] = u.String()
					redacted = true
					continue
				}
			}
		}

		// 2. --flag=value or -flag=value
		if strings.HasPrefix(arg, "-") {
			if eqIdx := strings.IndexByte(arg, '='); eqIdx > 0 {
				flagName := strings.ToLower(strings.TrimLeft(arg[:eqIdx], "-"))
				if _, ok := secretFlagNames[flagName]; ok {
					out[i] = arg[:eqIdx+1] + redactedPlaceholder
					redacted = true
					continue
				}
			} else {
				// 3. --flag value or -flag value
				flagName := strings.ToLower(strings.TrimLeft(arg, "-"))
				if _, ok := secretFlagNames[flagName]; ok && i+1 < len(out) {
					out[i+1] = redactedPlaceholder
					redacted = true
					i++
					continue
				}
			}
		}

		// 4. KEY=VALUE style arguments (e.g. PGPASSWORD=secret)
		if eqIdx := strings.IndexByte(arg, '='); eqIdx > 0 {
			keyUpper := strings.ToUpper(arg[:eqIdx])
			for _, sub := range secretKeySubstrings {
				if strings.Contains(keyUpper, sub) {
					out[i] = arg[:eqIdx+1] + redactedPlaceholder
					redacted = true
					break
				}
			}
		}
	}

	// Bound total serialized JSON size.
	if b, err := json.Marshal(out); err == nil && len(b) > MaxCommandLineBytes {
		truncated = true
		bounded := make([]string, 0, len(out))
		for _, a := range out {
			candidate := append(bounded, a)
			if cb, err := json.Marshal(candidate); err == nil && len(cb) <= MaxCommandLineBytes-16 {
				bounded = candidate
			} else {
				if len(bounded) == 0 && len(a) > 256 {
					bounded = append(bounded, truncateUTF8(a, 256)+"...[TRUNCATED]")
				} else {
					bounded = append(bounded, "...[TRUNCATED]")
				}
				break
			}
		}
		out = bounded
	}

	return out, redacted, truncated, originalBytes
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && !utf8.RuneStart(s[maxBytes]) {
		maxBytes--
	}
	return s[:maxBytes]
}
